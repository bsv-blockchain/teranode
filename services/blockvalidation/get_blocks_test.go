package blockvalidation

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	p2pconstants "github.com/bsv-blockchain/teranode/interfaces/p2p"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/adaptivefetch"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockvalidation/testhelpers"
	"github.com/bsv-blockchain/teranode/services/p2p"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/test/utils/transactions"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/expiringmap"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/jarcoal/httpmock"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/ordishs/gocore"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"golang.org/x/sync/semaphore"
)

// TestFetchBlocksConcurrently_CurrentImplementation tests the existing fetchBlocksConcurrently function behavior
func TestFetchBlocksConcurrently_CurrentImplementation(t *testing.T) {
	t.Run("Single Block Fetch", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		// The blocks are not stored, so catchup fetches them all.
		suite.MockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil).Maybe()
		defer suite.Cleanup()

		// Create test blocks
		blocks := testhelpers.CreateTestBlockChain(t, 2)
		targetBlock := blocks[1]
		headers := []*model.BlockHeader{blocks[1].Header}

		// Set up HTTP mock for block fetch
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder(
			"GET",
			fmt.Sprintf("http://test-peer/blocks/%s?n=1", blocks[1].Header.Hash().String()),
			httpmock.NewBytesResponder(200, func() []byte {
				blockBytes, _ := blocks[1].Bytes()
				return blockBytes
			}()),
		)

		// Create channels and counters
		var size atomic.Int64
		size.Store(1)
		validateBlocksChan := make(chan blockForValidation, 1)

		catchupCtx := &CatchupContext{
			blockUpTo:    targetBlock,
			baseURL:      "http://test-peer",
			blockHeaders: headers,
			commonAncestorMeta: &model.BlockHeaderMeta{
				Height: 0,
			},
		}

		// Call fetchBlocksConcurrently
		err := suite.Server.fetchBlocksConcurrently(suite.Ctx, catchupCtx, validateBlocksChan, &size)
		require.NoError(t, err)

		// Wait for goroutines to complete
		// err = errorGroup.Wait()
		// require.NoError(t, err)

		// Collect blocks from channel with timeout
		var receivedBlocks []*model.Block
		for i := 0; i < 1; i++ {
			select {
			case item := <-validateBlocksChan:
				block := item.block
				receivedBlocks = append(receivedBlocks, block)
			case <-time.After(time.Second):
				t.Fatalf("Timeout waiting for block %d/%d", i+1, 1)
			}
		}

		// Verify block was sent to channel
		assert.Len(t, receivedBlocks, 1)
		assert.Equal(t, blocks[1].Header.Hash(), receivedBlocks[0].Header.Hash())
	})

	t.Run("Multiple_Blocks_Fetch_-_Ordering_Test", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		// The blocks are not stored, so catchup fetches them all.
		suite.MockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil).Maybe()
		defer suite.Cleanup()

		numBlocks := 5
		blocks := testhelpers.CreateTestBlockChain(t, numBlocks+1)
		targetBlock := blocks[numBlocks]

		var headers []*model.BlockHeader
		for i := 1; i <= numBlocks; i++ {
			headers = append(headers, blocks[i].Header)
		}

		// Set up HTTP mocks for batch fetching (current implementation uses large batches)
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Mock batch request for all 5 blocks in one request
		// The request will be for the LAST block hash, and blocks should be returned in reverse order
		batchData := bytes.Buffer{}
		for i := numBlocks; i >= 1; i-- { // Reverse order
			blockBytes, err := blocks[i].Bytes()
			require.NoError(t, err)
			batchData.Write(blockBytes)
		}

		httpmock.RegisterResponder("GET", fmt.Sprintf("http://test-peer/blocks/%s?n=%d", blocks[numBlocks].Header.Hash().String(), numBlocks),
			httpmock.NewBytesResponder(200, batchData.Bytes()))

		// Create channels and counters
		var size atomic.Int64
		size.Store(int64(numBlocks))
		validateBlocksChan := make(chan blockForValidation, numBlocks)

		catchupCtx := &CatchupContext{
			blockUpTo:    targetBlock,
			baseURL:      "http://test-peer",
			blockHeaders: headers,
			commonAncestorMeta: &model.BlockHeaderMeta{
				Height: 0,
			},
		}

		// Call fetchBlocksConcurrently
		err := suite.Server.fetchBlocksConcurrently(suite.Ctx, catchupCtx, validateBlocksChan, &size)
		require.NoError(t, err)

		// Wait for goroutines to complete
		// err = errorGroup.Wait()
		// require.NoError(t, err)

		// Collect blocks from channel with timeout
		var receivedBlocks []*model.Block
		for i := 0; i < numBlocks; i++ {
			select {
			case item := <-validateBlocksChan:
				block := item.block
				receivedBlocks = append(receivedBlocks, block)
			case <-time.After(time.Second):
				t.Fatalf("Timeout waiting for block %d/%d", i+1, numBlocks)
			}
		}

		// Verify we received all blocks
		assert.Len(t, receivedBlocks, numBlocks)

		// Verify blocks are delivered in correct order (worker pool architecture ensures this)
		receivedHashes := make([]string, len(receivedBlocks))
		expectedHashes := make([]string, len(headers))

		for i, block := range receivedBlocks {
			receivedHashes[i] = block.Header.Hash().String()
		}
		for i, header := range headers {
			expectedHashes[i] = header.Hash().String()
		}

		assert.Equal(t, expectedHashes, receivedHashes, "Blocks should be delivered in correct chain order")
	})

	t.Run("HTTP Error Handling", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		// The blocks are not stored, so catchup fetches them all.
		suite.MockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil).Maybe()
		defer suite.Cleanup()

		numBlocks := 3
		blocks := testhelpers.CreateTestBlockChain(t, numBlocks+1)
		targetBlock := blocks[numBlocks]

		var headers []*model.BlockHeader
		for i := 1; i <= numBlocks; i++ {
			headers = append(headers, blocks[i].Header)
		}

		// Set up HTTP mock to return error for batch request
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder("GET", fmt.Sprintf("http://test-peer/blocks/%s?n=%d", blocks[1].Header.Hash().String(), numBlocks),
			httpmock.NewStringResponder(500, "Internal Server Error"))

		// Create channels and counters
		var size atomic.Int64
		size.Store(int64(numBlocks))
		validateBlocksChan := make(chan blockForValidation, numBlocks)

		catchupCtx := &CatchupContext{
			blockUpTo:    targetBlock,
			baseURL:      "http://test-peer",
			blockHeaders: headers,
			commonAncestorMeta: &model.BlockHeaderMeta{
				Height: 0,
			},
		}

		// Call fetchBlocksConcurrently - it now handles its own error group internally
		err := suite.Server.fetchBlocksConcurrently(suite.Ctx, catchupCtx, validateBlocksChan, &size)

		// The function should return an error when HTTP request fails
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to fetch batch")

		// Channel should be closed with no blocks - don't try to read since error occurred
		// The channel will be closed by orderedDelivery but may be empty due to error
		select {
		case <-validateBlocksChan:
			// May receive some blocks before error, that's ok
		default:
			// Or may receive no blocks, that's also ok
		}
	})

	t.Run("Context Cancellation", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		// The blocks are not stored, so catchup fetches them all.
		suite.MockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil).Maybe()
		defer suite.Cleanup()

		blocks := testhelpers.CreateTestBlockChain(t, 2)
		targetBlock := blocks[1]
		headers := []*model.BlockHeader{blocks[1].Header}

		// Set up HTTP mock with delay
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder(
			"GET",
			fmt.Sprintf("http://test-peer/blocks/%s?n=1", blocks[1].Header.Hash().String()),
			func(req *http.Request) (*http.Response, error) {
				time.Sleep(200 * time.Millisecond)
				blockBytes, err := blocks[1].Bytes()
				if err != nil {
					return nil, err
				}
				return httpmock.NewBytesResponse(200, blockBytes), nil
			},
		)

		// Create channels and counters
		var size atomic.Int64
		size.Store(1)
		validateBlocksChan := make(chan blockForValidation, 1)

		// Create cancellable context
		ctx, cancel := context.WithCancel(suite.Ctx)
		// errorGroup, gCtx := errgroup.WithContext(ctx)

		catchupCtx := &CatchupContext{
			blockUpTo:    targetBlock,
			baseURL:      "http://test-peer",
			blockHeaders: headers,
			commonAncestorMeta: &model.BlockHeaderMeta{
				Height: 0,
			},
		}

		// Call fetchBlocksConcurrently
		err := suite.Server.fetchBlocksConcurrently(ctx, catchupCtx, validateBlocksChan, &size)
		require.NoError(t, err)

		// Cancel context after a short delay
		go func() {
			time.Sleep(50 * time.Millisecond)
			cancel()
		}()

		// Wait for goroutines to complete - should return context cancelled error
		// err = errorGroup.Wait()
		// assert.Error(t, err)
		// assert.Contains(t, err.Error(), "context canceled")
	})

	t.Run("Empty_Block_Response", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		// The blocks are not stored, so catchup fetches them all.
		suite.MockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil).Maybe()
		defer suite.Cleanup()

		numBlocks := 2
		blocks := testhelpers.CreateTestBlockChain(t, numBlocks+1)
		targetBlock := blocks[numBlocks]

		var headers []*model.BlockHeader
		for i := 1; i <= numBlocks; i++ {
			headers = append(headers, blocks[i].Header)
		}

		// Set up HTTP mock to return empty response for batch request
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder("GET", fmt.Sprintf("http://test-peer/blocks/%s?n=%d", blocks[numBlocks].Header.Hash().String(), numBlocks),
			httpmock.NewBytesResponder(200, []byte{}))

		// Create channels and counters
		var size atomic.Int64
		size.Store(int64(numBlocks))
		validateBlocksChan := make(chan blockForValidation, numBlocks)

		catchupCtx := &CatchupContext{
			blockUpTo:    targetBlock,
			baseURL:      "http://test-peer",
			blockHeaders: headers,
			commonAncestorMeta: &model.BlockHeaderMeta{
				Height: 0,
			},
		}

		// Call fetchBlocksConcurrently - it now handles its own error group internally
		err := suite.Server.fetchBlocksConcurrently(suite.Ctx, catchupCtx, validateBlocksChan, &size)

		// The function should return an error when response is empty (expected blocks but got none)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "expected 2 blocks, got 0")

		// Channel should be closed with no blocks - don't try to read since error occurred
		// The channel will be closed by orderedDelivery but may be empty due to error
		select {
		case <-validateBlocksChan:
			// May receive some blocks before error, that's ok
		default:
			// Or may receive no blocks, that's also ok
		}
	})

	t.Run("Concurrent_Block_Fetching_Behavior", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		// The blocks are not stored, so catchup fetches them all.
		suite.MockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil).Maybe()
		defer suite.Cleanup()

		numBlocks := 10
		blocks := testhelpers.CreateTestBlockChain(t, numBlocks+1)
		targetBlock := blocks[numBlocks]

		var headers []*model.BlockHeader
		for i := 1; i <= numBlocks; i++ {
			headers = append(headers, blocks[i].Header)
		}

		// Track request timing to verify concurrent behavior
		var requestTimes []time.Time
		var timeMutex sync.Mutex

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Mock batch request for all blocks - blocks returned in reverse order
		batchData := bytes.Buffer{}
		for i := numBlocks; i >= 1; i-- { // Reverse order
			blockBytes, _ := blocks[i].Bytes()
			batchData.Write(blockBytes)
		}
		httpmock.RegisterResponder("GET", fmt.Sprintf("http://test-peer/blocks/%s?n=%d", blocks[numBlocks].Hash().String(), numBlocks),
			func(req *http.Request) (*http.Response, error) {
				timeMutex.Lock()
				requestTimes = append(requestTimes, time.Now())
				timeMutex.Unlock()

				// Small delay to simulate network
				time.Sleep(10 * time.Millisecond)
				return httpmock.NewBytesResponse(200, batchData.Bytes()), nil
			})

		// Create channels and counters
		var size atomic.Int64
		size.Store(int64(numBlocks))
		validateBlocksChan := make(chan blockForValidation, numBlocks)

		// Create error group and measure total time
		// errorGroup, gCtx := errgroup.WithContext(suite.Ctx)
		startTime := time.Now()

		catchupCtx := &CatchupContext{
			blockUpTo:    targetBlock,
			baseURL:      "http://test-peer",
			blockHeaders: headers,
			commonAncestorMeta: &model.BlockHeaderMeta{
				Height: 0,
			},
		}

		// Call fetchBlocksConcurrently
		err := suite.Server.fetchBlocksConcurrently(suite.Ctx, catchupCtx, validateBlocksChan, &size)
		assert.NoError(t, err)

		// Wait for completion
		// err = errorGroup.Wait()
		// assert.NoError(t, err)
		totalTime := time.Since(startTime)

		// Collect blocks from channel with timeout
		var receivedBlocks []*model.Block
		for i := 0; i < numBlocks; i++ {
			select {
			case item := <-validateBlocksChan:
				block := item.block
				receivedBlocks = append(receivedBlocks, block)
			case <-time.After(time.Second):
				t.Fatalf("Timeout waiting for block %d/%d", i+1, numBlocks)
			}
		}

		assert.Len(t, receivedBlocks, numBlocks)

		// Verify timing characteristics of batch fetching
		timeMutex.Lock()
		defer timeMutex.Unlock()

		// Should make only 1 batch request instead of multiple individual requests
		assert.Equal(t, 1, len(requestTimes), "Should make 1 batch request")
		assert.Equal(t, 1, httpmock.GetTotalCallCount(), "Should make 1 HTTP call total")

		// Total time should be efficient (batch + worker processing)
		t.Logf("Total processing time: %v", totalTime)
		t.Logf("Batch fetching with worker pool architecture is efficient")
	})

	t.Run("No Headers", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		// The blocks are not stored, so catchup fetches them all.
		suite.MockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil).Maybe()
		defer suite.Cleanup()

		blocks := testhelpers.CreateTestBlockChain(t, 1)
		targetBlock := blocks[0]
		headers := []*model.BlockHeader{} // Empty headers

		var size atomic.Int64
		size.Store(0)
		validateBlocksChan := make(chan blockForValidation, 1)

		catchupCtx := &CatchupContext{
			blockUpTo:    targetBlock,
			baseURL:      "http://test-peer",
			blockHeaders: headers,
			commonAncestorMeta: &model.BlockHeaderMeta{
				Height: 0,
			},
		}

		// Call fetchBlocksConcurrently
		err := suite.Server.fetchBlocksConcurrently(suite.Ctx, catchupCtx, validateBlocksChan, &size)
		require.NoError(t, err)

		// Wait for goroutines to complete
		// err = errorGroup.Wait()
		// require.NoError(t, err)

		// Channel should be empty when no headers are provided
		var receivedBlocks []*model.Block

		// Try to read from channel with timeout - should get nothing
		select {
		case item := <-validateBlocksChan:
			block := item.block
			if block != nil {
				receivedBlocks = append(receivedBlocks, block)
			}
		case <-time.After(100 * time.Millisecond):
			// Timeout is expected when no headers to process
		}
		assert.Len(t, receivedBlocks, 0)
	})

	t.Run("Nil Headers", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		// The blocks are not stored, so catchup fetches them all.
		suite.MockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil).Maybe()
		defer suite.Cleanup()

		blocks := testhelpers.CreateTestBlockChain(t, 1)
		targetBlock := blocks[0]
		var headers []*model.BlockHeader // nil slice

		var size atomic.Int64
		size.Store(0)
		validateBlocksChan := make(chan blockForValidation, 1)

		catchupCtx := &CatchupContext{
			blockUpTo:    targetBlock,
			baseURL:      "http://test-peer",
			blockHeaders: headers,
			commonAncestorMeta: &model.BlockHeaderMeta{
				Height: 0,
			},
		}

		// Call fetchBlocksConcurrently
		err := suite.Server.fetchBlocksConcurrently(suite.Ctx, catchupCtx, validateBlocksChan, &size)
		require.NoError(t, err)

		// Wait for goroutines to complete
		// err = errorGroup.Wait()
		// require.NoError(t, err)
	})

	t.Run("Fetch Blocks Batch", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		// The blocks are not stored, so catchup fetches them all.
		suite.MockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil).Maybe()
		defer suite.Cleanup()

		// Create test block
		blocks := testhelpers.CreateTestBlockChain(t, 2)
		targetHash := blocks[1].Header.Hash()

		// Set up HTTP mock
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder(
			"GET",
			fmt.Sprintf("http://test-peer/blocks/%s?n=1", blocks[1].Header.Hash().String()),
			httpmock.NewBytesResponder(200, func() []byte {
				blockBytes, _ := blocks[1].Bytes()
				return blockBytes
			}()),
		)

		// Call fetchBlocksBatch
		fetchedBlocks, err := suite.Server.fetchBlocksBatch(suite.Ctx, targetHash, 1, "test-peer-id", "http://test-peer")
		require.NoError(t, err)
		require.Len(t, fetchedBlocks, 1)
		assert.Equal(t, targetHash, fetchedBlocks[0].Header.Hash())
	})

	t.Run("Fetch Single Block", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		// The blocks are not stored, so catchup fetches them all.
		suite.MockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil).Maybe()
		defer suite.Cleanup()

		// Create test block
		blocks := testhelpers.CreateTestBlockChain(t, 2)
		targetHash := blocks[1].Header.Hash()

		// Set up HTTP mock
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder(
			"GET",
			fmt.Sprintf("http://test-peer/block/%s", targetHash.String()),
			httpmock.NewBytesResponder(200, func() []byte {
				blockBytes, _ := blocks[1].Bytes()
				return blockBytes
			}()),
		)

		// Call fetchSingleBlock
		fetchedBlock, err := suite.Server.fetchSingleBlock(suite.Ctx, targetHash, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", "http://test-peer")
		require.NoError(t, err)
		require.NotNil(t, fetchedBlock)
		assert.Equal(t, targetHash, fetchedBlock.Header.Hash())
	})
}

// TestFetchBlocksConcurrently_PerformanceCharacteristics documents current performance characteristics
func TestFetchBlocksConcurrently_PerformanceCharacteristics(t *testing.T) {
	t.Run("Memory_Usage_Pattern", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		// The blocks are not stored, so catchup fetches them all.
		suite.MockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil).Maybe()
		defer suite.Cleanup()

		numBlocks := 100
		blocks := testhelpers.CreateTestBlockChain(t, numBlocks+1)
		targetBlock := blocks[numBlocks]

		var headers []*model.BlockHeader
		for i := 1; i <= numBlocks; i++ {
			headers = append(headers, blocks[i].Header)
		}

		// Mock batch request for large batch processing
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Mock single large batch request - blocks returned in reverse order
		batchData := bytes.Buffer{}
		for i := numBlocks; i >= 1; i-- { // Reverse order
			blockBytes, err := blocks[i].Bytes()
			require.NoError(t, err)
			batchData.Write(blockBytes)
		}

		httpmock.RegisterResponder("GET", fmt.Sprintf("http://test-peer/blocks/%s?n=%d", blocks[numBlocks].Header.Hash().String(), numBlocks),
			httpmock.NewBytesResponder(200, batchData.Bytes()))

		// Create channels and counters
		var size atomic.Int64
		size.Store(int64(numBlocks))
		validateBlocksChan := make(chan blockForValidation, numBlocks)

		catchupCtx := &CatchupContext{
			blockUpTo:    targetBlock,
			baseURL:      "http://test-peer",
			blockHeaders: headers,
			commonAncestorMeta: &model.BlockHeaderMeta{
				Height: 0,
			},
		}

		// Call fetchBlocksConcurrently
		err := suite.Server.fetchBlocksConcurrently(suite.Ctx, catchupCtx, validateBlocksChan, &size)
		require.NoError(t, err)

		// Wait for goroutines to complete
		// err = errorGroup.Wait()
		// require.NoError(t, err)

		// Collect blocks from channel with timeout
		var receivedBlocks []*model.Block
		for i := 0; i < numBlocks; i++ {
			select {
			case item := <-validateBlocksChan:
				block := item.block
				receivedBlocks = append(receivedBlocks, block)
			case <-time.After(time.Second):
				t.Fatalf("Timeout waiting for block %d/%d", i+1, numBlocks)
			}
		}

		// Verify all blocks were received
		assert.Len(t, receivedBlocks, numBlocks)

		// Document current behavior:
		// - Large batch fetching with worker pool architecture
		// - Efficient memory usage with controlled worker concurrency
		// - Blocks are delivered in strict order despite parallel processing
		t.Logf("Worker pool architecture efficiently processes %d blocks", numBlocks)
		t.Logf("Memory usage is controlled with fixed worker pool size")
	})
}

// TestFetchBlocksConcurrently_EdgeCases tests edge cases and error conditions
func TestFetchBlocksConcurrently_EdgeCases(t *testing.T) {
	t.Run("Nil Headers", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		blocks := testhelpers.CreateTestBlockChain(t, 1)
		targetBlock := blocks[0]
		var headers []*model.BlockHeader // nil slice

		var size atomic.Int64
		size.Store(0)
		validateBlocksChan := make(chan blockForValidation, 1)

		catchupCtx := &CatchupContext{
			blockUpTo:    targetBlock,
			baseURL:      "http://test-peer",
			blockHeaders: headers,
			commonAncestorMeta: &model.BlockHeaderMeta{
				Height: 0,
			},
		}

		// Call fetchBlocksConcurrently
		err := suite.Server.fetchBlocksConcurrently(suite.Ctx, catchupCtx, validateBlocksChan, &size)
		require.NoError(t, err)

		// Wait for goroutines to complete
		// err = errorGroup.Wait()
		// require.NoError(t, err)
	})

	t.Run("Fetch Blocks Batch", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		// Create test block
		blocks := testhelpers.CreateTestBlockChain(t, 2)
		targetHash := blocks[1].Header.Hash()

		// Set up HTTP mock
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder(
			"GET",
			fmt.Sprintf("http://test-peer/blocks/%s?n=1", blocks[1].Header.Hash().String()),
			httpmock.NewBytesResponder(200, func() []byte {
				blockBytes, _ := blocks[1].Bytes()
				return blockBytes
			}()),
		)

		// Call fetchBlocksBatch
		fetchedBlocks, err := suite.Server.fetchBlocksBatch(suite.Ctx, targetHash, 1, "test-peer-id", "http://test-peer")
		require.NoError(t, err)
		require.Len(t, fetchedBlocks, 1)
		assert.Equal(t, targetHash, fetchedBlocks[0].Header.Hash())
	})

	t.Run("Fetch Single Block", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		// Create test block
		blocks := testhelpers.CreateTestBlockChain(t, 2)
		targetHash := blocks[1].Header.Hash()

		// Set up HTTP mock
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder(
			"GET",
			fmt.Sprintf("http://test-peer/block/%s", targetHash.String()),
			httpmock.NewBytesResponder(200, func() []byte {
				blockBytes, _ := blocks[1].Bytes()
				return blockBytes
			}()),
		)

		// Call fetchSingleBlock
		fetchedBlock, err := suite.Server.fetchSingleBlock(suite.Ctx, targetHash, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", "http://test-peer")
		require.NoError(t, err)
		require.NotNil(t, fetchedBlock)
		assert.Equal(t, targetHash, fetchedBlock.Header.Hash())
	})
}

// TestFetchBlocksBatch_CurrentBehavior documents the current behavior of fetchBlocksBatch function
func TestFetchBlocksBatch_CurrentBehavior(t *testing.T) {
	t.Run("Single Block Fetch", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		// Create test block
		blocks := testhelpers.CreateTestBlockChain(t, 2)
		targetHash := blocks[1].Header.Hash()

		// Set up HTTP mock
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder(
			"GET",
			fmt.Sprintf("http://test-peer/blocks/%s?n=1", blocks[1].Header.Hash().String()),
			httpmock.NewBytesResponder(200, func() []byte {
				blockBytes, _ := blocks[1].Bytes()
				return blockBytes
			}()),
		)

		// Call fetchBlocksBatch
		fetchedBlocks, err := suite.Server.fetchBlocksBatch(suite.Ctx, targetHash, 1, "test-peer-id", "http://test-peer")
		require.NoError(t, err)
		require.Len(t, fetchedBlocks, 1)
		assert.Equal(t, targetHash, fetchedBlocks[0].Header.Hash())
	})

	t.Run("Multiple Blocks Fetch", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		// Create test blocks
		blocks := testhelpers.CreateTestBlockChain(t, 4)
		targetHash := blocks[1].Header.Hash()

		// Set up HTTP mock to return multiple blocks
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder(
			"GET",
			fmt.Sprintf("http://test-peer/blocks/%s?n=3", targetHash.String()),
			httpmock.NewBytesResponder(200, func() []byte {
				// Concatenate multiple block bytes
				var allBytes []byte
				for i := 1; i <= 3; i++ {
					blockBytes, _ := blocks[i].Bytes()
					allBytes = append(allBytes, blockBytes...)
				}
				return allBytes
			}()),
		)

		// Call fetchBlocksBatch
		fetchedBlocks, err := suite.Server.fetchBlocksBatch(suite.Ctx, targetHash, 3, "test-peer-id", "http://test-peer")
		require.NoError(t, err)
		require.Len(t, fetchedBlocks, 3)

		// Verify blocks are returned in order
		for i, block := range fetchedBlocks {
			assert.Equal(t, blocks[i+1].Header.Hash(), block.Header.Hash())
		}
	})

	t.Run("Network Error Handling", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		blocks := testhelpers.CreateTestBlockChain(t, 2)
		targetHash := blocks[1].Header.Hash()

		httpmock.RegisterResponder(
			"GET",
			fmt.Sprintf("http://test-peer/blocks/%s?n=1", targetHash.String()),
			httpmock.NewErrorResponder(errors.NewNetworkError("network timeout")),
		)

		// Set up HTTP mock to return error
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Call fetchBlocksBatch - should return error
		fetchedBlocks, err := suite.Server.fetchBlocksBatch(suite.Ctx, targetHash, 1, "test-peer-id", "http://test-peer")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to get blocks from peer")
		require.Nil(t, fetchedBlocks)
	})

	// A peer that keeps streaming well-formed blocks past what was requested must not grow
	// the result past n: before bitcoin-sv/teranode#4742, fetchBlocksBatch read the whole
	// response into memory and looped until EOF, so a malicious/misbehaving peer answering
	// "n=1" with 3 blocks would return all 3 to the caller.
	t.Run("Peer Sends More Blocks Than Requested", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		blocks := testhelpers.CreateTestBlockChain(t, 4)
		targetHash := blocks[1].Header.Hash()

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder(
			"GET",
			fmt.Sprintf("http://test-peer/blocks/%s?n=1", targetHash.String()),
			httpmock.NewBytesResponder(200, func() []byte {
				var allBytes []byte
				for i := 1; i <= 3; i++ {
					blockBytes, _ := blocks[i].Bytes()
					allBytes = append(allBytes, blockBytes...)
				}
				return allBytes
			}()),
		)

		fetchedBlocks, err := suite.Server.fetchBlocksBatch(suite.Ctx, targetHash, 1, "test-peer-id", "http://test-peer")
		require.NoError(t, err)
		require.Len(t, fetchedBlocks, 1, "must stop at the requested count, not read every block the peer chose to send")
		assert.Equal(t, targetHash, fetchedBlocks[0].Header.Hash())
	})

	// A block message's subtree hash list length is an unvalidated wire varint
	// (model/Block.go), so streaming the parse instead of io.ReadAll-ing the response only
	// halves peak memory - it does not bound it. Without a per-message byte cap a peer can
	// still drive the parsed *model.Block unboundedly large (bitcoin-sv/teranode#4742,
	// review of #1741, ChiR1).
	t.Run("Peer Sends A Block Message Exceeding The Byte Cap", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		blocks := testhelpers.CreateTestBlockChain(t, 2)
		targetHash := blocks[1].Header.Hash()

		blockBytes, err := blocks[1].Bytes()
		require.NoError(t, err)

		// The cap sits strictly below the real (valid) block's size, so the only way this
		// fetch can fail is the cap tripping - not a malformed message.
		suite.Server.settings.BlockValidation.MaxIncomingBlockMessageBytes = int64(len(blockBytes) / 2)

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder(
			"GET",
			fmt.Sprintf("http://test-peer/blocks/%s?n=1", targetHash.String()),
			httpmock.NewBytesResponder(200, blockBytes),
		)

		fetchedBlocks, err := suite.Server.fetchBlocksBatch(suite.Ctx, targetHash, 1, "test-peer-id", "http://test-peer")
		require.Error(t, err)
		require.Nil(t, fetchedBlocks)
		assert.Contains(t, err.Error(), "exceeds")
		assert.Contains(t, err.Error(), "byte limit")
		assert.True(t, errors.Is(err, errors.ErrExternal), "an over-cap block message must be classified as a peer/external error, got: %v", err)
	})
}

// TestBatchFetchAndDistribute_BoundsPeerFetchDeadline covers ChiR2 from the #1741 review:
// batchFetchAndDistribute's ctx descends from the catchup channel consumer's service-lifetime
// context, which carries no deadline of its own. Before wrapping the fetchBlocksBatch call in
// an explicit context.WithTimeout, DoHTTPRequestBodyReader's own default-timeout fallback
// (used since bitcoin-sv/teranode#4742) would silently apply http_streaming_timeout (600 s in
// settings.conf) instead of the 30 s budget the equivalent fetchSingleBlock call sites already used.
// Assert the peer HTTP request actually carries a deadline no wider than that budget.
func TestBatchFetchAndDistribute_BoundsPeerFetchDeadline(t *testing.T) {
	suite := NewCatchupTestSuite(t)
	defer suite.Cleanup()

	blocks := testhelpers.CreateTestBlockChain(t, 2)
	targetBlock := blocks[1]
	blockHeaders := []*model.BlockHeader{targetBlock.Header}

	httpmock.ActivateNonDefault(util.HTTPClient())
	defer httpmock.DeactivateAndReset()

	var sawDeadline bool
	var remaining time.Duration

	httpmock.RegisterResponder(
		"GET",
		fmt.Sprintf("http://test-peer/blocks/%s?n=1", targetBlock.Header.Hash().String()),
		func(req *http.Request) (*http.Response, error) {
			deadline, ok := req.Context().Deadline()
			sawDeadline = ok

			if ok {
				remaining = time.Until(deadline)
			}

			blockBytes, err := targetBlock.Bytes()
			require.NoError(t, err)

			return httpmock.NewBytesResponse(200, blockBytes), nil
		},
	)

	workQueue := make(chan workItem, 1)

	err := suite.Server.batchFetchAndDistribute(context.Background(), blockHeaders, workQueue, "peerA", "http://test-peer", targetBlock, 1, 0, nil)
	require.NoError(t, err)

	require.True(t, sawDeadline, "peer block-batch fetch must run under a bounded context deadline, not an unbounded one")
	require.Greater(t, remaining, time.Duration(0))
	require.LessOrEqual(t, remaining, peerBlockFetchTimeout+time.Second, "peer fetch deadline must not silently widen to the http_streaming_timeout fallback")
}

// overSendP2PClient records UpdateCatchupError calls (the diagnostic path fetchBlocksBatch's
// over-send probe uses) and how many times any reputation-affecting P2PClientI method was
// invoked; every other method is inherited as a no-op from maliciousAbortP2PClient.
type overSendP2PClient struct {
	maliciousAbortP2PClient
	updateCatchupErrorCalls int
	lastCatchupError        string
	reputationChargingCalls int
}

func (o *overSendP2PClient) UpdateCatchupError(_ context.Context, _ string, errorMsg string) error {
	o.updateCatchupErrorCalls++
	o.lastCatchupError = errorMsg
	return nil
}

func (o *overSendP2PClient) RecordCatchupFailure(_ context.Context, _ string) error {
	o.reputationChargingCalls++
	return nil
}

func (o *overSendP2PClient) RecordCatchupFailureWithKind(_ context.Context, _, _, _ string) error {
	o.reputationChargingCalls++
	return nil
}

func (o *overSendP2PClient) RecordCatchupMalicious(_ context.Context, _ string) error {
	o.reputationChargingCalls++
	return nil
}

func (o *overSendP2PClient) AddBanScore(_ context.Context, _, _ string) error {
	o.reputationChargingCalls++
	return nil
}

// TestFetchBlocksBatch_OverSendIsDiagnosticOnly covers ChiR3 from the #1741 review: stopping the
// fetch loop at n (rather than reading every block the peer chose to send) means a peer padding
// correct data with extra blocks no longer aborts the whole catchup cycle - which is the right
// behaviour - but it also made the anomaly completely silent. The probe added after the loop
// must record the observation on the peer dashboard without charging reputation for it: padding
// on top of correct data is at least as likely to be a caching proxy or ?n= version skew as it
// is malice (mirrors the ErrBlockPolicyDeclined exemption in peer_metrics_helpers.go).
func TestFetchBlocksBatch_OverSendIsDiagnosticOnly(t *testing.T) {
	t.Run("peer sends more than requested: recorded, not charged", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		p2pClient := &overSendP2PClient{}
		suite.Server.p2pClient = p2pClient

		blocks := testhelpers.CreateTestBlockChain(t, 4)
		targetHash := blocks[1].Header.Hash()

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder(
			"GET",
			fmt.Sprintf("http://test-peer/blocks/%s?n=1", targetHash.String()),
			httpmock.NewBytesResponder(200, func() []byte {
				var allBytes []byte
				for i := 1; i <= 3; i++ {
					blockBytes, _ := blocks[i].Bytes()
					allBytes = append(allBytes, blockBytes...)
				}
				return allBytes
			}()),
		)

		fetchedBlocks, err := suite.Server.fetchBlocksBatch(suite.Ctx, targetHash, 1, "peerA", "http://test-peer")
		require.NoError(t, err)
		require.Len(t, fetchedBlocks, 1, "the requested block must still be returned, not discarded on padding")

		require.Equal(t, 1, p2pClient.updateCatchupErrorCalls, "the over-send must be recorded diagnostically")
		assert.Contains(t, p2pClient.lastCatchupError, "over-sent")
		require.Equal(t, 0, p2pClient.reputationChargingCalls, "an over-sending peer must never be reputation-charged for it")
	})

	t.Run("peer sends exactly what was requested: nothing recorded", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		p2pClient := &overSendP2PClient{}
		suite.Server.p2pClient = p2pClient

		blocks := testhelpers.CreateTestBlockChain(t, 2)
		targetHash := blocks[1].Header.Hash()

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder(
			"GET",
			fmt.Sprintf("http://test-peer/blocks/%s?n=1", targetHash.String()),
			httpmock.NewBytesResponder(200, func() []byte {
				blockBytes, _ := blocks[1].Bytes()
				return blockBytes
			}()),
		)

		fetchedBlocks, err := suite.Server.fetchBlocksBatch(suite.Ctx, targetHash, 1, "peerA", "http://test-peer")
		require.NoError(t, err)
		require.Len(t, fetchedBlocks, 1)

		require.Equal(t, 0, p2pClient.updateCatchupErrorCalls, "an honest peer answering exactly n must not be flagged")
	})

	// A peer can send the n blocks and then never end the response. The probe must give up on
	// its own short budget rather than hold the read until the fetch deadline (review of #1741,
	// ChiR6).
	t.Run("peer holds the response open after n blocks: probe gives up quickly", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		p2pClient := &overSendP2PClient{}
		suite.Server.p2pClient = p2pClient

		blocks := testhelpers.CreateTestBlockChain(t, 2)
		targetHash := blocks[1].Header.Hash()

		blockBytes, err := blocks[1].Bytes()
		require.NoError(t, err)

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder(
			"GET",
			fmt.Sprintf("http://test-peer/blocks/%s?n=1", targetHash.String()),
			func(req *http.Request) (*http.Response, error) {
				resp := httpmock.NewBytesResponse(200, nil)
				resp.Body = &stallAfterDataBody{data: blockBytes, done: req.Context().Done()}

				return resp, nil
			},
		)

		// suite.Ctx carries a 30s deadline, so without the probe's own budget this would take
		// the whole 30s and still return success.
		start := time.Now()
		fetchedBlocks, err := suite.Server.fetchBlocksBatch(suite.Ctx, targetHash, 1, "peerA", "http://test-peer")
		elapsed := time.Since(start)

		require.NoError(t, err)
		require.Len(t, fetchedBlocks, 1)
		require.Less(t, elapsed, overSendProbeTimeout+3*time.Second, "the over-send probe must not hold the read until the fetch deadline")
		require.Equal(t, 0, p2pClient.updateCatchupErrorCalls, "a stall is not an over-send and must not be reported as one")
	})
}

// stallAfterDataBody serves data and then blocks, like a peer that never ends the response,
// until done closes.
type stallAfterDataBody struct {
	data []byte
	off  int
	done <-chan struct{}
}

func (b *stallAfterDataBody) Read(p []byte) (int, error) {
	if b.off < len(b.data) {
		n := copy(p, b.data[b.off:])
		b.off += n

		return n, nil
	}

	<-b.done

	return 0, context.Canceled
}

func (b *stallAfterDataBody) Close() error { return nil }

// TestFetchSingleBlock_CurrentBehavior documents the current behavior of fetchSingleBlock function
func TestFetchSingleBlock_CurrentBehavior(t *testing.T) {
	t.Run("Successful Fetch", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		// Create test block
		blocks := testhelpers.CreateTestBlockChain(t, 2)
		targetHash := blocks[1].Header.Hash()

		// Set up HTTP mock
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder(
			"GET",
			fmt.Sprintf("http://test-peer/block/%s", targetHash.String()),
			httpmock.NewBytesResponder(200, func() []byte {
				blockBytes, _ := blocks[1].Bytes()
				return blockBytes
			}()),
		)

		// Call fetchSingleBlock
		fetchedBlock, err := suite.Server.fetchSingleBlock(suite.Ctx, targetHash, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", "http://test-peer")
		require.NoError(t, err)
		require.NotNil(t, fetchedBlock)
		assert.Equal(t, targetHash, fetchedBlock.Header.Hash())
	})

	t.Run("Network Error Handling", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		blocks := testhelpers.CreateTestBlockChain(t, 2)
		targetHash := blocks[1].Header.Hash()

		// Set up HTTP mock to return error
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder(
			"GET",
			fmt.Sprintf("http://test-peer/block/%s", targetHash.String()),
			httpmock.NewErrorResponder(errors.NewNetworkError("connection refused")),
		)

		// Call fetchSingleBlock - should return error
		fetchedBlock, err := suite.Server.fetchSingleBlock(suite.Ctx, targetHash, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", "http://test-peer")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to get block from peer")
		require.Nil(t, fetchedBlock)
	})

	t.Run("Invalid Block Data", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		blocks := testhelpers.CreateTestBlockChain(t, 2)
		targetHash := blocks[1].Header.Hash()

		// Set up HTTP mock to return invalid data
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder(
			"GET",
			fmt.Sprintf("http://test-peer/block/%s", targetHash.String()),
			httpmock.NewBytesResponder(200, []byte("invalid block data")),
		)

		// Call fetchSingleBlock - should return error
		fetchedBlock, err := suite.Server.fetchSingleBlock(suite.Ctx, targetHash, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", "http://test-peer")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to create block from bytes")
		require.Nil(t, fetchedBlock)
	})

	// See the matching fetchBlocksBatch case ("Peer Sends A Block Message Exceeding The Byte
	// Cap") for why a per-message byte cap is needed even with the streamed parse
	// (bitcoin-sv/teranode#4742, review of #1741, ChiR1).
	t.Run("Peer Sends A Block Message Exceeding The Byte Cap", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		blocks := testhelpers.CreateTestBlockChain(t, 2)
		targetHash := blocks[1].Header.Hash()

		blockBytes, err := blocks[1].Bytes()
		require.NoError(t, err)

		suite.Server.settings.BlockValidation.MaxIncomingBlockMessageBytes = int64(len(blockBytes) / 2)

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder(
			"GET",
			fmt.Sprintf("http://test-peer/block/%s", targetHash.String()),
			httpmock.NewBytesResponder(200, blockBytes),
		)

		fetchedBlock, err := suite.Server.fetchSingleBlock(suite.Ctx, targetHash, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", "http://test-peer")
		require.Error(t, err)
		require.Nil(t, fetchedBlock)
		assert.Contains(t, err.Error(), "exceeds")
		assert.Contains(t, err.Error(), "byte limit")
		assert.True(t, errors.Is(err, errors.ErrExternal), "an over-cap block message must be classified as a peer/external error, got: %v", err)
	})
}

// TestFetchSingleBlock_RejectsSubstitutedBlock pins the requested-hash check.
//
// The response body is entirely peer-chosen, so parsing to a well-formed block says
// nothing about it being the block that was asked for. Returning a substituted block
// is not a cosmetic mismatch: callers key the in-flight catchup marker on the
// requested hash but every later lookup on the served block, so accepting one leaves
// that marker undeletable and silently suppresses every subsequent honest
// announcement of the requested hash.
func TestFetchSingleBlock_RejectsSubstitutedBlock(t *testing.T) {
	suite := NewCatchupTestSuite(t)
	defer suite.Cleanup()

	blocks := testhelpers.CreateTestBlockChain(t, 3)
	requestedHash := blocks[2].Header.Hash()
	substitutedHash := blocks[1].Header.Hash()
	require.False(t, requestedHash.IsEqual(substitutedHash), "test needs two distinct blocks")

	httpmock.ActivateNonDefault(util.HTTPClient())
	defer httpmock.DeactivateAndReset()

	// The peer answers the request for blocks[2] with a valid, parseable block that is
	// simply a different one.
	substitutedBytes, err := blocks[1].Bytes()
	require.NoError(t, err)

	httpmock.RegisterResponder(
		"GET",
		fmt.Sprintf("http://test-peer/block/%s", requestedHash.String()),
		httpmock.NewBytesResponder(200, substitutedBytes),
	)

	fetchedBlock, err := suite.Server.fetchSingleBlock(suite.Ctx, requestedHash, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", "http://test-peer")
	require.Error(t, err)
	require.Nil(t, fetchedBlock, "a substituted block must not reach the caller")
	require.Contains(t, err.Error(), "for a different hash")
	require.Contains(t, err.Error(), substitutedHash.String(), "error should name what was actually served")
}

// TestSubtreeDataFetchTimeout_FailsClosed pins the resolution of the bound.
//
// The value guards a peer-controlled fetch, so "unset" and "unparsed" must not resolve
// to "unbounded". Every non-positive input, and a nil settings object, has to land on
// the default instead.
func TestSubtreeDataFetchTimeout_FailsClosed(t *testing.T) {
	t.Run("configured value is used", func(t *testing.T) {
		tSettings := test.CreateBaseTestSettings(t)
		tSettings.BlockValidation.SubtreeDataFetchTimeout = 42 * time.Second
		require.Equal(t, 42*time.Second, subtreeDataFetchTimeout(tSettings))
	})

	t.Run("non-positive falls back to the default", func(t *testing.T) {
		for _, configured := range []time.Duration{0, -1, -time.Hour} {
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.BlockValidation.SubtreeDataFetchTimeout = configured
			require.Equal(t, settings.DefaultSubtreeDataFetchTimeout, subtreeDataFetchTimeout(tSettings),
				"a %s setting must not mean unbounded", configured)
		}
	})

	t.Run("nil settings falls back to the default", func(t *testing.T) {
		require.Equal(t, settings.DefaultSubtreeDataFetchTimeout, subtreeDataFetchTimeout(nil))
	})
}

// TestFetchAndStoreSubtreeData_DetachedFetchIsBounded pins the deadline on the
// detached subtree_data fetch.
//
// fetchAndStoreSubtreeData detaches from sibling cancellation on purpose, so that one
// failing subtree in a batch does not abort the others. context.WithoutCancel also
// strips the deadline and yields a nil Done channel, which left the fetch unbounded in
// two compounding ways: the retry loop's `case <-ctx.Done()` abort could never be
// selected, so every attempt ran, and each attempt saw no deadline and installed a
// fresh http_streaming_timeout of its own. A peer answering 503 and then stalling held
// one fetch for maxAttempts x that timeout.
//
// The bound is asserted through the attempt count rather than wall-clock alone: a
// timing-only assertion would still pass if the loop ran to completion quickly.
func TestFetchAndStoreSubtreeData_DetachedFetchIsBounded(t *testing.T) {
	suite := NewCatchupTestSuite(t)
	defer suite.Cleanup()

	// Short enough that the retry backoff (250ms, then doubling) crosses it after the
	// first couple of attempts, instead of waiting on the production default.
	suite.Server.settings.BlockValidation.SubtreeDataFetchTimeout = 600 * time.Millisecond

	blocks := testhelpers.CreateTestBlockChain(t, 1)
	subtreeHash := &chainhash.Hash{0xab, 0xcd}

	httpmock.ActivateNonDefault(util.HTTPClient())
	defer httpmock.DeactivateAndReset()

	// 503 is retried (as is 429), so a peer that keeps answering 503 is the shape
	// that reaches all six attempts.
	url := fmt.Sprintf("http://test-peer/subtree_data/%s", subtreeHash.String())
	httpmock.RegisterResponder("GET", url, httpmock.NewStringResponder(503, "unavailable"))

	start := time.Now()
	// subtree is nil because the fetch fails before it is used; the parameter only
	// matters once bytes come back.
	err := suite.Server.fetchAndStoreSubtreeData(suite.Ctx, blocks[0], subtreeHash, nil, "test-peer-id", "http://test-peer", false, nil)
	elapsed := time.Since(start)

	require.Error(t, err)

	calls := httpmock.GetCallCountInfo()["GET "+url]
	require.GreaterOrEqual(t, calls, 1, "the fetch should have been attempted at least once")
	require.Less(t, calls, 6, "the retry loop must abort on the deadline rather than running every attempt")

	// The full backoff chain is 250ms+500ms+1s+2s+4s = 7.75s of sleeping alone, so an
	// unbounded run cannot finish anywhere near this.
	require.Less(t, elapsed, 5*time.Second, "the whole fetch must be bounded by one deadline, not one per attempt")

	// The duration is only half of what matters. A bound that fires as a context error
	// reads as a LOCAL failure to errors.IsLocalError, which suppresses alternative-peer
	// failover in fetchAndStoreSubtreeAndSubtreeData and stops recordCatchupPeerFailure
	// charging the peer, so the stalling peer would stay in rotation unrecorded. Before
	// the bound existed this same peer exhausted the retry loop and surfaced as
	// ErrServiceUnavailable, which is attributable, so losing that would be a regression
	// in exactly the case the bound exists to contain.
	require.False(t, errors.IsLocalError(err), "a peer that exhausts the bound must stay attributable, not read as a local failure")
	require.ErrorIs(t, err, errors.ErrServiceUnavailable)
	// The retry loop stops on its own budget (half the bound) or reports the deadline as
	// the peer's rejection, so the error names the rejection rather than a context error
	// for the caller to rewrite.
	require.Contains(t, err.Error(), "still rejected after")
}

// A peer that stalls without ever rejecting us gives the retry loop no rejection to report,
// so the fetch fails with a context error at the bound. The deferred fallback in
// fetchAndStoreSubtreeData must still turn that into an attributable error, or the stalling
// peer reads as a local failure and stays in rotation.
func TestFetchAndStoreSubtreeData_StallWithoutRejectionStaysAttributable(t *testing.T) {
	suite := NewCatchupTestSuite(t)
	defer suite.Cleanup()

	suite.Server.settings.BlockValidation.SubtreeDataFetchTimeout = 300 * time.Millisecond

	blocks := testhelpers.CreateTestBlockChain(t, 1)
	subtreeHash := &chainhash.Hash{0xab, 0xce}

	httpmock.ActivateNonDefault(util.HTTPClient())
	defer httpmock.DeactivateAndReset()

	url := fmt.Sprintf("http://test-peer/subtree_data/%s", subtreeHash.String())
	httpmock.RegisterResponder("GET", url, func(req *http.Request) (*http.Response, error) {
		<-req.Context().Done()
		return nil, req.Context().Err()
	})

	err := suite.Server.fetchAndStoreSubtreeData(suite.Ctx, blocks[0], subtreeHash, nil, "test-peer-id", "http://test-peer", false, nil)

	require.Error(t, err)
	require.False(t, errors.IsLocalError(err), "a stalling peer must stay attributable: %v", err)
	require.ErrorIs(t, err, errors.ErrServiceUnavailable)
	require.Contains(t, err.Error(), "exceeded the")
}

// Phase 2: Tests for optimized batch fetching and ordered delivery
func TestFetchBlocksConcurrently_OptimizedBehavior(t *testing.T) {
	t.Run("Ordered_Delivery_With_Batching", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		// The blocks are not stored, so catchup fetches them all.
		suite.MockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil).Maybe()
		defer suite.Cleanup()

		// Create test blockchain with 10 blocks
		blocks := testhelpers.CreateTestBlockChain(t, 10)

		// Create headers for blocks 1-5 (skip genesis)
		var blockHeaders []*model.BlockHeader
		for i := 1; i <= 5; i++ {
			blockHeaders = append(blockHeaders, blocks[i].Header)
		}

		// Mock HTTP responses - simulate batch fetching
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// The optimized function uses batch size of 5, so it will make 1 request for all 5 blocks
		// The request will be for the LAST block in the batch (blocks[5]), and blocks should be returned in reverse order
		batchData := bytes.Buffer{}
		for i := 5; i >= 1; i-- { // Reverse order: 5, 4, 3, 2, 1
			blockBytes, _ := blocks[i].Bytes()
			batchData.Write(blockBytes)
		}
		httpmock.RegisterResponder("GET", fmt.Sprintf("http://peer/blocks/%s?n=5", blocks[5].Hash().String()),
			httpmock.NewBytesResponder(200, batchData.Bytes()))

		// Test optimized fetching
		ctx := context.Background()
		validateBlocksChan := make(chan blockForValidation, 10)
		size := &atomic.Int64{}

		catchupCtx := &CatchupContext{
			blockUpTo:    blocks[5],
			baseURL:      "http://peer",
			blockHeaders: blockHeaders,
			commonAncestorMeta: &model.BlockHeaderMeta{
				Height: 0,
			},
		}

		err := suite.Server.fetchBlocksConcurrently(ctx, catchupCtx, validateBlocksChan, size)
		assert.NoError(t, err)

		// Wait for completion
		// err = errorGroup.Wait()
		// assert.NoError(t, err)

		// Collect blocks from channel with timeout
		var receivedBlocks []*model.Block
		for i := 0; i < 5; i++ {
			select {
			case item := <-validateBlocksChan:
				block := item.block
				receivedBlocks = append(receivedBlocks, block)
			case <-time.After(time.Second):
				t.Fatalf("Timeout waiting for block %d/%d", i+1, 5)
			}
		}

		// Verify all blocks received
		assert.Len(t, receivedBlocks, 5)

		// Verify blocks are in correct order
		for i, block := range receivedBlocks {
			expectedHash := blocks[i+1].Hash().String()
			actualHash := block.Hash().String()
			assert.Equal(t, expectedHash, actualHash, "Block %d should be in correct order", i+1)
		}

		// Verify we made 1 batch request instead of 5 individual requests
		assert.Equal(t, 1, httpmock.GetTotalCallCount(), "Should make 1 batch request instead of 5 individual requests")
	})

	t.Run("Efficient_Batching_Strategy", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		// The blocks are not stored, so catchup fetches them all.
		suite.MockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil).Maybe()
		defer suite.Cleanup()

		// Create test blockchain with 20 blocks
		blocks := testhelpers.CreateTestBlockChain(t, 20)

		// Create headers for blocks 1-15 (skip genesis)
		var blockHeaders []*model.BlockHeader
		for i := 1; i <= 15; i++ {
			blockHeaders = append(blockHeaders, blocks[i].Header)
		}

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Mock batch responses using regex pattern to match any batch request
		expectedBatches := 1

		httpmock.RegisterResponder("GET", `=~^http://peer/blocks/[a-f0-9]+\?n=\d+$`,
			func(req *http.Request) (*http.Response, error) {
				// Parse the batch size from the URL
				n := req.URL.Query().Get("n")
				// Accept the actual batch size used by implementation (15 for 15 blocks)
				if n != "15" {
					return httpmock.NewStringResponse(400, fmt.Sprintf("Invalid batch size: expected 15, got %s", n)), nil
				}

				// Create mock response with all 15 blocks in one batch - blocks returned in reverse order
				batchData := bytes.Buffer{}
				for i := 15; i >= 1; i-- { // Reverse order
					blockBytes, _ := blocks[i].Bytes()
					batchData.Write(blockBytes)
				}

				return httpmock.NewBytesResponse(200, batchData.Bytes()), nil
			})

		// Test optimized fetching
		ctx := context.Background()
		validateBlocksChan := make(chan blockForValidation, 20)
		size := &atomic.Int64{}

		catchupCtx := &CatchupContext{
			blockUpTo:    blocks[15],
			baseURL:      "http://peer",
			blockHeaders: blockHeaders,
			commonAncestorMeta: &model.BlockHeaderMeta{
				Height: 0,
			},
		}

		err := suite.Server.fetchBlocksConcurrently(ctx, catchupCtx, validateBlocksChan, size)
		assert.NoError(t, err)

		// Wait for completion
		// err = errorGroup.Wait()
		// assert.NoError(t, err)

		// Collect blocks from channel with timeout
		var receivedBlocks []*model.Block
		for i := 0; i < 15; i++ {
			select {
			case item := <-validateBlocksChan:
				block := item.block
				receivedBlocks = append(receivedBlocks, block)
			case <-time.After(time.Second):
				t.Fatalf("Timeout waiting for block %d/%d", i+1, 15)
			}
		}

		assert.Len(t, receivedBlocks, 15)

		// Verify blocks are in correct order
		for i, block := range receivedBlocks {
			expectedHash := blocks[i+1].Hash().String()
			actualHash := block.Hash().String()
			assert.Equal(t, expectedHash, actualHash, "Block %d should be in correct order", i+1)
		}

		// Verify we made 1 batch request instead of 15 individual requests
		assert.Equal(t, expectedBatches, httpmock.GetTotalCallCount(), "Should make 1 batch request for optimal efficiency")
	})

	t.Run("Large_Batch_Fetching", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		// The blocks are not stored, so catchup fetches them all.
		suite.MockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil).Maybe()
		defer suite.Cleanup()

		// Create test blockchain with 100 blocks
		blocks := testhelpers.CreateTestBlockChain(t, 101) // +1 for genesis

		// Create headers for blocks 1-100 (skip genesis)
		var blockHeaders []*model.BlockHeader
		for i := 1; i <= 100; i++ {
			blockHeaders = append(blockHeaders, blocks[i].Header)
		}

		// Mock HTTP responses for large batch requests
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Mock single large batch request (100 blocks) - blocks returned in reverse order
		batchData := bytes.Buffer{}
		for i := 100; i >= 1; i-- { // Reverse order
			blockBytes, _ := blocks[i].Bytes()
			batchData.Write(blockBytes)
		}
		httpmock.RegisterResponder("GET", fmt.Sprintf("http://peer/blocks/%s?n=100", blocks[100].Hash().String()),
			httpmock.NewBytesResponder(200, batchData.Bytes()))

		// Test high-performance fetching
		ctx := context.Background()
		validateBlocksChan := make(chan blockForValidation, 200)
		size := &atomic.Int64{}

		catchupCtx := &CatchupContext{
			blockUpTo:    blocks[100],
			baseURL:      "http://peer",
			blockHeaders: blockHeaders,
			commonAncestorMeta: &model.BlockHeaderMeta{
				Height: 0,
			},
		}

		err := suite.Server.fetchBlocksConcurrently(ctx, catchupCtx, validateBlocksChan, size)
		assert.NoError(t, err)

		// Wait for completion
		// err = errorGroup.Wait()
		// assert.NoError(t, err)

		// Collect blocks from channel with timeout
		var receivedBlocks []*model.Block
		for i := 0; i < 100; i++ {
			select {
			case item := <-validateBlocksChan:
				block := item.block
				receivedBlocks = append(receivedBlocks, block)
			case <-time.After(time.Second):
				t.Fatalf("Timeout waiting for block %d/%d", i+1, 100)
			}
		}

		// Verify all blocks received
		assert.Len(t, receivedBlocks, 100)

		// Verify blocks are in strict order (critical requirement)
		for i, block := range receivedBlocks {
			expectedHash := blocks[i+1].Hash().String()
			actualHash := block.Hash().String()
			assert.Equal(t, expectedHash, actualHash, "Block %d should be in strict chain order", i+1)
		}

		// Verify we made only 1 HTTP request for 100 blocks (maximum efficiency)
		assert.Equal(t, 1, httpmock.GetTotalCallCount(), "Should make 1 large batch request for 100 blocks")
	})

	t.Run("Multiple_Large_Batches_250_Blocks", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		// The blocks are not stored, so catchup fetches them all.
		suite.MockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil).Maybe()
		defer suite.Cleanup()

		// Create test blockchain with 250 blocks
		blocks := testhelpers.CreateTestBlockChain(t, 251) // +1 for genesis

		// Create headers for blocks 1-250 (skip genesis)
		var blockHeaders []*model.BlockHeader
		for i := 1; i <= 250; i++ {
			blockHeaders = append(blockHeaders, blocks[i].Header)
		}

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Mock 3 large batch requests (100, 100, 50)
		// Since the server requests blocks in batches and expects them in reverse order,
		// we need to mock the responses properly
		batches := []struct{ start, end, count int }{
			{1, 100, 100},   // Batch 1: blocks 1-100
			{101, 200, 100}, // Batch 2: blocks 101-200
			{201, 250, 50},  // Batch 3: blocks 201-250
		}

		for _, batch := range batches {
			batchData := bytes.Buffer{}
			// Return blocks in reverse order within the batch
			for i := batch.end; i >= batch.start; i-- {
				blockBytes, _ := blocks[i].Bytes()
				batchData.Write(blockBytes)
			}
			// Request uses the LAST block hash in the batch
			httpmock.RegisterResponder("GET", fmt.Sprintf("http://peer/blocks/%s?n=%d", blocks[batch.end].Hash().String(), batch.count),
				httpmock.NewBytesResponder(200, batchData.Bytes()))
		}

		// Test high-performance fetching
		ctx := context.Background()
		validateBlocksChan := make(chan blockForValidation, 300)
		size := &atomic.Int64{}

		catchupCtx := &CatchupContext{
			blockUpTo:    blocks[250],
			baseURL:      "http://peer",
			blockHeaders: blockHeaders,
			commonAncestorMeta: &model.BlockHeaderMeta{
				Height: 0,
			},
		}

		err := suite.Server.fetchBlocksConcurrently(ctx, catchupCtx, validateBlocksChan, size)
		assert.NoError(t, err)

		// Wait for completion
		// err = errorGroup.Wait()
		// assert.NoError(t, err)

		// Collect blocks from channel with timeout
		var receivedBlocks []*model.Block
		for i := 0; i < 250; i++ {
			select {
			case item := <-validateBlocksChan:
				block := item.block
				receivedBlocks = append(receivedBlocks, block)
			case <-time.After(time.Second):
				t.Fatalf("Timeout waiting for block %d/%d", i+1, 250)
			}
		}

		// Verify all blocks received
		assert.Len(t, receivedBlocks, 250)

		// Verify strict ordering (critical for validation pipeline)
		for i, block := range receivedBlocks {
			expectedHash := blocks[i+1].Hash().String()
			actualHash := block.Hash().String()
			assert.Equal(t, expectedHash, actualHash, "Block %d should be in strict chain order", i+1)
		}

		// Verify efficient batching - 3 large requests instead of 250 individual requests
		assert.Equal(t, 3, httpmock.GetTotalCallCount(), "Should make 3 large batch requests for maximum efficiency")
	})

	t.Run("Worker_Pool_Parallel_Processing", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		// The blocks are not stored, so catchup fetches them all.
		suite.MockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil).Maybe()
		defer suite.Cleanup()

		// Create test blockchain with 50 blocks
		blocks := testhelpers.CreateTestBlockChain(t, 51) // +1 for genesis

		// Create headers for blocks 1-50 (skip genesis)
		var blockHeaders []*model.BlockHeader
		for i := 1; i <= 50; i++ {
			blockHeaders = append(blockHeaders, blocks[i].Header)
		}

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Mock batch request with artificial delay to test parallel processing
		batchData := bytes.Buffer{}
		// Return blocks in reverse order (newest first)
		for i := 50; i >= 1; i-- {
			blockBytes, _ := blocks[i].Bytes()
			batchData.Write(blockBytes)
		}

		// Add delay to simulate network latency and verify parallel processing
		// Request uses last block's hash since we fetch in reverse
		httpmock.RegisterResponder("GET", fmt.Sprintf("http://peer/blocks/%s?n=50", blocks[50].Hash().String()),
			func(req *http.Request) (*http.Response, error) {
				time.Sleep(100 * time.Millisecond) // Simulate network delay
				return httpmock.NewBytesResponse(200, batchData.Bytes()), nil
			})

		// Measure processing time to verify parallel worker efficiency
		startTime := time.Now()

		// Test high-performance fetching
		ctx := context.Background()
		validateBlocksChan := make(chan blockForValidation, 100)
		size := &atomic.Int64{}

		catchupCtx := &CatchupContext{
			blockUpTo:    blocks[50],
			baseURL:      "http://peer",
			blockHeaders: blockHeaders,
			commonAncestorMeta: &model.BlockHeaderMeta{
				Height: 0,
			},
		}

		err := suite.Server.fetchBlocksConcurrently(ctx, catchupCtx, validateBlocksChan, size)
		assert.NoError(t, err)

		// Wait for completion
		// err = errorGroup.Wait()
		// assert.NoError(t, err)

		processingTime := time.Since(startTime)

		// Collect blocks from channel with timeout
		var receivedBlocks []*model.Block
		for i := 0; i < 50; i++ {
			select {
			case item := <-validateBlocksChan:
				block := item.block
				receivedBlocks = append(receivedBlocks, block)
			case <-time.After(time.Second):
				t.Fatalf("Timeout waiting for block %d/%d", i+1, 50)
			}
		}

		// Verify all blocks received in order
		assert.Len(t, receivedBlocks, 50)
		for i, block := range receivedBlocks {
			expectedHash := blocks[i+1].Hash().String()
			actualHash := block.Hash().String()
			assert.Equal(t, expectedHash, actualHash, "Block %d should be in strict chain order", i+1)
		}

		// Verify parallel processing efficiency
		// With 8 workers and 10ms subtree processing per block, 50 blocks should complete much faster than sequential
		// Sequential: 50 * 10ms = 500ms, Parallel with 8 workers: ~100ms + network delay
		assert.Less(t, processingTime, 300*time.Millisecond, "Parallel worker processing should be significantly faster than sequential")

		t.Logf("Processed 50 blocks with worker pool in %v (demonstrates parallel efficiency)", processingTime)
	})

	t.Run("Error_Handling_In_Worker_Pipeline", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		// The blocks are not stored, so catchup fetches them all.
		suite.MockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil).Maybe()
		defer suite.Cleanup()

		// Create test blockchain
		blocks := testhelpers.CreateTestBlockChain(t, 6)

		// Create headers for blocks 1-5
		var blockHeaders []*model.BlockHeader
		for i := 1; i <= 5; i++ {
			blockHeaders = append(blockHeaders, blocks[i].Header)
		}

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Mock HTTP error response
		// Request uses last block's hash since we fetch in reverse
		httpmock.RegisterResponder("GET", fmt.Sprintf("http://peer/blocks/%s?n=5", blocks[5].Hash().String()),
			httpmock.NewErrorResponder(errors.NewNetworkError("network error")))

		// Test error handling
		ctx := context.Background()
		validateBlocksChan := make(chan blockForValidation, 10)
		size := &atomic.Int64{}

		catchupCtx := &CatchupContext{
			blockUpTo:    blocks[5],
			baseURL:      "http://peer",
			blockHeaders: blockHeaders,
			commonAncestorMeta: &model.BlockHeaderMeta{
				Height: 0,
			},
		}

		err := suite.Server.fetchBlocksConcurrently(ctx, catchupCtx, validateBlocksChan, size)

		// The function should return an error when HTTP request fails
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "failed to fetch batch")

		// Channel should be closed with no blocks - don't try to read since error occurred
		// The channel will be closed by orderedDelivery but may be empty due to error
		select {
		case <-validateBlocksChan:
			// May receive some blocks before error, that's ok
		default:
			// Or may receive no blocks, that's also ok
		}
	})
}

// Phase 3: Tests for high-performance worker pool architecture
func TestFetchBlocksConcurrently_WorkerPoolArchitecture(t *testing.T) {
	t.Run("Large_Batch_Processing_100_Blocks", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		// The blocks are not stored, so catchup fetches them all.
		suite.MockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil).Maybe()
		defer suite.Cleanup()

		// Create test blockchain with 100 blocks
		blocks := testhelpers.CreateTestBlockChain(t, 101) // +1 for genesis

		// Create headers for blocks 1-100 (skip genesis)
		var blockHeaders []*model.BlockHeader
		for i := 1; i <= 100; i++ {
			blockHeaders = append(blockHeaders, blocks[i].Header)
		}

		// Mock HTTP responses for large batch requests
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Mock single large batch request (100 blocks) - blocks returned in reverse order
		batchData := bytes.Buffer{}
		for i := 100; i >= 1; i-- { // Reverse order
			blockBytes, _ := blocks[i].Bytes()
			batchData.Write(blockBytes)
		}
		httpmock.RegisterResponder("GET", fmt.Sprintf("http://peer/blocks/%s?n=100", blocks[100].Hash().String()),
			httpmock.NewBytesResponder(200, batchData.Bytes()))

		// Test high-performance fetching
		ctx := context.Background()
		validateBlocksChan := make(chan blockForValidation, 200)
		size := &atomic.Int64{}

		catchupCtx := &CatchupContext{
			blockUpTo:    blocks[100],
			baseURL:      "http://peer",
			blockHeaders: blockHeaders,
			commonAncestorMeta: &model.BlockHeaderMeta{
				Height: 0,
			},
		}

		err := suite.Server.fetchBlocksConcurrently(ctx, catchupCtx, validateBlocksChan, size)
		assert.NoError(t, err)

		// Wait for completion
		// err = errorGroup.Wait()
		// assert.NoError(t, err)

		// Collect blocks from channel with timeout
		var receivedBlocks []*model.Block
		for i := 0; i < 100; i++ {
			select {
			case item := <-validateBlocksChan:
				block := item.block
				receivedBlocks = append(receivedBlocks, block)
			case <-time.After(time.Second):
				t.Fatalf("Timeout waiting for block %d/%d", i+1, 100)
			}
		}

		// Verify all blocks received
		assert.Len(t, receivedBlocks, 100)

		// Verify blocks are in strict order (critical requirement)
		for i, block := range receivedBlocks {
			expectedHash := blocks[i+1].Hash().String()
			actualHash := block.Hash().String()
			assert.Equal(t, expectedHash, actualHash, "Block %d should be in strict chain order", i+1)
		}

		// Verify we made only 1 HTTP request for 100 blocks (maximum efficiency)
		assert.Equal(t, 1, httpmock.GetTotalCallCount(), "Should make 1 large batch request for 100 blocks")
	})
}

// TestSubtreeFunctions tests all subtree-related functions for complete coverage
func TestSubtreeFunctions(t *testing.T) {
	txs := transactions.CreateTestTransactionChainWithCount(t, 5)

	subtree, err := subtreepkg.NewIncompleteTreeByLeafCount(4)
	assert.NoError(t, err)

	require.NoError(t, subtree.AddCoinbaseNode())
	require.NoError(t, subtree.AddNode(*txs[1].TxIDChainHash(), 1, 11))
	require.NoError(t, subtree.AddNode(*txs[2].TxIDChainHash(), 2, 12))
	require.NoError(t, subtree.AddNode(*txs[3].TxIDChainHash(), 3, 13))

	subtreeHash := subtree.RootHash()

	subtreeData := subtreepkg.NewSubtreeData(subtree)
	require.NoError(t, subtreeData.AddTx(txs[0], 0))
	require.NoError(t, subtreeData.AddTx(txs[1], 1))
	require.NoError(t, subtreeData.AddTx(txs[2], 2))
	require.NoError(t, subtreeData.AddTx(txs[3], 3))

	subtreeDataBytes, err := subtreeData.Serialize()
	require.NoError(t, err)

	t.Run("fetchSubtreeFromPeer_Success", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		subtreeHash := &chainhash.Hash{0x01, 0x02, 0x03}
		expectedData := []byte("mock subtree data")

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder("GET",
			fmt.Sprintf("http://test-peer/subtree/%s", subtreeHash.String()),
			httpmock.NewBytesResponder(200, expectedData))

		result, err := suite.Server.fetchSubtreeFromPeer(suite.Ctx, subtreeHash, "test-peer-id", "http://test-peer", false)
		assert.NoError(t, err)
		assert.Equal(t, expectedData, result)
	})

	t.Run("fetchSubtreeFromPeer_HTTPError", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		subtreeHash := &chainhash.Hash{0x01, 0x02, 0x03}

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder("GET",
			fmt.Sprintf("http://test-peer/subtree/%s", subtreeHash.String()),
			httpmock.NewStringResponder(500, "Internal Server Error"))

		result, err := suite.Server.fetchSubtreeFromPeer(suite.Ctx, subtreeHash, "test-peer-id", "http://test-peer", false)
		assert.Error(t, err)
		assert.Nil(t, result)
		assert.Contains(t, err.Error(), "failed to fetch subtree")
	})

	t.Run("fetchSubtreeFromPeer_EmptyResponse", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		subtreeHash := &chainhash.Hash{0x01, 0x02, 0x03}

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder("GET",
			fmt.Sprintf("http://test-peer/subtree/%s", subtreeHash.String()),
			httpmock.NewBytesResponder(200, []byte{}))

		result, err := suite.Server.fetchSubtreeFromPeer(suite.Ctx, subtreeHash, "test-peer-id", "http://test-peer", false)
		assert.Error(t, err)
		assert.Nil(t, result)
		assert.Contains(t, err.Error(), "empty subtree received")
	})

	t.Run("fetchSubtreeDataFromPeer_Success", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		subtreeHash := &chainhash.Hash{0x01, 0x02, 0x03}
		expectedData := []byte("mock subtree data content")

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder("GET",
			fmt.Sprintf("http://test-peer/subtree_data/%s", subtreeHash.String()),
			httpmock.NewBytesResponder(200, expectedData))

		reader, err := suite.Server.fetchSubtreeDataFromPeer(suite.Ctx, subtreeHash, "test-peer-id", "http://test-peer", false)
		assert.NoError(t, err)
		assert.NotNil(t, reader)
		defer reader.Close()

		// Read the data from the reader
		data, err := io.ReadAll(reader)
		assert.NoError(t, err)
		assert.Equal(t, expectedData, data)
	})

	t.Run("fetchSubtreeDataFromPeer_HTTPError", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		subtreeHash := &chainhash.Hash{0x01, 0x02, 0x03}

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder("GET",
			fmt.Sprintf("http://test-peer/subtree_data/%s", subtreeHash.String()),
			httpmock.NewStringResponder(404, "Not Found"))

		result, err := suite.Server.fetchSubtreeDataFromPeer(suite.Ctx, subtreeHash, "test-peer-id", "http://test-peer", false)
		assert.Error(t, err)
		assert.Nil(t, result)
		assert.Contains(t, err.Error(), "failed to fetch subtree data from")
	})

	t.Run("fetchSubtreeDataFromPeer_EmptyResponse", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		subtreeHash := &chainhash.Hash{0x01, 0x02, 0x03}

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder("GET",
			fmt.Sprintf("http://test-peer/subtree_data/%s", subtreeHash.String()),
			httpmock.NewBytesResponder(200, []byte{}))

		reader, err := suite.Server.fetchSubtreeDataFromPeer(suite.Ctx, subtreeHash, "test-peer-id", "http://test-peer", false)
		// Empty response is not an error for the fetcher - it just returns an empty reader
		assert.NoError(t, err)
		assert.NotNil(t, reader)
		defer reader.Close()

		// Read the data from the reader - should be empty
		data, err := io.ReadAll(reader)
		assert.NoError(t, err)
		assert.Empty(t, data)
	})

	t.Run("fetchAndStoreSubtreeAndSubtreeData_Success", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		suite.Server.subtreeStore = memory.New()

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Create node hashes for the subtree endpoint (raw hashes, not serialized subtree)
		var nodeHashes []byte
		// First is coinbase placeholder
		nodeHashes = append(nodeHashes, subtreepkg.CoinbasePlaceholderHashValue[:]...)
		// Then the transaction hashes
		nodeHashes = append(nodeHashes, txs[1].TxIDChainHash()[:]...)
		nodeHashes = append(nodeHashes, txs[2].TxIDChainHash()[:]...)
		nodeHashes = append(nodeHashes, txs[3].TxIDChainHash()[:]...)

		// Mock both subtree and subtree_data endpoints
		httpmock.RegisterResponder("GET",
			fmt.Sprintf("http://test-peer/subtree/%s", subtreeHash.String()),
			httpmock.NewBytesResponder(200, nodeHashes))

		httpmock.RegisterResponder("GET",
			fmt.Sprintf("http://test-peer/subtree_data/%s", subtreeHash.String()),
			httpmock.NewBytesResponder(200, subtreeDataBytes))

		// Create a dummy block for the test
		testBlock := &model.Block{
			Height: 100,
		}
		_, err = suite.Server.fetchAndStoreSubtreeAndSubtreeData(suite.Ctx, testBlock, subtreeHash, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", "http://test-peer", nil)
		assert.NoError(t, err)

		// Verify both were stored in subtreeStore
		storedSubtreeBytes, err := suite.Server.subtreeStore.Get(suite.Ctx, subtreeHash[:], fileformat.FileTypeSubtreeToCheck)
		assert.NoError(t, err)

		subtreeFromStore := &subtreepkg.Subtree{}
		err = subtreeFromStore.Deserialize(storedSubtreeBytes)
		assert.NoError(t, err)
		assert.Equal(t, subtreeFromStore.RootHash(), subtreeHash)

		storedSubtreeDataBytes, err := suite.Server.subtreeStore.Get(suite.Ctx, subtreeHash[:], fileformat.FileTypeSubtreeData)
		assert.NoError(t, err)

		storedSubtreeData, err := subtreepkg.NewSubtreeDataFromBytes(subtree, storedSubtreeDataBytes)
		assert.NoError(t, err)

		// check that all the transactions are still in there
		assert.Equal(t, 4, len(storedSubtreeData.Txs))
		assert.Nil(t, storedSubtreeData.Txs[0]) // coinbase tx is not stored in subtree data
		assert.Equal(t, txs[1].TxIDChainHash(), storedSubtreeData.Txs[1].TxIDChainHash())
		assert.Equal(t, txs[2].TxIDChainHash(), storedSubtreeData.Txs[2].TxIDChainHash())
		assert.Equal(t, txs[3].TxIDChainHash(), storedSubtreeData.Txs[3].TxIDChainHash())
	})

	t.Run("fetchAndStoreSubtreeAndSubtreeData_SubtreeError", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		suite.Server.subtreeStore = memory.New()

		subtreeHash := &chainhash.Hash{0x01, 0x02, 0x03}

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Mock subtree endpoint to fail
		httpmock.RegisterResponder("GET",
			fmt.Sprintf("http://test-peer/subtree/%s", subtreeHash.String()),
			httpmock.NewStringResponder(500, "Internal Server Error"))

		// Mock subtree_data endpoint to succeed
		httpmock.RegisterResponder("GET",
			fmt.Sprintf("http://test-peer/subtree_data/%s", subtreeHash.String()),
			httpmock.NewBytesResponder(200, []byte("data")))

		// Create a dummy block for the test
		testBlock := &model.Block{
			Height: 100,
		}

		_, err := suite.Server.fetchAndStoreSubtreeAndSubtreeData(suite.Ctx, testBlock, subtreeHash, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", "http://test-peer", nil)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "failed to fetch subtree from")
	})

	t.Run("fetchAndStoreSubtreeAndSubtreeData_SubtreeDataError", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		suite.Server.subtreeStore = memory.New()

		// The outer subtreeHash is the real root of the node bytes served below. It has to be: the
		// subtree fetch must SUCCEED here (the fetch-side root check would otherwise reject the bytes
		// and this test would never reach the subtree_data failure it exists to cover) —
		// bitcoin-sv/teranode#4692.

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Create node hashes for the subtree endpoint (raw hashes, not serialized subtree)
		var nodeHashes []byte
		// First is coinbase placeholder
		nodeHashes = append(nodeHashes, subtreepkg.CoinbasePlaceholderHashValue[:]...)
		// Then the transaction hashes
		nodeHashes = append(nodeHashes, txs[1].TxIDChainHash()[:]...)
		nodeHashes = append(nodeHashes, txs[2].TxIDChainHash()[:]...)
		nodeHashes = append(nodeHashes, txs[3].TxIDChainHash()[:]...)

		// Mock subtree endpoint to succeed
		httpmock.RegisterResponder("GET",
			fmt.Sprintf("http://test-peer/subtree/%s", subtreeHash.String()),
			httpmock.NewBytesResponder(200, nodeHashes))

		// Mock subtree_data endpoint to fail
		httpmock.RegisterResponder("GET",
			fmt.Sprintf("http://test-peer/subtree_data/%s", subtreeHash.String()),
			httpmock.NewStringResponder(404, "Not Found"))

		// Create a dummy block for the test
		testBlock := &model.Block{
			Height: 100,
		}
		_, err := suite.Server.fetchAndStoreSubtreeAndSubtreeData(suite.Ctx, testBlock, subtreeHash, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", "http://test-peer", nil)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "failed to fetch subtree data from")
	})

	t.Run("fetchSubtreeDataForBlock_NoSubtrees", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		// Create block with no subtrees
		block := &model.Block{
			Subtrees: []*chainhash.Hash{}, // Empty subtrees
		}

		_, _, err := suite.Server.fetchSubtreeDataForBlock(suite.Ctx, block, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", "http://test-peer")
		assert.NoError(t, err) // Should return early with no error
	})

	t.Run("fetchSubtreeDataForBlock_SubtreeError", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		suite.Server.subtreeStore = memory.New()

		// Create block with subtree
		subtreeHash := createTestHash("error-subtree")

		block := &model.Block{
			Subtrees: []*chainhash.Hash{subtreeHash},
		}

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Mock subtree endpoint to fail
		httpmock.RegisterResponder("GET",
			fmt.Sprintf("http://test-peer/subtree/%s", subtreeHash.String()),
			httpmock.NewStringResponder(500, "Internal Server Error"))

		_, _, err := suite.Server.fetchSubtreeDataForBlock(suite.Ctx, block, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", "http://test-peer")
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "Failed to fetch subtree data for block")
	})

	t.Run("fetchSubtreeDataForBlock_SubtreeDataError", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		suite.Server.subtreeStore = memory.New()

		// Create block with subtree
		subtreeHash := createTestHash("data-error-subtree")

		block := &model.Block{
			Subtrees: []*chainhash.Hash{subtreeHash},
		}

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Create minimal valid node hashes for the subtree endpoint
		// Just one hash to make it valid
		nodeHashes := make([]byte, chainhash.HashSize)

		// Mock subtree endpoint to succeed
		httpmock.RegisterResponder("GET",
			fmt.Sprintf("http://test-peer/subtree/%s", subtreeHash.String()),
			httpmock.NewBytesResponder(200, nodeHashes))

		// Mock subtree_data endpoint to fail
		httpmock.RegisterResponder("GET",
			fmt.Sprintf("http://test-peer/subtree_data/%s", subtreeHash.String()),
			httpmock.NewStringResponder(404, "Not Found"))

		_, _, err := suite.Server.fetchSubtreeDataForBlock(suite.Ctx, block, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", "http://test-peer")
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "Failed to fetch subtree data for block")
	})
}

// TestFetchBlocksConcurrentlyOptimized tests the deprecated alias function
func TestFetchBlocksConcurrentlyOptimized(t *testing.T) {
	t.Run("BackwardCompatibilityAlias", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		// The blocks are not stored, so catchup fetches them all.
		suite.MockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil).Maybe()
		defer suite.Cleanup()

		// Create test blocks
		blocks := testhelpers.CreateTestBlockChain(t, 3)
		targetBlock := blocks[2]
		headers := []*model.BlockHeader{blocks[1].Header, blocks[2].Header}

		// Set up HTTP mock for block fetching
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Mock batch request - return blocks in reverse order (newest first)
		var batchData bytes.Buffer
		// Write blocks 2, 1 (reverse order)
		blockBytes2, _ := blocks[2].Bytes()
		batchData.Write(blockBytes2)
		blockBytes1, _ := blocks[1].Bytes()
		batchData.Write(blockBytes1)

		// Request uses last block's hash since we fetch in reverse
		httpmock.RegisterResponder("GET",
			fmt.Sprintf("http://test-peer/blocks/%s?n=2", blocks[2].Header.Hash().String()),
			httpmock.NewBytesResponder(200, batchData.Bytes()))

		// Create channels and size counter
		var size atomic.Int64
		size.Store(2)
		validateBlocksChan := make(chan blockForValidation, 2)

		catchupCtx := &CatchupContext{
			blockUpTo:    targetBlock,
			baseURL:      "http://test-peer",
			blockHeaders: headers,
			commonAncestorMeta: &model.BlockHeaderMeta{
				Height: 0,
			},
		}

		// Call the deprecated alias function
		err := suite.Server.fetchBlocksConcurrently(suite.Ctx, catchupCtx, validateBlocksChan, &size)
		assert.NoError(t, err)

		// Wait for completion
		// err = errorGroup.Wait()
		// assert.NoError(t, err)

		// Verify blocks were processed
		var receivedBlocks []*model.Block
		for i := 0; i < 2; i++ {
			select {
			case item := <-validateBlocksChan:
				block := item.block
				receivedBlocks = append(receivedBlocks, block)
			case <-time.After(time.Second):
				t.Fatalf("Timeout waiting for block %d", i+1)
			}
		}

		assert.Len(t, receivedBlocks, 2)
		// Verify blocks are in correct order
		assert.Equal(t, blocks[1].Header.Hash(), receivedBlocks[0].Header.Hash())
		assert.Equal(t, blocks[2].Header.Hash(), receivedBlocks[1].Header.Hash())
	})
}

// TestFetchSubtreeDataForBlock tests the fetchSubtreeDataForBlock function comprehensively
func TestFetchSubtreeDataForBlock(t *testing.T) {
	httpmock.ActivateNonDefault(util.HTTPClient())
	defer httpmock.DeactivateAndReset()

	logger := ulogger.TestLogger{}
	mockSubtreeStore := memory.New()
	settings := test.CreateBaseTestSettings(t)
	server := &Server{
		logger:       logger,
		subtreeStore: mockSubtreeStore,
		settings:     settings,
	}

	baseURL := "http://test-peer:8080"
	ctx := context.Background()

	// CreateTestTransactionChainWithCount returns count-1 transactions, so 13 yields txs[0..11]:
	// txs[0..3] for the shared single-subtree fixture below (identical for any count — the chain is
	// derived from a fixed key in a fixed order) plus nine more for MultipleSubtrees' three
	// genuinely distinct subtrees.
	txs := transactions.CreateTestTransactionChainWithCount(t, 13)

	subtree, err := subtreepkg.NewIncompleteTreeByLeafCount(4)
	assert.NoError(t, err)

	require.NoError(t, subtree.AddCoinbaseNode())
	require.NoError(t, subtree.AddNode(*txs[1].TxIDChainHash(), 1, 11))
	require.NoError(t, subtree.AddNode(*txs[2].TxIDChainHash(), 2, 12))
	require.NoError(t, subtree.AddNode(*txs[3].TxIDChainHash(), 3, 13))

	subtreeHash := subtree.RootHash()

	// subtreeBytes not needed - we use raw node hashes instead
	// subtreeBytes, err := subtree.Serialize()
	// require.NoError(t, err)

	subtreeData := subtreepkg.NewSubtreeData(subtree)
	require.NoError(t, subtreeData.AddTx(txs[0], 0))
	require.NoError(t, subtreeData.AddTx(txs[1], 1))
	require.NoError(t, subtreeData.AddTx(txs[2], 2))
	require.NoError(t, subtreeData.AddTx(txs[3], 3))

	subtreeDataBytes, err := subtreeData.Serialize()
	require.NoError(t, err)

	t.Run("NoSubtrees", func(t *testing.T) {
		// Test block with no subtrees
		block := &model.Block{
			Subtrees: []*chainhash.Hash{}, // Empty subtrees
		}

		_, _, err := server.fetchSubtreeDataForBlock(ctx, block, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", baseURL)
		assert.NoError(t, err)
	})

	t.Run("SingleSubtree", func(t *testing.T) {
		block := &model.Block{
			Subtrees: []*chainhash.Hash{subtreeHash},
		}

		// Mock HTTP responses for subtree and subtreeData
		subtreeURL := fmt.Sprintf("%s/subtree/%s", baseURL, subtreeHash.String())
		subtreeDataURL := fmt.Sprintf("%s/subtree_data/%s", baseURL, subtreeHash.String())

		// Create node hashes for the subtree endpoint (raw hashes, not serialized subtree)
		var nodeHashes []byte
		// First is coinbase placeholder
		nodeHashes = append(nodeHashes, subtreepkg.CoinbasePlaceholderHashValue[:]...)
		// Then the transaction hashes
		nodeHashes = append(nodeHashes, txs[1].TxIDChainHash()[:]...)
		nodeHashes = append(nodeHashes, txs[2].TxIDChainHash()[:]...)
		nodeHashes = append(nodeHashes, txs[3].TxIDChainHash()[:]...)

		httpmock.RegisterResponder("GET", subtreeURL,
			httpmock.NewBytesResponder(200, nodeHashes))
		httpmock.RegisterResponder("GET", subtreeDataURL,
			httpmock.NewBytesResponder(200, subtreeDataBytes))

		_, _, err := server.fetchSubtreeDataForBlock(ctx, block, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", baseURL)
		assert.NoError(t, err)
	})

	t.Run("MultipleSubtrees", func(t *testing.T) {
		// THREE genuinely distinct subtrees, each requested under the root its own served node bytes
		// hash to — which the fetch-side root check requires (bitcoin-sv/teranode#4692).
		//
		// Naming one hash three times would not do, and neither would reusing the enclosing
		// fixture's subtree: fetchAndStoreSubtree starts with findLocalSubtreeFile, so a hash already
		// in the store (SingleSubtree above fetched AND STORED that one into this function's shared
		// store) or one a sibling goroutine has just written takes the local-load branch and never
		// fetches. Either way the fan-out this sub-test exists for would collapse, timing-dependently,
		// into a duplicate of SingleSubtree. Leaf offsets 3/6/9 keep all three clear of it.
		one := distinctFetchSubtree(t, txs, 3)
		two := distinctFetchSubtree(t, txs, 6)
		three := distinctFetchSubtree(t, txs, 9)

		block := &model.Block{
			Subtrees: []*chainhash.Hash{one.hash, two.hash, three.hash},
		}
		require.False(t, one.hash.IsEqual(two.hash) || two.hash.IsEqual(three.hash) || one.hash.IsEqual(three.hash),
			"the three subtrees must be distinct, or the fan-out is not exercised")
		require.False(t, one.hash.IsEqual(subtreeHash) || two.hash.IsEqual(subtreeHash) || three.hash.IsEqual(subtreeHash),
			"none may be the already-stored subtree, or it is served from the store and never fetched")

		// Zero the counters (not Reset, which would drop the sibling sub-tests' responders) so the
		// call-count assertions below measure only this sub-test.
		httpmock.ZeroCallCounters()

		for _, s := range []fetchSubtreeFixture{one, two, three} {
			httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree/%s", baseURL, s.hash.String()),
				httpmock.NewBytesResponder(200, s.nodeBytes))
			httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree_data/%s", baseURL, s.hash.String()),
				httpmock.NewBytesResponder(200, s.dataBytes))
		}

		_, _, err := server.fetchSubtreeDataForBlock(ctx, block, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", baseURL)
		assert.NoError(t, err)

		// State what this actually exercised: all three were fetched from the peer, so the fan-out
		// really did run three times rather than collapsing onto one local load.
		counts := httpmock.GetCallCountInfo()
		for _, s := range []fetchSubtreeFixture{one, two, three} {
			require.Equal(t, 1, counts["GET "+fmt.Sprintf("%s/subtree/%s", baseURL, s.hash.String())],
				"each distinct subtree must be fetched exactly once")
		}
	})

	t.Run("SubtreeFetchError", func(t *testing.T) {
		subtreeHash := createTestHash("error-subtree")
		block := &model.Block{
			Subtrees: []*chainhash.Hash{subtreeHash},
		}

		// Mock error response
		subtreeURL := fmt.Sprintf("%s/subtree/%s", baseURL, subtreeHash.String())
		httpmock.RegisterResponder("GET", subtreeURL,
			httpmock.NewErrorResponder(errors.NewNetworkError("subtree fetch error")))

		_, _, err := server.fetchSubtreeDataForBlock(ctx, block, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", baseURL)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "Failed to fetch subtree data for block")
	})

	t.Run("ContextCancellation", func(t *testing.T) {
		subtreeHash := createTestHash("cancel-subtree")
		block := &model.Block{
			Subtrees: []*chainhash.Hash{subtreeHash},
		}

		// Set up HTTP mocks that will be cancelled
		httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree/%s", baseURL, subtreeHash.String()),
			func(req *http.Request) (*http.Response, error) {
				// Check if context is cancelled
				select {
				case <-req.Context().Done():
					return nil, req.Context().Err()
				default:
					return httpmock.NewStringResponse(500, "error"), nil
				}
			},
		)
		httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree_data/%s", baseURL, subtreeHash.String()),
			func(req *http.Request) (*http.Response, error) {
				// Check if context is cancelled
				select {
				case <-req.Context().Done():
					return nil, req.Context().Err()
				default:
					return httpmock.NewStringResponse(500, "error"), nil
				}
			},
		)

		// Create cancelled context
		cancelCtx, cancel := context.WithCancel(ctx)
		cancel() // Cancel immediately

		_, _, err := server.fetchSubtreeDataForBlock(cancelCtx, block, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", baseURL)
		assert.Error(t, err)
		// Check for either context canceled or the wrapped error containing context cancellation
		assert.True(t,
			strings.Contains(err.Error(), "context canceled") ||
				strings.Contains(err.Error(), "context cancelled") ||
				strings.Contains(err.Error(), "Failed to fetch subtree data for block"),
			"Expected error to contain context cancellation or fetch failure, got: %s", err.Error())
	})
}

// gatedStreamingBodyGB is an io.ReadCloser that returns a body in two halves: the first
// half is yielded immediately, the second half blocks on `release` and respects `ctx`
// cancellation. Used by TestFetchSubtreeDataForBlock_SiblingFailureDoesNotCancelInFlight
// to emulate an upstream that is mid-stream when a sibling failure triggers errgroup
// cancellation — letting the test prove whether the in-flight body gets cancelled or
// runs to completion.
type gatedStreamingBodyGB struct {
	ctx      context.Context
	release  <-chan struct{}
	first    []byte
	second   []byte
	deadline time.Time
	sent     int
}

func (g *gatedStreamingBodyGB) Read(p []byte) (int, error) {
	if g.sent < len(g.first) {
		n := copy(p, g.first[g.sent:])
		g.sent += n
		return n, nil
	}
	if g.sent == len(g.first) {
		// Wait for the sibling failure to be signalled.
		select {
		case <-g.release:
		case <-g.ctx.Done():
			return 0, g.ctx.Err()
		case <-time.After(time.Until(g.deadline)):
			return 0, errors.NewProcessingError("gatedStreamingBodyGB: gate never released")
		}
		// After the gate opens, give the errgroup time to actually propagate
		// cancellation through req.Context(). Pre-fix req.Context() == gCtx so this
		// observes the cancellation; post-fix req.Context() is detached so this
		// times out and we proceed to deliver the second half.
		propagationDeadline := time.Now().Add(200 * time.Millisecond)
		for time.Now().Before(propagationDeadline) {
			if err := g.ctx.Err(); err != nil {
				return 0, err
			}
			runtime.Gosched()
			time.Sleep(time.Millisecond)
		}
	}
	offset := g.sent - len(g.first)
	if offset >= len(g.second) {
		return 0, io.EOF
	}
	n := copy(p, g.second[offset:])
	g.sent += n
	return n, nil
}

func (g *gatedStreamingBodyGB) Close() error { return nil }

// TestFetchSubtreeDataForBlock_SiblingFailureDoesNotCancelInFlight is the get_blocks.go
// twin of TestCheckBlockSubtrees_SiblingFailureDoesNotCancelInFlight in subtreevalidation.
// fetchSubtreeDataForBlock fans out per-subtree fetches under an errgroup; pre-fix, when
// one subtree's /subtree_data failed, gCtx cancellation truncated every other in-flight
// HTTP body and discarded the on-demand creation the peer had already begun. Post-fix,
// the subtree_data fetch + parse + store runs on a ctx detached from errgroup
// cancellation so successful streams complete and write their files locally.
func TestFetchSubtreeDataForBlock_SiblingFailureDoesNotCancelInFlight(t *testing.T) {
	httpmock.ActivateNonDefault(util.HTTPClient())
	defer httpmock.DeactivateAndReset()

	logger := ulogger.TestLogger{}
	subtreeStore := memory.New()
	srvSettings := test.CreateBaseTestSettings(t)
	server := &Server{
		logger:       logger,
		subtreeStore: subtreeStore,
		settings:     srvSettings,
	}

	baseURL := "http://test-peer:8080"
	ctx := context.Background()

	txs := transactions.CreateTestTransactionChainWithCount(t, 6)

	// Two distinct valid subtrees, each (coinbase, tx) so their root hashes are
	// computed and the parse/hash check inside NewSubtreeDataFromReader succeeds.
	buildSubtree := func(tx0 *bt.Tx) (*subtreepkg.Subtree, *subtreepkg.Data) {
		s, err := subtreepkg.NewIncompleteTreeByLeafCount(2)
		require.NoError(t, err)
		require.NoError(t, s.AddCoinbaseNode())
		require.NoError(t, s.AddNode(*tx0.TxIDChainHash(), 1, 11))
		sd := subtreepkg.NewSubtreeData(s)
		// SubtreeData also stores the coinbase tx slot (here we use txs[0] as
		// a placeholder coinbase substitute since the test only checks bytes).
		require.NoError(t, sd.AddTx(txs[0], 0))
		require.NoError(t, sd.AddTx(tx0, 1))
		return s, sd
	}

	subtreeA, subtreeDataA := buildSubtree(txs[1])
	subtreeB, _ := buildSubtree(txs[2])

	subtreeDataABytes, err := subtreeDataA.Serialize()
	require.NoError(t, err)

	// Pre-stage subtreeToCheck files so fetchAndStoreSubtree skips its /subtree HTTP
	// fetch — the regression is solely about the subtree_data path.
	subtreeASer, err := subtreeA.Serialize()
	require.NoError(t, err)
	subtreeBSer, err := subtreeB.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(ctx, subtreeA.RootHash()[:], fileformat.FileTypeSubtreeToCheck, subtreeASer))
	require.NoError(t, subtreeStore.Set(ctx, subtreeB.RootHash()[:], fileformat.FileTypeSubtreeToCheck, subtreeBSer))

	bFailed := make(chan struct{})

	// B fails immediately with a non-503 (503 would be retried). bFailed signals that
	// the errgroup will cancel gCtx imminently.
	httpmock.RegisterResponder("GET",
		fmt.Sprintf("%s/subtree_data/%s", baseURL, subtreeB.RootHash().String()),
		func(req *http.Request) (*http.Response, error) {
			close(bFailed)
			return httpmock.NewStringResponse(http.StatusInternalServerError, "boom"), nil
		})

	// A streams its body: first half immediate, second half gated on B's failure. The
	// gated read honours req.Context() — pre-fix the request's ctx is gCtx (cancelled
	// by B's failure) so the body is truncated; post-fix the request's ctx is detached
	// from errgroup cancellation so the body completes.
	httpmock.RegisterResponder("GET",
		fmt.Sprintf("%s/subtree_data/%s", baseURL, subtreeA.RootHash().String()),
		func(req *http.Request) (*http.Response, error) {
			body := &gatedStreamingBodyGB{
				ctx:      req.Context(),
				release:  bFailed,
				first:    subtreeDataABytes[:len(subtreeDataABytes)/2],
				second:   subtreeDataABytes[len(subtreeDataABytes)/2:],
				deadline: time.Now().Add(2 * time.Second),
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       body,
				Header:     http.Header{},
			}, nil
		})

	block := &model.Block{
		Height:   1,
		Subtrees: []*chainhash.Hash{subtreeA.RootHash(), subtreeB.RootHash()},
	}

	// Overall call MUST fail because B failed — that is correct.
	_, _, err = server.fetchSubtreeDataForBlock(ctx, block, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", baseURL)
	require.Error(t, err)

	// Regression: with the fix, A's body completed and was written to disk despite the
	// sibling failure. Pre-fix this assertion fails — gCtx propagation truncated A's
	// body, NewSubtreeDataFromReader returned an error, and the file was never stored.
	require.Eventually(t, func() bool {
		exists, existsErr := subtreeStore.Exists(ctx, subtreeA.RootHash()[:], fileformat.FileTypeSubtreeData)
		return existsErr == nil && exists
	}, 2*time.Second, 20*time.Millisecond,
		"subtreeA's FileTypeSubtreeData must be stored even after sibling B's failure cancelled the batch")
}

// TestFetchAndStoreSubtreeAndSubtreeData tests the fetchAndStoreSubtreeAndSubtreeData function comprehensively
func TestFetchAndStoreSubtreeData(t *testing.T) {
	baseURL := "http://test-peer:8080"
	ctx := context.Background()

	txs := transactions.CreateTestTransactionChainWithCount(t, 5)

	subtree, err := subtreepkg.NewIncompleteTreeByLeafCount(4)
	assert.NoError(t, err)

	require.NoError(t, subtree.AddCoinbaseNode())
	require.NoError(t, subtree.AddNode(*txs[1].TxIDChainHash(), 1, 11))
	require.NoError(t, subtree.AddNode(*txs[2].TxIDChainHash(), 2, 12))
	require.NoError(t, subtree.AddNode(*txs[3].TxIDChainHash(), 3, 13))

	subtreeHash := subtree.RootHash()

	// subtreeBytes not needed - we use raw node hashes instead
	// subtreeBytes, err := subtree.Serialize()
	// require.NoError(t, err)

	subtreeData := subtreepkg.NewSubtreeData(subtree)
	require.NoError(t, subtreeData.AddTx(txs[0], 0))
	require.NoError(t, subtreeData.AddTx(txs[1], 1))
	require.NoError(t, subtreeData.AddTx(txs[2], 2))
	require.NoError(t, subtreeData.AddTx(txs[3], 3))

	subtreeDataBytes, err := subtreeData.Serialize()
	require.NoError(t, err)

	t.Run("SuccessfulFetch", func(t *testing.T) {
		// Create a fresh server instance for this test
		logger := ulogger.TestLogger{}
		mockSubtreeStore := memory.New()
		settings := test.CreateBaseTestSettings(t)
		server := &Server{
			logger:       logger,
			subtreeStore: mockSubtreeStore,
			settings:     settings,
		}
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer func() {
			httpmock.DeactivateAndReset()
		}()

		// Create node hashes for the subtree endpoint (raw hashes, not serialized subtree)
		var nodeHashes []byte
		// First is coinbase placeholder
		nodeHashes = append(nodeHashes, subtreepkg.CoinbasePlaceholderHashValue[:]...)
		// Then the transaction hashes
		nodeHashes = append(nodeHashes, txs[1].TxIDChainHash()[:]...)
		nodeHashes = append(nodeHashes, txs[2].TxIDChainHash()[:]...)
		nodeHashes = append(nodeHashes, txs[3].TxIDChainHash()[:]...)

		// Mock HTTP responses
		subtreeURL := fmt.Sprintf("%s/subtree/%s", baseURL, subtreeHash.String())
		subtreeDataURL := fmt.Sprintf("%s/subtree_data/%s", baseURL, subtreeHash.String())

		httpmock.RegisterResponder("GET", subtreeURL,
			httpmock.NewBytesResponder(200, nodeHashes))
		httpmock.RegisterResponder("GET", subtreeDataURL,
			httpmock.NewBytesResponder(200, subtreeDataBytes))

		// Create a dummy block for the test
		testBlock := &model.Block{
			Height: 100,
		}
		_, err := server.fetchAndStoreSubtreeAndSubtreeData(ctx, testBlock, subtreeHash, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", baseURL, nil)
		assert.NoError(t, err)
	})

	t.Run("SubtreeFetchError", func(t *testing.T) {
		// Create a fresh server instance for this test
		logger := ulogger.TestLogger{}
		mockSubtreeStore := memory.New()
		settings := test.CreateBaseTestSettings(t)
		server := &Server{
			logger:       logger,
			subtreeStore: mockSubtreeStore,
			settings:     settings,
		}
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer func() {
			httpmock.DeactivateAndReset()
		}()

		// Mock error for subtree fetch
		subtreeURL := fmt.Sprintf("%s/subtree/%s", baseURL, subtreeHash.String())
		httpmock.RegisterResponder("GET", subtreeURL,
			httpmock.NewErrorResponder(errors.NewNetworkError("subtree fetch failed")))

		// Mock error for subtree fetch
		subtreeURL = fmt.Sprintf("%s/subtree_data/%s", baseURL, subtreeHash.String())
		httpmock.RegisterResponder("GET", subtreeURL,
			httpmock.NewErrorResponder(errors.NewNetworkError("subtree fetch failed")))

		// Create a dummy block for the test
		testBlock := &model.Block{
			Height: 100,
		}
		_, err := server.fetchAndStoreSubtreeAndSubtreeData(ctx, testBlock, subtreeHash, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", baseURL, nil)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "failed to fetch subtree")
	})

	t.Run("SubtreeDataFetchError", func(t *testing.T) {
		// Create a fresh server instance for this test
		logger := ulogger.TestLogger{}
		mockSubtreeStore := memory.New()
		settings := test.CreateBaseTestSettings(t)
		server := &Server{
			logger:       logger,
			subtreeStore: mockSubtreeStore,
			settings:     settings,
		}
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer func() {
			httpmock.DeactivateAndReset()
		}()

		// Create node hashes for the subtree endpoint (raw hashes, not serialized subtree)
		var nodeHashes []byte
		// First is coinbase placeholder
		nodeHashes = append(nodeHashes, subtreepkg.CoinbasePlaceholderHashValue[:]...)
		// Then the transaction hashes
		nodeHashes = append(nodeHashes, txs[1].TxIDChainHash()[:]...)
		nodeHashes = append(nodeHashes, txs[2].TxIDChainHash()[:]...)
		nodeHashes = append(nodeHashes, txs[3].TxIDChainHash()[:]...)

		// Mock successful subtree but error for subtreeData
		subtreeURL := fmt.Sprintf("%s/subtree/%s", baseURL, subtreeHash.String())
		subtreeDataURL := fmt.Sprintf("%s/subtree_data/%s", baseURL, subtreeHash.String())

		httpmock.RegisterResponder("GET", subtreeURL,
			httpmock.NewBytesResponder(200, nodeHashes))
		httpmock.RegisterResponder("GET", subtreeDataURL,
			httpmock.NewErrorResponder(errors.NewNetworkError("subtree data fetch failed")))

		// Create a dummy block for the test
		testBlock := &model.Block{
			Height: 100,
		}
		_, err := server.fetchAndStoreSubtreeAndSubtreeData(ctx, testBlock, subtreeHash, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", baseURL, nil)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "failed to fetch subtree data from")
	})

	t.Run("StoreError", func(t *testing.T) {
		// Create a fresh server instance for this test
		logger := ulogger.TestLogger{}
		settings := test.CreateBaseTestSettings(t)
		blobStore := &blob.MockStore{}
		server := &Server{
			logger:       logger,
			subtreeStore: blobStore,
			settings:     settings,
		}
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer func() {
			httpmock.DeactivateAndReset()
		}()

		// Mock Exists to return false (subtree doesn't exist) for any file type
		blobStore.On("Exists", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
			Return(false, nil)

		// Mock SetFromReader for subtreeData
		blobStore.On("SetFromReader", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
			Return(nil).Maybe()

		// Mock Set to return error for storing subtree
		blobStore.On("Set", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
			Return(errors.NewStorageError("failed to store subtree data")).Maybe()

		// Create node hashes for the subtree endpoint (raw hashes, not serialized subtree)
		var nodeHashes []byte
		// First is coinbase placeholder
		nodeHashes = append(nodeHashes, subtreepkg.CoinbasePlaceholderHashValue[:]...)
		// Then the transaction hashes
		nodeHashes = append(nodeHashes, txs[1].TxIDChainHash()[:]...)
		nodeHashes = append(nodeHashes, txs[2].TxIDChainHash()[:]...)
		nodeHashes = append(nodeHashes, txs[3].TxIDChainHash()[:]...)

		// Mock successful HTTP responses
		subtreeURL := fmt.Sprintf("%s/subtree/%s", baseURL, subtreeHash.String())
		subtreeDataURL := fmt.Sprintf("%s/subtree_data/%s", baseURL, subtreeHash.String())

		httpmock.RegisterResponder("GET", subtreeURL,
			httpmock.NewBytesResponder(200, nodeHashes))
		httpmock.RegisterResponder("GET", subtreeDataURL,
			httpmock.NewBytesResponder(200, subtreeDataBytes))

		// Create a dummy block for the test
		testBlock := &model.Block{
			Height: 100,
		}
		_, err := server.fetchAndStoreSubtreeAndSubtreeData(ctx, testBlock, subtreeHash, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", baseURL, nil)
		assert.Error(t, err)
	})

	t.Run("ContextCancellation", func(t *testing.T) {
		// Create a fresh server instance for this test
		logger := ulogger.TestLogger{}
		mockSubtreeStore := memory.New()
		settings := test.CreateBaseTestSettings(t)
		server := &Server{
			logger:       logger,
			subtreeStore: mockSubtreeStore,
			settings:     settings,
		}
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer func() {
			httpmock.DeactivateAndReset()
		}()

		// Set up HTTP mocks that will be cancelled
		httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree/%s", baseURL, subtreeHash.String()),
			func(req *http.Request) (*http.Response, error) {
				// Check if context is cancelled
				select {
				case <-req.Context().Done():
					return nil, req.Context().Err()
				default:
					return httpmock.NewStringResponse(500, "error"), nil
				}
			},
		)
		httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree_data/%s", baseURL, subtreeHash.String()),
			func(req *http.Request) (*http.Response, error) {
				// Check if context is cancelled
				select {
				case <-req.Context().Done():
					return nil, req.Context().Err()
				default:
					return httpmock.NewStringResponse(500, "error"), nil
				}
			},
		)

		// Create cancelled context
		cancelCtx, cancel := context.WithCancel(ctx)
		cancel() // Cancel immediately

		// Create a dummy block for the test
		testBlock := &model.Block{
			Height: 100,
		}
		_, err := server.fetchAndStoreSubtreeAndSubtreeData(cancelCtx, testBlock, subtreeHash, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", baseURL, nil)
		assert.Error(t, err)
		// Check for either context canceled or the wrapped error containing context cancellation
		assert.True(t,
			strings.Contains(err.Error(), "context canceled") ||
				strings.Contains(err.Error(), "context cancelled") ||
				strings.Contains(err.Error(), "Failed to fetch data for subtree"),
			"Expected error to contain context cancellation or fetch failure, got: %s", err.Error())
	})
}

// TestFetchSubtreeFromPeer tests the fetchSubtreeFromPeer function comprehensively
func TestFetchSubtreeFromPeer(t *testing.T) {
	httpmock.ActivateNonDefault(util.HTTPClient())
	defer httpmock.DeactivateAndReset()

	logger := ulogger.TestLogger{}
	server := &Server{
		logger:   logger,
		settings: test.CreateBaseTestSettings(t),
	}

	baseURL := "http://test-peer:8080"
	ctx := context.Background()

	t.Run("SuccessfulFetch", func(t *testing.T) {
		subtreeHash := createTestHash("test-subtree")
		expectedData := []byte("subtree-content-data")

		subtreeURL := fmt.Sprintf("%s/subtree/%s", baseURL, subtreeHash.String())
		httpmock.RegisterResponder("GET", subtreeURL,
			httpmock.NewBytesResponder(200, expectedData))

		data, err := server.fetchSubtreeFromPeer(ctx, subtreeHash, "test-peer-id", baseURL, false)
		assert.NoError(t, err)
		assert.Equal(t, expectedData, data)
	})

	t.Run("HTTPError", func(t *testing.T) {
		subtreeHash := createTestHash("error-subtree")

		subtreeURL := fmt.Sprintf("%s/subtree/%s", baseURL, subtreeHash.String())
		httpmock.RegisterResponder("GET", subtreeURL,
			httpmock.NewErrorResponder(errors.NewNetworkError("HTTP request failed")))

		data, err := server.fetchSubtreeFromPeer(ctx, subtreeHash, "test-peer-id", baseURL, false)
		assert.Error(t, err)
		assert.Nil(t, data)
		assert.Contains(t, err.Error(), "failed to fetch subtree")
	})

	t.Run("EmptyResponse", func(t *testing.T) {
		subtreeHash := createTestHash("empty-subtree")

		subtreeURL := fmt.Sprintf("%s/subtree/%s", baseURL, subtreeHash.String())
		httpmock.RegisterResponder("GET", subtreeURL,
			httpmock.NewBytesResponder(200, []byte{})) // Empty response

		data, err := server.fetchSubtreeFromPeer(ctx, subtreeHash, "test-peer-id", baseURL, false)
		assert.Error(t, err)
		assert.Nil(t, data)
		assert.Contains(t, err.Error(), "empty subtree received")
	})

	t.Run("ContextCancellation", func(t *testing.T) {
		subtreeHash := createTestHash("cancel-subtree")

		// Set up HTTP mock that will be cancelled
		httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree/%s", baseURL, subtreeHash.String()),
			func(req *http.Request) (*http.Response, error) {
				// Check if context is cancelled
				select {
				case <-req.Context().Done():
					return nil, req.Context().Err()
				default:
					return httpmock.NewStringResponse(500, "error"), nil
				}
			},
		)

		// Create cancelled context
		cancelCtx, cancel := context.WithCancel(ctx)
		cancel() // Cancel immediately

		data, err := server.fetchSubtreeFromPeer(cancelCtx, subtreeHash, "test-peer-id", baseURL, false)
		assert.Error(t, err)
		assert.Nil(t, data)
		// Check for either context canceled or the wrapped error containing context cancellation
		assert.True(t,
			strings.Contains(err.Error(), "context canceled") ||
				strings.Contains(err.Error(), "context cancelled") ||
				strings.Contains(err.Error(), "failed to fetch subtree"),
			"Expected error to contain context cancellation or fetch failure, got: %s", err.Error())
	})
}

// TestFetchSubtreeFromPeer_OversizedBody verifies that fetchSubtreeFromPeer refuses to allocate
// a peer-supplied response body larger than SubtreeValidation.MaxIncomingSubtreeBytes.
// Pre-fix this would have allocated unbounded memory; post-fix it returns ErrExternal.
func TestFetchSubtreeFromPeer_OversizedBody(t *testing.T) {
	httpmock.ActivateNonDefault(util.HTTPClient())
	defer httpmock.DeactivateAndReset()

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.SubtreeValidation.MaxIncomingSubtreeBytes = 128 // tiny cap so the test response is cheap to produce

	server := &Server{
		logger:   ulogger.TestLogger{},
		settings: tSettings,
	}

	subtreeHash := chainhash.HashH([]byte("test-oversized-subtree"))
	baseURL := "http://test-peer:8080"

	subtreeURL := fmt.Sprintf("%s/subtree/%s", baseURL, subtreeHash.String())
	oversized := bytes.Repeat([]byte{0xab}, 4*1024) // 4 KB — far over the 128-byte cap
	httpmock.RegisterResponder("GET", subtreeURL,
		httpmock.NewBytesResponder(http.StatusOK, oversized))

	data, err := server.fetchSubtreeFromPeer(context.Background(), &subtreeHash, "test-peer-id", baseURL, false)

	require.Error(t, err)
	require.Nil(t, data)
	require.True(t, errors.Is(err, errors.ErrExternal), "expected ErrExternal, got %v", err)
}

// TestFetchSubtreeFromPeer_LocalAssemblyPolicyIgnored is a regression test for issue #905.
// PR #772 originally bounded incoming peer responses by the local
// BlockAssembly.MaximumMerkleItemsPerSubtree, which broke catchup on docker/test profiles
// whose assembly cap is smaller than the network's real subtree size. After the fix, the
// bound is governed by SubtreeValidation.MaxIncomingSubtreeBytes only, so a small local
// assembly cap no longer rejects legitimate peer responses.
func TestFetchSubtreeFromPeer_LocalAssemblyPolicyIgnored(t *testing.T) {
	httpmock.ActivateNonDefault(util.HTTPClient())
	defer httpmock.DeactivateAndReset()

	tSettings := test.CreateBaseTestSettings(t)
	// Mimic the docker quickstart profile: small local assembly cap (32k items * 32 bytes
	// = 1 MiB) paired with the generous receive-side cap from the default config.
	tSettings.BlockAssembly.MaximumMerkleItemsPerSubtree = 32768
	tSettings.SubtreeValidation.MaxIncomingSubtreeBytes = 128 * 1024 * 1024 // 128 MiB (default)

	server := &Server{
		logger:   ulogger.TestLogger{},
		settings: tSettings,
	}

	subtreeHash := chainhash.HashH([]byte("test-large-peer-subtree"))
	baseURL := "http://test-peer:8080"

	// Response larger than the local assembly cap (1 MiB) but well under the receive cap.
	largeBody := bytes.Repeat([]byte{0xcd}, 2*1024*1024) // 2 MiB
	subtreeURL := fmt.Sprintf("%s/subtree/%s", baseURL, subtreeHash.String())
	httpmock.RegisterResponder("GET", subtreeURL,
		httpmock.NewBytesResponder(http.StatusOK, largeBody))

	data, err := server.fetchSubtreeFromPeer(context.Background(), &subtreeHash, "test-peer-id", baseURL, false)

	require.NoError(t, err)
	require.Len(t, data, len(largeBody))
}

// TestFetchSubtreeDataFromPeer tests the fetchSubtreeDataFromPeer function comprehensively
func TestFetchSubtreeDataFromPeer(t *testing.T) {
	httpmock.ActivateNonDefault(util.HTTPClient())
	defer httpmock.DeactivateAndReset()

	logger := ulogger.TestLogger{}
	settings := test.CreateBaseTestSettings(t)
	server := &Server{
		logger:   logger,
		settings: settings,
	}

	baseURL := "http://test-peer:8080"
	ctx := context.Background()

	t.Run("SuccessfulFetch", func(t *testing.T) {
		subtreeHash := createTestHash("test-subtree-data")
		expectedData := []byte("subtree-raw-data-content")

		subtreeDataURL := fmt.Sprintf("%s/subtree_data/%s", baseURL, subtreeHash.String())
		httpmock.RegisterResponder("GET", subtreeDataURL,
			httpmock.NewBytesResponder(200, expectedData))

		reader, err := server.fetchSubtreeDataFromPeer(ctx, subtreeHash, "test-peer-id", baseURL, false)
		assert.NoError(t, err)
		assert.NotNil(t, reader)
		defer reader.Close()

		// Read the data from the reader
		data, err := io.ReadAll(reader)
		assert.NoError(t, err)
		assert.Equal(t, expectedData, data)
	})

	t.Run("HTTPError", func(t *testing.T) {
		subtreeHash := createTestHash("error-subtree-data")

		subtreeDataURL := fmt.Sprintf("%s/subtree_data/%s", baseURL, subtreeHash.String())
		httpmock.RegisterResponder("GET", subtreeDataURL,
			httpmock.NewErrorResponder(errors.NewNetworkError("HTTP request failed")))

		data, err := server.fetchSubtreeDataFromPeer(ctx, subtreeHash, "test-peer-id", baseURL, false)
		assert.Error(t, err)
		assert.Nil(t, data)
		assert.Contains(t, err.Error(), "failed to fetch subtree data from")
	})

	t.Run("EmptyResponse", func(t *testing.T) {
		subtreeHash := createTestHash("empty-subtree-data")

		subtreeDataURL := fmt.Sprintf("%s/subtree_data/%s", baseURL, subtreeHash.String())
		httpmock.RegisterResponder("GET", subtreeDataURL,
			httpmock.NewBytesResponder(200, []byte{})) // Empty response

		reader, err := server.fetchSubtreeDataFromPeer(ctx, subtreeHash, "test-peer-id", baseURL, false)
		// Empty response is not an error for the fetcher - it just returns an empty reader
		assert.NoError(t, err)
		assert.NotNil(t, reader)
		defer reader.Close()

		// Read the data from the reader - should be empty
		data, err := io.ReadAll(reader)
		assert.NoError(t, err)
		assert.Empty(t, data)
	})

	t.Run("ContextCancellation", func(t *testing.T) {
		subtreeHash := createTestHash("cancel-subtree-data")

		// Set up HTTP mock that will be cancelled
		httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree_data/%s", baseURL, subtreeHash.String()),
			func(req *http.Request) (*http.Response, error) {
				// Check if context is cancelled
				select {
				case <-req.Context().Done():
					return nil, req.Context().Err()
				default:
					return httpmock.NewStringResponse(500, "error"), nil
				}
			},
		)

		// Create cancelled context
		cancelCtx, cancel := context.WithCancel(ctx)
		cancel() // Cancel immediately

		data, err := server.fetchSubtreeDataFromPeer(cancelCtx, subtreeHash, "test-peer-id", baseURL, false)
		assert.Error(t, err)
		assert.Nil(t, data)
		// Check for either context canceled or the wrapped error containing context cancellation
		assert.True(t,
			strings.Contains(err.Error(), "context canceled") ||
				strings.Contains(err.Error(), "context cancelled") ||
				strings.Contains(err.Error(), "Failed to fetch subtree data"),
			"Expected error to contain context cancellation or fetch failure, got: %s", err.Error())
	})
}

// TestBlockWorker tests the blockWorker function more comprehensively
func TestBlockWorker(t *testing.T) {
	httpmock.ActivateNonDefault(util.HTTPClient())
	defer httpmock.DeactivateAndReset()

	logger := ulogger.TestLogger{}
	mockSubtreeStore := memory.New()
	settings := test.CreateBaseTestSettings(t)
	server := &Server{
		logger:          logger,
		subtreeStore:    mockSubtreeStore,
		settings:        settings,
		blockValidation: notStoredBlockValidation(t),
	}

	baseURL := "http://test-peer:8080"
	ctx := context.Background()

	// 8 yields txs[0..6]: two disjoint sets of three leaves so WorkerProcessesBlocksWithSubtrees can
	// give its two blocks genuinely different subtrees. The per-subtree fixtures are built by
	// distinctFetchSubtree at the point of use.
	txs := transactions.CreateTestTransactionChainWithCount(t, 8)

	t.Run("WorkerProcessesBlocksWithSubtrees", func(t *testing.T) {
		// The two blocks name DIFFERENT subtrees, as two real blocks would. Each is requested under
		// the root its own served node bytes hash to, which the fetch-side root check requires
		// (bitcoin-sv/teranode#4692); collapsing both onto one hash would make the second block a
		// local load rather than a fetch.
		first := distinctFetchSubtree(t, txs, 1)
		second := distinctFetchSubtree(t, txs, 4)
		require.False(t, first.hash.IsEqual(second.hash), "the two blocks must name different subtrees")

		block1 := &model.Block{
			Subtrees: []*chainhash.Hash{first.hash},
		}
		block2 := &model.Block{
			Subtrees: []*chainhash.Hash{second.hash},
		}

		for _, s := range []fetchSubtreeFixture{first, second} {
			httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree/%s", baseURL, s.hash.String()),
				httpmock.NewBytesResponder(200, s.nodeBytes))
			httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree_data/%s", baseURL, s.hash.String()),
				httpmock.NewBytesResponder(200, s.dataBytes))
		}

		// Create channels
		workQueue := make(chan workItem, 2)
		resultQueue := make(chan resultItem, 2)

		// Send work items (using correct lowercase field names)
		workQueue <- workItem{block: block1, index: 0}
		workQueue <- workItem{block: block2, index: 1}
		close(workQueue)

		// Create a dummy blockUpTo for the worker
		blockUpTo := &model.Block{}

		// Start worker (using correct function signature)
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = server.blockWorker(ctx, 1, workQueue, resultQueue, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", baseURL, blockUpTo)
		}()

		// Wait for worker to finish
		wg.Wait()
		close(resultQueue)

		// Collect results
		var results []resultItem
		for result := range resultQueue {
			results = append(results, result)
		}

		assert.Len(t, results, 2, "Should process both blocks")

		// Check that all results are successful (using correct lowercase field name)
		for _, result := range results {
			assert.NoError(t, result.err, "All blocks should be processed successfully")
		}
	})

	t.Run("WorkerHandlesSubtreeError", func(t *testing.T) {
		subtreeHash := createTestHash("error-subtree")
		block := &model.Block{
			Subtrees: []*chainhash.Hash{subtreeHash},
		}

		// Mock error response
		subtreeURL := fmt.Sprintf("%s/subtree/%s", baseURL, subtreeHash.String())
		httpmock.RegisterResponder("GET", subtreeURL,
			httpmock.NewErrorResponder(errors.NewNetworkError("subtree fetch error")))

		// Create channels
		workQueue := make(chan workItem, 1)
		resultQueue := make(chan resultItem, 1)

		workQueue <- workItem{block: block, index: 0}
		close(workQueue)

		// Create a dummy blockUpTo for the worker
		blockUpTo := &model.Block{}

		// Start worker
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = server.blockWorker(ctx, 1, workQueue, resultQueue, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", baseURL, blockUpTo)
		}()

		// Wait for worker to finish
		wg.Wait()
		close(resultQueue)

		// Check result
		result := <-resultQueue
		assert.Error(t, result.err, "Should propagate subtree fetch error")
		assert.Contains(t, result.err.Error(), "Failed to fetch subtree data for block")
	})

	t.Run("WorkerHandlesEmptyQueue", func(t *testing.T) {
		// Create empty work queue
		workQueue := make(chan workItem)
		resultQueue := make(chan resultItem, 1)
		close(workQueue) // Close immediately

		// Create a dummy blockUpTo for the worker
		blockUpTo := &model.Block{}

		// Start worker
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = server.blockWorker(ctx, 1, workQueue, resultQueue, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", baseURL, blockUpTo)
		}()

		// Wait for worker to finish
		wg.Wait()
		close(resultQueue)

		// Should have no results
		results := make([]resultItem, 0)
		for result := range resultQueue {
			results = append(results, result)
		}
		assert.Len(t, results, 0, "Should have no results for empty queue")
	})
}

// TestFetchBlocksConcurrently_ErrorHandling tests improved error handling and cancellation
func TestFetchBlocksConcurrently_ErrorHandling(t *testing.T) {
	t.Run("Context Cancellation Propagates", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		// Create test blocks
		blocks := testhelpers.CreateTestBlockChain(t, 5)
		headers := make([]*model.BlockHeader, 4)
		for i := 0; i < 4; i++ {
			headers[i] = blocks[i+1].Header
		}

		// Set up HTTP mock with delay to allow cancellation
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder(
			"GET",
			`=~^http://test-peer/blocks/.*\?n=\d+$`,
			func(req *http.Request) (*http.Response, error) {
				time.Sleep(100 * time.Millisecond) // Delay to allow cancellation
				return httpmock.NewStringResponse(500, "Server Error"), nil
			},
		)

		// Create channels and counters
		var size atomic.Int64
		size.Store(int64(len(headers)))
		validateBlocksChan := make(chan blockForValidation, 10)

		// Create context that will be cancelled
		ctx, cancel := context.WithCancel(context.Background())

		catchupCtx := &CatchupContext{
			blockUpTo:    blocks[4],
			baseURL:      "http://test-peer",
			blockHeaders: headers,
			commonAncestorMeta: &model.BlockHeaderMeta{
				Height: 0,
			},
		}

		// Start the function in a goroutine
		errChan := make(chan error, 1)
		go func() {
			err := suite.Server.fetchBlocksConcurrently(ctx, catchupCtx, validateBlocksChan, &size)
			errChan <- err
		}()

		// Cancel the context after a short delay
		time.Sleep(50 * time.Millisecond)
		cancel()

		// Wait for the function to return with cancellation error
		select {
		case err := <-errChan:
			assert.Error(t, err)
			assert.Contains(t, err.Error(), "context canceled")
		case <-time.After(2 * time.Second):
			t.Fatal("Function did not return within timeout after cancellation")
		}
	})

	t.Run("Hash Integrity Verification", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		// Create test blocks
		blocks := testhelpers.CreateTestBlockChain(t, 3)
		headers := []*model.BlockHeader{blocks[1].Header, blocks[2].Header}

		// Set up HTTP mock that returns wrong block for second request
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder(
			"GET",
			fmt.Sprintf("http://test-peer/blocks/%s?n=2", blocks[2].Header.Hash().String()),
			func(req *http.Request) (*http.Response, error) {
				// Return block2 twice (wrong) instead of block2 and block1
				// This will cause a hash mismatch when checking against headers
				block2Bytes, _ := blocks[2].Bytes()
				block2Bytes2, _ := blocks[2].Bytes()

				var buffer bytes.Buffer
				buffer.Write(block2Bytes)
				buffer.Write(block2Bytes2)

				return httpmock.NewBytesResponse(200, buffer.Bytes()), nil
			})

		// Create channels and counters
		var size atomic.Int64
		size.Store(2)
		validateBlocksChan := make(chan blockForValidation, 2)

		catchupCtx := &CatchupContext{
			blockUpTo:    blocks[2],
			baseURL:      "http://test-peer",
			blockHeaders: headers,
			commonAncestorMeta: &model.BlockHeaderMeta{
				Height: 0,
			},
		}

		// Call fetchBlocksConcurrently
		err := suite.Server.fetchBlocksConcurrently(context.Background(), catchupCtx, validateBlocksChan, &size)

		// Should fail with hash mismatch error
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "block hash mismatch")
	})

	t.Run("EOF Handling with errors.Is", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		// Create test blocks
		blocks := testhelpers.CreateTestBlockChain(t, 2)

		// Set up HTTP mock that returns partial block data
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder(
			"GET",
			fmt.Sprintf("http://test-peer/blocks/%s?n=2", blocks[1].Header.Hash().String()),
			func(req *http.Request) (*http.Response, error) {
				// Return only first block's data (incomplete batch)
				block1Bytes, _ := blocks[1].Bytes()
				return httpmock.NewBytesResponse(200, block1Bytes), nil
			},
		)

		// Call fetchBlocksBatch directly to test EOF handling
		fetchedBlocks, err := suite.Server.fetchBlocksBatch(context.Background(), blocks[1].Header.Hash(), 2, "test-peer-id", "http://test-peer")

		// Should succeed and return only the first block (EOF handled gracefully)
		assert.NoError(t, err)
		assert.Len(t, fetchedBlocks, 1)
		assert.Equal(t, blocks[1].Header.Hash().String(), fetchedBlocks[0].Header.Hash().String())
	})
}

// TestOrderedDelivery_StrictOrdering tests that blocks are delivered in correct order despite worker completion order
func TestOrderedDelivery_StrictOrdering(t *testing.T) {
	suite := NewCatchupTestSuite(t)
	// The blocks are not stored, so catchup fetches them all.
	suite.MockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil).Maybe()
	defer suite.Cleanup()

	// Create test blocks
	blocks := testhelpers.CreateTestBlockChain(t, 6)
	headers := make([]*model.BlockHeader, 5)
	for i := 0; i < 5; i++ {
		headers[i] = blocks[i+1].Header
	}

	// Set up HTTP mock
	httpmock.ActivateNonDefault(util.HTTPClient())
	defer httpmock.DeactivateAndReset()

	httpmock.RegisterResponder(
		"GET",
		`=~^http://test-peer/blocks/.*\?n=\d+$`,
		func(req *http.Request) (*http.Response, error) {
			// Return all blocks in reverse order (newest first)
			var buffer bytes.Buffer
			for i := 5; i >= 1; i-- {
				blockBytes, _ := blocks[i].Bytes()
				buffer.Write(blockBytes)
			}
			return httpmock.NewBytesResponse(200, buffer.Bytes()), nil
		},
	)

	// Mock subtree endpoints (empty responses for simplicity)
	httpmock.RegisterResponder("GET", `=~^http://test-peer/subtree/.*$`, httpmock.NewStringResponder(200, ""))
	httpmock.RegisterResponder("GET", `=~^http://test-peer/subtree_data/.*$`, httpmock.NewStringResponder(200, ""))

	// Create channels and counters
	var size atomic.Int64
	size.Store(int64(len(headers)))
	validateBlocksChan := make(chan blockForValidation, 10)

	catchupCtx := &CatchupContext{
		blockUpTo:    blocks[5],
		baseURL:      "http://test-peer",
		blockHeaders: headers,
		commonAncestorMeta: &model.BlockHeaderMeta{
			Height: 0,
		},
	}

	// Call fetchBlocksConcurrently
	err := suite.Server.fetchBlocksConcurrently(context.Background(), catchupCtx, validateBlocksChan, &size)
	assert.NoError(t, err)

	// Collect delivered blocks
	var deliveredBlocks []*model.Block
	for i := 0; i < len(headers); i++ {
		select {
		case item := <-validateBlocksChan:
			block := item.block
			deliveredBlocks = append(deliveredBlocks, block)
		case <-time.After(5 * time.Second):
			t.Fatal("Timeout waiting for block delivery")
		}
	}

	// Verify strict ordering: blocks should be delivered in chain order
	assert.Len(t, deliveredBlocks, 5)
	for i, block := range deliveredBlocks {
		expectedHash := blocks[i+1].Header.Hash().String()
		actualHash := block.Header.Hash().String()
		assert.Equal(t, expectedHash, actualHash, "Block %d should be delivered in correct order", i)
	}
}

// TestFetchSingleBlock_ImprovedErrorHandling tests improved error handling in fetchSingleBlock
func TestFetchSingleBlock_ImprovedErrorHandling(t *testing.T) {
	logger := ulogger.TestLogger{}
	server := &Server{
		logger:   logger,
		settings: test.CreateBaseTestSettings(t),
	}

	t.Run("Block Creation Failure with Better Context", func(t *testing.T) {
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		hash := createTestHash("test")

		// Mock HTTP response with invalid block data
		httpmock.RegisterResponder(
			"GET",
			fmt.Sprintf("http://test-peer/block/%s", hash.String()),
			httpmock.NewBytesResponder(200, []byte("invalid_block_data")),
		)

		block, err := server.fetchSingleBlock(context.Background(), hash, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", "http://test-peer")

		// Should fail with better error context
		assert.Error(t, err)
		assert.Nil(t, block)
		assert.Contains(t, err.Error(), "failed to create block from bytes")
		// Should not contain raw bytes in error message
		assert.NotContains(t, err.Error(), "invalid_block_data")
	})
}

// Helper function to create test hashes
func createTestHash(input string) *chainhash.Hash {
	hash := chainhash.DoubleHashH([]byte(input))
	return &hash
}

// fetchSubtreeFixture is a subtree plus the two peer responses that satisfy a full
// fetchAndStoreSubtreeAndSubtreeData: the raw node hashes /subtree serves, and the serialized
// subtree data /subtree_data serves. hash is the root those node bytes actually hash to, which
// since bitcoin-sv/teranode#4692 is the only hash the subtree may be requested under.
type fetchSubtreeFixture struct {
	hash      *chainhash.Hash
	nodeBytes []byte
	dataBytes []byte
}

// distinctFetchSubtree builds a coinbase-led four-leaf subtree from the three transactions of the
// chain starting at leafOffset. It mirrors the shape fetchAndStoreSubtree reconstructs from the
// wire — NewIncompleteTreeByLeafCount(len(nodes)), AddCoinbaseNode for the placeholder, AddNode for
// the rest — so the root it computes matches the root here. Different offsets give different roots,
// which is what lets a caller build several subtrees a block can plausibly name.
func distinctFetchSubtree(t *testing.T, txs []*bt.Tx, leafOffset int) fetchSubtreeFixture {
	t.Helper()

	leaves := txs[leafOffset : leafOffset+3]

	subtree, err := subtreepkg.NewIncompleteTreeByLeafCount(4)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())

	nodeBytes := make([]byte, 0, 4*chainhash.HashSize)
	nodeBytes = append(nodeBytes, subtreepkg.CoinbasePlaceholderHashValue[:]...)

	for i, tx := range leaves {
		require.NoError(t, subtree.AddNode(*tx.TxIDChainHash(), uint64(i+1), uint64(i+11))) //nolint:gosec
		nodeBytes = append(nodeBytes, tx.TxIDChainHash()[:]...)
	}

	// Built only once the subtree is complete: NewSubtreeData sizes its Txs from the subtree's
	// length, so an earlier construction would have no slot for the leaves added above.
	data := subtreepkg.NewSubtreeData(subtree)
	require.NoError(t, data.AddTx(txs[0], 0))

	for i, tx := range leaves {
		require.NoError(t, data.AddTx(tx, i+1))
	}

	dataBytes, err := data.Serialize()
	require.NoError(t, err)

	return fetchSubtreeFixture{hash: subtree.RootHash(), nodeBytes: nodeBytes, dataBytes: dataBytes}
}

// TestFetchAndStoreSubtree tests the fetchAndStoreSubtree function comprehensively
func TestFetchAndStoreSubtree(t *testing.T) {
	t.Run("SubtreeAlreadyExists", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		// Create a test subtree
		subtree, err := subtreepkg.NewIncompleteTreeByLeafCount(4)
		require.NoError(t, err)

		// Add some nodes
		hash1 := chainhash.DoubleHashH([]byte("tx1"))
		hash2 := chainhash.DoubleHashH([]byte("tx2"))
		hash3 := chainhash.DoubleHashH([]byte("tx3"))
		hash4 := chainhash.DoubleHashH([]byte("tx4"))

		require.NoError(t, subtree.AddNode(hash1, 100, 250))
		require.NoError(t, subtree.AddNode(hash2, 200, 350))
		require.NoError(t, subtree.AddNode(hash3, 150, 300))
		require.NoError(t, subtree.AddNode(hash4, 180, 400))

		subtreeBytes, err := subtree.Serialize()
		require.NoError(t, err)

		subtreeHash := chainhash.DoubleHashH(subtreeBytes)

		// Pre-store the subtree
		err = suite.Server.subtreeStore.Set(suite.Ctx, subtreeHash[:], fileformat.FileTypeSubtreeToCheck, subtreeBytes)
		require.NoError(t, err)

		// Create test block
		testBlock := &model.Block{
			Height: 100,
		}

		// Fetch the subtree (should load from store, not network)
		result, err := suite.Server.fetchAndStoreSubtree(suite.Ctx, testBlock, &subtreeHash, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", "http://test-peer", false, nil)

		assert.NoError(t, err)
		assert.NotNil(t, result)
	})

	// Regression guard for the dual file-type lookup: if the subtree has
	// already been promoted to FileTypeSubtree (e.g. by an earlier validation
	// pass) and the to-check file no longer exists, fetchAndStoreSubtree must
	// still load it from the store rather than fall back to a peer fetch.
	t.Run("SubtreeAlreadyExists_AsFileTypeSubtree", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		subtree, err := subtreepkg.NewIncompleteTreeByLeafCount(4)
		require.NoError(t, err)

		hash1 := chainhash.DoubleHashH([]byte("tx1"))
		hash2 := chainhash.DoubleHashH([]byte("tx2"))
		hash3 := chainhash.DoubleHashH([]byte("tx3"))
		hash4 := chainhash.DoubleHashH([]byte("tx4"))

		require.NoError(t, subtree.AddNode(hash1, 100, 250))
		require.NoError(t, subtree.AddNode(hash2, 200, 350))
		require.NoError(t, subtree.AddNode(hash3, 150, 300))
		require.NoError(t, subtree.AddNode(hash4, 180, 400))

		subtreeBytes, err := subtree.Serialize()
		require.NoError(t, err)

		subtreeHash := chainhash.DoubleHashH(subtreeBytes)

		// Pre-store under the "already validated" marker only.
		err = suite.Server.subtreeStore.Set(suite.Ctx, subtreeHash[:], fileformat.FileTypeSubtree, subtreeBytes)
		require.NoError(t, err)

		testBlock := &model.Block{Height: 100}

		// Should succeed with no HTTP mock registered: load from store, not network.
		result, err := suite.Server.fetchAndStoreSubtree(suite.Ctx, testBlock, &subtreeHash, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", "http://test-peer", false, nil)

		assert.NoError(t, err)
		assert.NotNil(t, result)
	})

	t.Run("SubtreeDoesNotExist_FetchFromPeer", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		// Set up HTTP mock
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Create subtree node bytes (4 hashes). The hash the subtree is REQUESTED under must be the
		// root those nodes actually hash to, or the fetch-side root check rejects the bytes
		// (bitcoin-sv/teranode#4692) — so derive it rather than inventing one. The tree is built the
		// same way fetchAndStoreSubtree builds it (NewIncompleteTreeByLeafCount(len), AddNode with
		// zero fee/size), so the roots agree.
		nodeBytes := make([]byte, 0)
		hash1 := chainhash.DoubleHashH([]byte("tx1"))
		hash2 := chainhash.DoubleHashH([]byte("tx2"))
		hash3 := chainhash.DoubleHashH([]byte("tx3"))
		hash4 := chainhash.DoubleHashH([]byte("tx4"))

		nodeBytes = append(nodeBytes, hash1[:]...)
		nodeBytes = append(nodeBytes, hash2[:]...)
		nodeBytes = append(nodeBytes, hash3[:]...)
		nodeBytes = append(nodeBytes, hash4[:]...)

		servedSubtree, err := subtreepkg.NewIncompleteTreeByLeafCount(4)
		require.NoError(t, err)
		require.NoError(t, servedSubtree.AddNode(hash1, 0, 0))
		require.NoError(t, servedSubtree.AddNode(hash2, 0, 0))
		require.NoError(t, servedSubtree.AddNode(hash3, 0, 0))
		require.NoError(t, servedSubtree.AddNode(hash4, 0, 0))
		subtreeHash := servedSubtree.RootHash()

		httpmock.RegisterResponder(
			"GET",
			fmt.Sprintf("http://test-peer/subtree/%s", subtreeHash.String()),
			httpmock.NewBytesResponder(200, nodeBytes),
		)

		testBlock := &model.Block{
			Height: 100,
		}

		result, err := suite.Server.fetchAndStoreSubtree(suite.Ctx, testBlock, subtreeHash, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", "http://test-peer", false, nil)

		assert.NoError(t, err)
		assert.NotNil(t, result)

		// Verify subtree was stored
		exists, err := suite.Server.subtreeStore.Exists(suite.Ctx, subtreeHash[:], fileformat.FileTypeSubtreeToCheck)
		assert.NoError(t, err)
		assert.True(t, exists)
	})

	t.Run("SubtreeWithCoinbaseNode", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Create subtree node bytes with coinbase placeholder as first node, and request the subtree
		// under the root those nodes actually hash to — the fetch-side root check requires it
		// (bitcoin-sv/teranode#4692).
		nodeBytes := make([]byte, 0)
		nodeBytes = append(nodeBytes, subtreepkg.CoinbasePlaceholderHashValue[:]...)

		hash2 := chainhash.DoubleHashH([]byte("tx2"))
		hash3 := chainhash.DoubleHashH([]byte("tx3"))
		hash4 := chainhash.DoubleHashH([]byte("tx4"))

		nodeBytes = append(nodeBytes, hash2[:]...)
		nodeBytes = append(nodeBytes, hash3[:]...)
		nodeBytes = append(nodeBytes, hash4[:]...)

		servedSubtree, err := subtreepkg.NewIncompleteTreeByLeafCount(4)
		require.NoError(t, err)
		require.NoError(t, servedSubtree.AddCoinbaseNode())
		require.NoError(t, servedSubtree.AddNode(hash2, 0, 0))
		require.NoError(t, servedSubtree.AddNode(hash3, 0, 0))
		require.NoError(t, servedSubtree.AddNode(hash4, 0, 0))
		subtreeHash := servedSubtree.RootHash()

		httpmock.RegisterResponder(
			"GET",
			fmt.Sprintf("http://test-peer/subtree/%s", subtreeHash.String()),
			httpmock.NewBytesResponder(200, nodeBytes),
		)

		testBlock := &model.Block{
			Height: 100,
		}

		result, err := suite.Server.fetchAndStoreSubtree(suite.Ctx, testBlock, subtreeHash, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", "http://test-peer", false, nil)

		assert.NoError(t, err)
		assert.NotNil(t, result)
	})

	t.Run("FetchFromPeerFails", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		subtreeHash := createTestHash("subtree-fail")

		httpmock.RegisterResponder(
			"GET",
			fmt.Sprintf("http://test-peer/subtree/%s", subtreeHash.String()),
			httpmock.NewErrorResponder(errors.NewNetworkError("network error")),
		)

		testBlock := &model.Block{
			Height: 100,
		}

		result, err := suite.Server.fetchAndStoreSubtree(suite.Ctx, testBlock, subtreeHash, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", "http://test-peer", false, nil)

		assert.Error(t, err)
		assert.Nil(t, result)
		assert.Contains(t, err.Error(), "Failed to fetch subtree")
	})

	t.Run("EmptySubtreeError", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		subtreeHash := createTestHash("empty-subtree")

		// Return empty bytes
		httpmock.RegisterResponder(
			"GET",
			fmt.Sprintf("http://test-peer/subtree/%s", subtreeHash.String()),
			httpmock.NewBytesResponder(200, []byte{}),
		)

		testBlock := &model.Block{
			Height: 100,
		}

		result, err := suite.Server.fetchAndStoreSubtree(suite.Ctx, testBlock, subtreeHash, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", "http://test-peer", false, nil)

		assert.Error(t, err)
		assert.Nil(t, result)
		// The error is actually "empty subtree received" not "has zero nodes"
		assert.Contains(t, err.Error(), "empty subtree received")
	})

	t.Run("SubtreeExistsButFailsToLoad", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		subtreeHash := createTestHash("corrupt-subtree")

		// Store corrupt data
		err := suite.Server.subtreeStore.Set(suite.Ctx, subtreeHash[:], fileformat.FileTypeSubtreeToCheck, []byte("corrupt"))
		require.NoError(t, err)

		testBlock := &model.Block{
			Height: 100,
		}

		result, err := suite.Server.fetchAndStoreSubtree(suite.Ctx, testBlock, subtreeHash, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", "http://test-peer", false, nil)

		assert.Error(t, err)
		assert.Nil(t, result)
		assert.Contains(t, err.Error(), "Failed to deserialize existing subtree")
	})

	// RejectsMismatchedRoot pins the fetch-side root check (bitcoin-sv/teranode#4692): a peer's node
	// bytes must hash to the subtree they were REQUESTED under. Without it the blob is stored under a
	// filename it does not match, findLocalSubtreeFile short-circuits to it on retry, and the
	// resulting block-level merkle mismatch is charged to the catch-up primary rather than to the
	// peer that served the bytes.
	//
	// Mutation proof: delete the root check and the mismatched bytes are stored, the call succeeds,
	// the freshness tracker records the pair, and no strike lands — reddening all four assertions.
	t.Run("RejectsMismatchedRoot", func(t *testing.T) {
		const servingPeer = "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ"

		hash1 := chainhash.DoubleHashH([]byte("mismatch-tx1"))
		hash2 := chainhash.DoubleHashH([]byte("mismatch-tx2"))

		nodeBytes := make([]byte, 0, 2*chainhash.HashSize)
		nodeBytes = append(nodeBytes, hash1[:]...)
		nodeBytes = append(nodeBytes, hash2[:]...)

		honestSubtree, err := subtreepkg.NewIncompleteTreeByLeafCount(2)
		require.NoError(t, err)
		require.NoError(t, honestSubtree.AddNode(hash1, 0, 0))
		require.NoError(t, honestSubtree.AddNode(hash2, 0, 0))
		honestHash := honestSubtree.RootHash()

		t.Run("mismatched bytes are rejected and the serving peer is struck", func(t *testing.T) {
			suite := NewCatchupTestSuite(t)
			defer suite.Cleanup()

			rec := &subtreeAttributionP2PClient{}
			suite.Server.blockValidation.p2pClient = rec

			httpmock.ActivateNonDefault(util.HTTPClient())
			defer httpmock.DeactivateAndReset()

			// Request the honest bytes under a hash they do NOT hash to — the doctored case.
			requestedHash := createTestHash("not-the-root-of-these-nodes")
			require.False(t, requestedHash.IsEqual(honestHash))

			httpmock.RegisterResponder(
				"GET",
				fmt.Sprintf("http://test-peer/subtree/%s", requestedHash.String()),
				httpmock.NewBytesResponder(200, nodeBytes),
			)

			freshness := newSubtreeFreshness()

			result, fetchErr := suite.Server.fetchAndStoreSubtree(suite.Ctx, &model.Block{Height: 100},
				requestedHash, servingPeer, "http://test-peer", false, freshness)

			require.Error(t, fetchErr)
			require.Nil(t, result)
			require.Contains(t, fetchErr.Error(), requestedHash.String(), "the error must name the hash that was requested")
			require.Contains(t, fetchErr.Error(), honestHash.String(), "the error must name the root the bytes actually hash to")

			stored, existsErr := suite.Server.subtreeStore.Exists(suite.Ctx, requestedHash[:], fileformat.FileTypeSubtreeToCheck)
			require.NoError(t, existsErr)
			require.False(t, stored, "the blob must never land under a filename it does not match")

			require.Empty(t, freshness.snapshot(), "a rejected fetch must record no freshness")

			// NO strike on this attempt: bypassCache is false, so a caching layer replaying a poisoned
			// generation is still a live explanation for the mismatch and charging the peer would
			// charge every peer behind that cache (bitcoin-sv/teranode#4692). The error is marked
			// cache-bypass retryable instead, which buys the one cache-busted retry that rules the
			// cache out — the sibling case below.
			require.Empty(t, rec.struck(),
				"the mismatch must not be charged to the peer until the cache explanation has been eliminated")
			require.True(t, isCacheBypassRetryable(fetchErr),
				"the rejection must be retryable, or the cache-busted attempt that CAN strike is never made")
		})

		// The other half of the gate: the same mismatch on the cache-busted attempt, where the cache
		// can no longer explain it, DOES strike (bitcoin-sv/teranode#4692).
		t.Run("mismatched bytes on the cache-busted attempt strike the serving peer", func(t *testing.T) {
			suite := NewCatchupTestSuite(t)
			defer suite.Cleanup()

			rec := &subtreeAttributionP2PClient{}
			suite.Server.blockValidation.p2pClient = rec

			httpmock.ActivateNonDefault(util.HTTPClient())
			defer httpmock.DeactivateAndReset()

			requestedHash := createTestHash("not-the-root-of-these-nodes")
			require.False(t, requestedHash.IsEqual(honestHash))

			httpmock.RegisterResponder(
				"GET",
				fmt.Sprintf("http://test-peer/subtree/%s", requestedHash.String()),
				httpmock.NewBytesResponder(200, nodeBytes),
			)

			_, fetchErr := suite.Server.fetchAndStoreSubtree(suite.Ctx, &model.Block{Height: 100},
				requestedHash, servingPeer, "http://test-peer", true, newSubtreeFreshness())
			require.Error(t, fetchErr)

			strikes := rec.struck()
			require.Len(t, strikes, 1, "the serving peer must be struck exactly once once the cache is ruled out")
			require.Equal(t, servingPeer, strikes[0].peerID)
			require.Equal(t, p2pconstants.ReasonCorruptBlockBody.String(), strikes[0].reason)
		})

		// Positive control: the check must not reject an honest fetch. Same bytes, requested under
		// the hash they really do hash to.
		t.Run("matching bytes are stored, marked fresh, and earn no strike", func(t *testing.T) {
			suite := NewCatchupTestSuite(t)
			defer suite.Cleanup()

			rec := &subtreeAttributionP2PClient{}
			suite.Server.blockValidation.p2pClient = rec

			httpmock.ActivateNonDefault(util.HTTPClient())
			defer httpmock.DeactivateAndReset()

			httpmock.RegisterResponder(
				"GET",
				fmt.Sprintf("http://test-peer/subtree/%s", honestHash.String()),
				httpmock.NewBytesResponder(200, nodeBytes),
			)

			freshness := newSubtreeFreshness()

			result, fetchErr := suite.Server.fetchAndStoreSubtree(suite.Ctx, &model.Block{Height: 100},
				honestHash, servingPeer, "http://test-peer", false, freshness)

			require.NoError(t, fetchErr)
			require.NotNil(t, result)

			stored, existsErr := suite.Server.subtreeStore.Exists(suite.Ctx, honestHash[:], fileformat.FileTypeSubtreeToCheck)
			require.NoError(t, existsErr)
			require.True(t, stored, "an honest fetch must still be stored")

			require.Contains(t, freshness.snapshot()[*honestHash], fileformat.FileTypeSubtreeToCheck,
				"an honest fetch must still be marked fresh")
			require.Empty(t, rec.struck(), "an honest fetch must earn no strike")
		})

		// Strike hygiene (bitcoin-sv/teranode#4692): a response that is not a whole number of node
		// hashes is MALFORMED, not doctored. The integer division that derives numberOfNodes would
		// silently drop the trailing partial hash, and the surviving prefix would then hash to some
		// other root — earning the serving peer a corrupt-body strike for what may be a truncated
		// transfer. The explicit length guard must reject it first, with no strike.
		//
		// Mutation proof: delete the length guard and this sub-test reddens on the strike count.
		t.Run("malformed node length is rejected without striking the peer", func(t *testing.T) {
			suite := NewCatchupTestSuite(t)
			defer suite.Cleanup()

			rec := &subtreeAttributionP2PClient{}
			suite.Server.blockValidation.p2pClient = rec

			httpmock.ActivateNonDefault(util.HTTPClient())
			defer httpmock.DeactivateAndReset()

			// The honest bytes with the last hash truncated by one byte.
			truncated := nodeBytes[:len(nodeBytes)-1]
			require.NotZero(t, len(truncated)%chainhash.HashSize, "the fixture must be a partial-hash length")

			httpmock.RegisterResponder(
				"GET",
				fmt.Sprintf("http://test-peer/subtree/%s", honestHash.String()),
				httpmock.NewBytesResponder(200, truncated),
			)

			freshness := newSubtreeFreshness()

			result, fetchErr := suite.Server.fetchAndStoreSubtree(suite.Ctx, &model.Block{Height: 100},
				honestHash, servingPeer, "http://test-peer", false, freshness)

			require.Error(t, fetchErr)
			require.Nil(t, result)
			require.Contains(t, fetchErr.Error(), "not a whole number", "the error must identify the malformed length")

			stored, existsErr := suite.Server.subtreeStore.Exists(suite.Ctx, honestHash[:], fileformat.FileTypeSubtreeToCheck)
			require.NoError(t, existsErr)
			require.False(t, stored)
			require.Empty(t, freshness.snapshot())

			require.Empty(t, rec.struck(),
				"a malformed length may be a truncated transfer, so it must NOT earn a corrupt-body strike")
		})
	})
}

// TestFetchAndStoreSubtreeDataEdgeCases tests edge cases in fetchAndStoreSubtreeData
func TestFetchAndStoreSubtreeDataEdgeCases(t *testing.T) {
	t.Run("SubtreeDataAlreadyExists", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		// Create a test subtree
		subtree, err := subtreepkg.NewIncompleteTreeByLeafCount(2)
		require.NoError(t, err)

		hash1 := chainhash.DoubleHashH([]byte("tx1"))
		hash2 := chainhash.DoubleHashH([]byte("tx2"))

		require.NoError(t, subtree.AddNode(hash1, 100, 250))
		require.NoError(t, subtree.AddNode(hash2, 200, 350))

		subtreeBytes, err := subtree.Serialize()
		require.NoError(t, err)
		subtreeHash := chainhash.DoubleHashH(subtreeBytes)

		// Pre-store subtree data
		subtreeData := []byte("existing_subtree_data")
		err = suite.Server.subtreeStore.Set(suite.Ctx, subtreeHash[:], fileformat.FileTypeSubtreeData, subtreeData)
		require.NoError(t, err)

		testBlock := &model.Block{
			Height: 100,
		}

		// This should skip fetching since data already exists
		err = suite.Server.fetchAndStoreSubtreeData(suite.Ctx, testBlock, &subtreeHash, subtree, "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ", "http://test-peer", false, nil)
		assert.NoError(t, err)
	})
}

func TestBlockWorker_Pessimistic_CallsFetchSubtreeData(t *testing.T) {
	afStateCfg := adaptivefetch.DefaultConfig()
	afStateCfg.BootstrapMode = adaptivefetch.ModePessimistic
	afState, err := adaptivefetch.New(afStateCfg, "test-pess", prometheus.NewRegistry())
	require.NoError(t, err)

	var fetchCalls atomic.Int32
	server := &Server{
		logger:          ulogger.TestLogger{},
		stats:           gocore.NewStat("test-pess"),
		adaptiveFetch:   afState,
		blockValidation: notStoredBlockValidation(t),
	}
	server.fetchSubtreeDataForBlockFn = func(ctx context.Context, b *model.Block, peerID, baseURL string) (map[string]struct{}, map[chainhash.Hash]map[fileformat.FileType]struct{}, error) {
		fetchCalls.Add(1)
		return nil, map[chainhash.Hash]map[fileformat.FileType]struct{}{}, nil
	}

	workQueue := make(chan workItem, 1)
	resultQueue := make(chan resultItem, 1)

	// Use a real test block — blockWorker calls blockUpTo.Hash() for tracing,
	// which dereferences b.Header. A bare &model.Block{} would panic.
	blocks := testhelpers.CreateTestBlockChain(t, 2)
	realBlock := blocks[1]
	realBlock.TransactionCount = 100
	workQueue <- workItem{block: realBlock, index: 0}
	close(workQueue)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	require.NoError(t, server.blockWorker(ctx, 0, workQueue, resultQueue, "peer", "http://peer/", realBlock))
	require.Equal(t, int32(1), fetchCalls.Load(), "pessimistic mode must call fetchSubtreeDataForBlock")
}

func TestBlockWorker_Optimistic_SkipsFetchSubtreeData(t *testing.T) {
	afStateOptCfg := adaptivefetch.DefaultConfig()
	afStateOptCfg.BootstrapMode = adaptivefetch.ModeOptimistic
	afState, err := adaptivefetch.New(afStateOptCfg, "test-opt", prometheus.NewRegistry())
	require.NoError(t, err)
	// State starts pinned pessimistic; arm it (simulating first FSM RUNNING)
	// so the optimistic bootstrap mode takes effect.
	afState.Arm()
	require.Equal(t, adaptivefetch.ModeOptimistic, afState.Mode())

	var fetchCalls atomic.Int32
	server := &Server{
		logger:        ulogger.TestLogger{},
		stats:         gocore.NewStat("test-opt"),
		adaptiveFetch: afState,
	}
	server.fetchSubtreeDataForBlockFn = func(ctx context.Context, b *model.Block, peerID, baseURL string) (map[string]struct{}, map[chainhash.Hash]map[fileformat.FileType]struct{}, error) {
		fetchCalls.Add(1)
		return nil, map[chainhash.Hash]map[fileformat.FileType]struct{}{}, nil
	}

	workQueue := make(chan workItem, 1)
	resultQueue := make(chan resultItem, 1)
	// Use a real test block — blockWorker calls blockUpTo.Hash() for tracing.
	blocks := testhelpers.CreateTestBlockChain(t, 2)
	realBlock := blocks[1]
	realBlock.TransactionCount = 100
	workQueue <- workItem{block: realBlock, index: 0}
	close(workQueue)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	require.NoError(t, server.blockWorker(ctx, 0, workQueue, resultQueue, "peer", "http://peer/", realBlock))
	require.Zero(t, fetchCalls.Load(), "optimistic mode must not call fetchSubtreeDataForBlock")
}

// TestFetchBlocksConcurrently_BlockHeightIsSet verifies that block.Height is set correctly
// during catchup block fetching (Issue #4464)
func TestFetchBlocksConcurrently_BlockHeightIsSet(t *testing.T) {
	t.Run("Block_Height_Should_Be_Set_During_Catchup", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		// The blocks are not stored, so catchup fetches them all.
		suite.MockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil).Maybe()
		defer suite.Cleanup()

		// Create test blocks at specific heights
		numBlocks := 5
		startingHeight := uint32(100) // Common ancestor at height 99
		blocks := testhelpers.CreateTestBlockChain(t, numBlocks+1)
		targetBlock := blocks[numBlocks]

		// Set up HTTP mocks for batch fetching
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Mock batch request
		batchData := bytes.Buffer{}
		for i := numBlocks; i >= 1; i-- {
			blockBytes, err := blocks[i].Bytes()
			require.NoError(t, err)
			batchData.Write(blockBytes)
		}

		httpmock.RegisterResponder("GET",
			fmt.Sprintf("http://test-peer/blocks/%s?n=%d",
				blocks[numBlocks].Header.Hash().String(), numBlocks),
			httpmock.NewBytesResponder(200, batchData.Bytes()))

		var headers []*model.BlockHeader
		for i := 1; i <= numBlocks; i++ {
			headers = append(headers, blocks[i].Header)
		}

		var size atomic.Int64
		size.Store(int64(numBlocks))
		validateBlocksChan := make(chan blockForValidation, numBlocks)

		catchupCtx := &CatchupContext{
			blockUpTo:    targetBlock,
			baseURL:      "http://test-peer",
			blockHeaders: headers,
			commonAncestorMeta: &model.BlockHeaderMeta{
				Height: startingHeight - 1, // Height 99
			},
		}

		err := suite.Server.fetchBlocksConcurrently(suite.Ctx, catchupCtx,
			validateBlocksChan, &size)
		require.NoError(t, err)

		// Collect blocks and verify heights
		for i := 0; i < numBlocks; i++ {
			select {
			case item := <-validateBlocksChan:
				block := item.block
				expectedHeight := startingHeight + uint32(i)
				assert.Equal(t, expectedHeight, block.Height,
					"Block %d should have height %d, got %d",
					i, expectedHeight, block.Height)
			case <-time.After(time.Second):
				t.Fatalf("Timeout waiting for block %d/%d", i+1, numBlocks)
			}
		}
	})
}

func TestBlockvalidation_AdaptiveFetch_PessToOptToPess(t *testing.T) {
	// Exercises the full Auto lifecycle (start pessimistic, transition to
	// optimistic on perfect window, trip back to pessimistic on observed
	// misses). Pinned ModePessimistic no longer transitions — that
	// invariant is covered by TestBootstrapMode_PinnedPessimisticDoesNotTransition
	// in pkg/adaptivefetch.
	afE2ECfg := adaptivefetch.DefaultConfig()
	afE2ECfg.BootstrapMode = adaptivefetch.ModeAuto
	af, err := adaptivefetch.New(afE2ECfg, "test-e2e", prometheus.NewRegistry())
	require.NoError(t, err)
	// State starts pinned pessimistic and unarmed; arm it (simulating first FSM
	// RUNNING) so the auto Pess→Opt transition is enabled.
	af.Arm()

	// 10 pessimistic blocks with perfect hit rate (simulates pessimistic-mode
	// "fake-perfect" observations emitted by blockWorker).
	for i := 0; i < 10; i++ {
		af.Record(adaptivefetch.Observation{
			TotalTxs: 1000, LocalHits: 1000, MissingFetches: 0,
		})
	}
	require.Equal(t, adaptivefetch.ModeOptimistic, af.Mode(),
		"10 perfect pessimistic blocks must transition to optimistic")

	// Single optimistic block with 500 missing-tx recoveries — immediate trip.
	af.Record(adaptivefetch.Observation{
		TotalTxs: 10000, LocalHits: 9500, MissingFetches: 500,
	})
	require.Equal(t, adaptivefetch.ModePessimistic, af.Mode(),
		"single 500-miss optimistic block must trip back to pessimistic")
}

// mismatchedSubtreeDataBody builds the one shape the missing-transaction predicate
// cannot see: a COMPLETE subtree_data body in which the reader's uncompared slot has
// been filled with a fabricated transaction (bitcoin-sv/teranode#4838). It returns the
// subtree, the raw bytes a peer would serve for it, and the fabricated transaction.
//
// The subtree must carry no coinbase placeholder, and that is the mechanism rather
// than a detail. serializeFromReader diverts a transaction to slot 0, uncompared, when
// its running index stands at 1 and the transaction is coinbase-shaped; a subtree that
// starts with the placeholder begins at index 1 and spends the diversion on its own
// legitimate coinbase, so only a subtree without one reaches index 1 with a real
// transaction already stored at slot 0 — which every subtree after the first does,
// straight after its first transaction.
//
// The served stream is [a, FAKE, b]: a is compared against node 0 and stored, FAKE
// overwrites it with no comparison and without advancing the index, and b is then
// compared against node 1. Every slot ends up filled, so neither the body's length nor
// its nil count gives it away — only comparing each stored transaction to its node does.
//
// Hand-assembled rather than built through Data.AddTx/Serialize: AddTx rejects a
// coinbase-shaped transaction at a non-zero index and Serialize emits exactly Length()
// entries, so the API cannot express this body at all.
func mismatchedSubtreeDataBody(t *testing.T, a, b *bt.Tx) (*subtreepkg.Subtree, []byte, *bt.Tx) {
	t.Helper()

	subtree, err := subtreepkg.NewIncompleteTreeByLeafCount(2)
	require.NoError(t, err)
	require.NoError(t, subtree.AddNode(*a.TxIDChainHash(), 1, 11))
	require.NoError(t, subtree.AddNode(*b.TxIDChainHash(), 2, 12))
	require.NotEqual(t, subtreepkg.CoinbasePlaceholderHashValue, subtree.Nodes[0].Hash,
		"precondition: the diversion is only reachable in a subtree with no coinbase placeholder")

	fake := preBindCoinbase(t, 0xfa)
	require.True(t, fake.IsCoinbase(), "precondition: the diverted transaction must be coinbase-shaped")
	require.False(t, subtree.Nodes[0].Hash.Equal(*fake.TxIDChainHash()))

	body := bytes.Join([][]byte{a.SerializeBytes(), fake.SerializeBytes(), b.SerializeBytes()}, nil)

	return subtree, body, fake
}

// TestFetchAndStoreSubtreeData_PoisonedResponses covers issue 1368: a peer that
// answers subtree_data with 200 and an empty (or truncated) body must produce a
// distinct, peer-attributed error rather than a generic parse failure.
func TestFetchAndStoreSubtreeData_PoisonedResponses(t *testing.T) {
	baseURL := "http://poisoned-peer:8000"
	peerID := "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ"
	ctx := context.Background()

	txs := transactions.CreateTestTransactionChainWithCount(t, 5)

	subtree, err := subtreepkg.NewIncompleteTreeByLeafCount(4)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())
	require.NoError(t, subtree.AddNode(*txs[1].TxIDChainHash(), 1, 11))
	require.NoError(t, subtree.AddNode(*txs[2].TxIDChainHash(), 2, 12))
	require.NoError(t, subtree.AddNode(*txs[3].TxIDChainHash(), 3, 13))

	subtreeHash := subtree.RootHash()
	subtreeDataURL := fmt.Sprintf("%s/subtree_data/%s", baseURL, subtreeHash.String())
	testBlock := &model.Block{Height: 100}

	newServer := func() *Server {
		return &Server{
			logger:       ulogger.TestLogger{},
			subtreeStore: memory.New(),
			settings:     test.CreateBaseTestSettings(t),
		}
	}

	t.Run("EmptyBodyIsAPeerFailure", func(t *testing.T) {
		server := newServer()
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder("GET", subtreeDataURL, httpmock.NewBytesResponder(200, []byte{}))

		err := server.fetchAndStoreSubtreeData(ctx, testBlock, subtreeHash, subtree, peerID, baseURL, false, nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "served empty subtree_data")
		require.Contains(t, err.Error(), peerID)
		require.Contains(t, err.Error(), baseURL)
		require.True(t, errors.Is(err, errors.ErrExternal))
		require.False(t, errors.IsLocalError(err), "must not short-circuit the alternative-peer loop")
		require.True(t, isCacheBypassRetryable(err))
	})

	t.Run("TruncatedBodyIsAPeerFailure", func(t *testing.T) {
		server := newServer()
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Only the coinbase and the first tx — the subtree needs four. txs[0] is the
		// coinbase (the pre-existing TestFetchAndStoreSubtreeData relies on that, since
		// AddTx(txs[0], 0) only succeeds for a coinbase at the placeholder node).
		truncated := append(txs[0].SerializeBytes(), txs[1].SerializeBytes()...)

		httpmock.RegisterResponder("GET", subtreeDataURL, httpmock.NewBytesResponder(200, truncated))

		err := server.fetchAndStoreSubtreeData(ctx, testBlock, subtreeHash, subtree, peerID, baseURL, false, nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "served incomplete subtree_data")
		require.True(t, isCacheBypassRetryable(err))
	})

	t.Run("CoinbaseOnlySubtreeWithNoDataIsNotFlagged", func(t *testing.T) {
		// A subtree whose only node is the coinbase placeholder has no required tx
		// data (go-subtree's Serialize exempts index 0), so an empty body here must
		// NOT be treated as poisoned.
		server := newServer()
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		coinbaseOnly, err := subtreepkg.NewIncompleteTreeByLeafCount(1)
		require.NoError(t, err)
		require.NoError(t, coinbaseOnly.AddCoinbaseNode())

		coinbaseHash := coinbaseOnly.RootHash()
		httpmock.RegisterResponder("GET",
			fmt.Sprintf("%s/subtree_data/%s", baseURL, coinbaseHash.String()),
			httpmock.NewBytesResponder(200, []byte{}))

		err = server.fetchAndStoreSubtreeData(ctx, testBlock, coinbaseHash, coinbaseOnly, peerID, baseURL, false, nil)
		require.NoError(t, err)
	})

	// The mirror image of the case above, and the reason index 0 cannot be exempted
	// unconditionally. A non-first subtree of a block has no coinbase placeholder, so a
	// subtree with exactly one node (any block whose tx count is congruent to 1 modulo
	// the subtree size) has a real tx hash at index 0. go-subtree's Data.Serialize sets
	// txStartIndex = 0 in that case and guards its own nil check with i != 0, so it
	// dereferences a nil Txs[0] -- a remotely triggerable panic inside the per-subtree
	// errgroup goroutine, which no recover() in this package covers. The predicate must
	// therefore count a nil index 0 as missing unless the node really is the coinbase
	// placeholder.
	t.Run("SingleNonCoinbaseNodeWithEmptyBodyIsRejectedNotPanicking", func(t *testing.T) {
		server := newServer()
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		oneNode, err := subtreepkg.NewIncompleteTreeByLeafCount(1)
		require.NoError(t, err)
		require.NoError(t, oneNode.AddNode(*txs[1].TxIDChainHash(), 1, 11))
		require.NotEqual(t, subtreepkg.CoinbasePlaceholderHashValue, oneNode.Nodes[0].Hash,
			"precondition: index 0 must NOT be the coinbase placeholder")

		oneNodeHash := oneNode.RootHash()
		httpmock.RegisterResponder("GET",
			fmt.Sprintf("%s/subtree_data/%s", baseURL, oneNodeHash.String()),
			httpmock.NewBytesResponder(200, []byte{}))

		require.NotPanics(t, func() {
			err = server.fetchAndStoreSubtreeData(ctx, testBlock, oneNodeHash, oneNode, peerID, baseURL, false, nil)
		})
		require.Error(t, err)
		require.Contains(t, err.Error(), "served empty subtree_data")
		require.True(t, errors.Is(err, errors.ErrExternal))
		require.True(t, isCacheBypassRetryable(err))
	})

	// A body can be complete and still be the wrong body. The missing-transaction
	// predicate counts nil slots, so it passes this one — and every structural anchor
	// downstream passes it too, because the node list is untouched. The only check that
	// can see it is the transaction-to-node comparison, and this is the one boundary
	// where the party that served the bytes is known (bitcoin-sv/teranode#4838).
	//
	// The retry marker is asserted deliberately: without it the verdict is a dead end
	// rather than one cache-busted retry followed by failover, which is how every other
	// unusable body on this path behaves.
	t.Run("CompleteButMismatchedBodyIsAPeerFailure", func(t *testing.T) {
		server := newServer()
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		mismatched, body, fake := mismatchedSubtreeDataBody(t, txs[1], txs[2])
		mismatchedHash := mismatched.RootHash()

		httpmock.RegisterResponder("GET",
			fmt.Sprintf("%s/subtree_data/%s", baseURL, mismatchedHash.String()),
			httpmock.NewBytesResponder(200, body))

		err := server.fetchAndStoreSubtreeData(ctx, testBlock, mismatchedHash, mismatched, peerID, baseURL, false, nil)
		require.Error(t, err, "a complete body whose transactions are not the subtree's must be rejected")
		require.Contains(t, err.Error(), "is not the one the subtree names")
		require.Contains(t, err.Error(), peerID, "the peer that served the bytes must be named")
		require.Contains(t, err.Error(), baseURL)
		require.Contains(t, err.Error(), fake.TxIDChainHash().String(), "the fabricated transaction must be named")
		require.True(t, errors.Is(err, errors.ErrExternal))
		require.False(t, errors.IsLocalError(err), "must not short-circuit the alternative-peer loop")
		require.True(t, isCacheBypassRetryable(err),
			"a mismatched body must buy the same cache-busted retry an empty one does")

		// Storing it anyway would convert an attributable peer fault into an
		// unattributable local one: the read side would find it on disk, see only a
		// local file, and quarantine it with nobody charged.
		stored, existsErr := server.subtreeStore.Exists(ctx, mismatchedHash[:], fileformat.FileTypeSubtreeData)
		require.NoError(t, existsErr)
		require.False(t, stored, "a rejected body must never be written")
	})

	// The mismatched body is attributable, so it strikes the serving peer — but only on
	// the cache-busted retry, as the wrong-root subtree does: before the bypass the bytes
	// may be a cache's, not the peer's.
	t.Run("CompleteButMismatchedBodyStrikesOnlyAfterCacheBypass", func(t *testing.T) {
		for _, bypassCache := range []bool{false, true} {
			rec := &banScoreRecorder{}

			server := newServer()
			server.blockValidation = &BlockValidation{
				logger:    ulogger.TestLogger{},
				settings:  server.settings,
				p2pClient: rec,
			}

			httpmock.ActivateNonDefault(util.HTTPClient())

			mismatched, body, _ := mismatchedSubtreeDataBody(t, txs[1], txs[2])
			mismatchedHash := mismatched.RootHash()

			httpmock.RegisterResponder("GET",
				fmt.Sprintf("%s/subtree_data/%s", baseURL, mismatchedHash.String()),
				httpmock.NewBytesResponder(200, body))

			err := server.fetchAndStoreSubtreeData(ctx, testBlock, mismatchedHash, mismatched, peerID, baseURL, bypassCache, nil)

			httpmock.DeactivateAndReset()

			require.Error(t, err)
			require.Contains(t, err.Error(), "is not the one the subtree names")

			if bypassCache {
				require.Equal(t, []string{peerID}, rec.struck(), "the cache-busted retry must strike the serving peer exactly once")
			} else {
				require.Empty(t, rec.struck(), "a mismatch before the cache bypass must not strike: the bytes may be the cache's")
			}
		}
	})
}

// TestFetchAndStoreSubtreeAndSubtreeData_CacheBypassRetry covers the issue-1368
// recovery lever: when a peer serves a poisoned (empty) subtree_data body, the same
// peer is retried once with a cache-busting query parameter, which forces its proxy
// cache to miss and regenerate. No peer-side change is required.
func TestFetchAndStoreSubtreeAndSubtreeData_CacheBypassRetry(t *testing.T) {
	baseURL := "http://poisoned-peer:8000"
	peerID := "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ"
	ctx := context.Background()

	txs := transactions.CreateTestTransactionChainWithCount(t, 5)

	subtree, err := subtreepkg.NewIncompleteTreeByLeafCount(4)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())
	require.NoError(t, subtree.AddNode(*txs[1].TxIDChainHash(), 1, 11))
	require.NoError(t, subtree.AddNode(*txs[2].TxIDChainHash(), 2, 12))
	require.NoError(t, subtree.AddNode(*txs[3].TxIDChainHash(), 3, 13))

	subtreeHash := subtree.RootHash()

	subtreeData := subtreepkg.NewSubtreeData(subtree)
	require.NoError(t, subtreeData.AddTx(txs[0], 0))
	require.NoError(t, subtreeData.AddTx(txs[1], 1))
	require.NoError(t, subtreeData.AddTx(txs[2], 2))
	require.NoError(t, subtreeData.AddTx(txs[3], 3))

	subtreeDataBytes, err := subtreeData.Serialize()
	require.NoError(t, err)

	var nodeHashes []byte
	nodeHashes = append(nodeHashes, subtreepkg.CoinbasePlaceholderHashValue[:]...)
	nodeHashes = append(nodeHashes, txs[1].TxIDChainHash()[:]...)
	nodeHashes = append(nodeHashes, txs[2].TxIDChainHash()[:]...)
	nodeHashes = append(nodeHashes, txs[3].TxIDChainHash()[:]...)

	server := &Server{
		logger:       ulogger.TestLogger{},
		subtreeStore: memory.New(),
		settings:     test.CreateBaseTestSettings(t),
	}

	httpmock.ActivateNonDefault(util.HTTPClient())
	defer httpmock.DeactivateAndReset()

	subtreeURL := fmt.Sprintf("%s/subtree/%s", baseURL, subtreeHash.String())
	poisonedURL := fmt.Sprintf("%s/subtree_data/%s", baseURL, subtreeHash.String())
	// cacheBustCounter starts at zero on a fresh Server, so the first bypass is 1.
	bustedURL := poisonedURL + "?cachebust=1"

	httpmock.RegisterResponder("GET", subtreeURL, httpmock.NewBytesResponder(200, nodeHashes))
	httpmock.RegisterResponder("GET", poisonedURL, httpmock.NewBytesResponder(200, []byte{}))
	httpmock.RegisterResponder("GET", bustedURL, httpmock.NewBytesResponder(200, subtreeDataBytes))

	servingPeer, err := server.fetchAndStoreSubtreeAndSubtreeData(ctx, &model.Block{Height: 100}, subtreeHash, peerID, baseURL, nil)
	require.NoError(t, err, "the cache-busted retry must recover without any alternative peer")
	require.Equal(t, peerID, servingPeer)

	counts := httpmock.GetCallCountInfo()
	require.Equal(t, 1, counts["GET "+poisonedURL], "the poisoned URL must be requested exactly once")
	require.Equal(t, 1, counts["GET "+bustedURL], "the bypass retry must fire exactly once")

	// A complete-but-mismatched body must be DISPOSED of exactly like a poisoned one:
	// one cache-busted retry against the same peer, then failover to an alternative
	// (bitcoin-sv/teranode#4838). Rejecting it is not enough on its own — an error with
	// no retry marker is a dead end, and the peer that served it keeps the subtree
	// unobtainable for the whole cache TTL, which is the issue-1368 stall on a new error
	// class. Its own server and fixture, so the counts above stay the empty-body case's.
	t.Run("MismatchedBodyRetriesThenFailsOverToAnAlternative", func(t *testing.T) {
		const altBaseURL = "http://alternative-peer:8000"

		altPeerID := peer.ID("alternative-peer-serving-the-honest-body").String()
		require.NotEqual(t, peerID, altPeerID)

		mismatched, badBody, _ := mismatchedSubtreeDataBody(t, txs[1], txs[2])
		mismatchedHash := mismatched.RootHash()

		honest := subtreepkg.NewSubtreeData(mismatched)
		require.NoError(t, honest.AddTx(txs[1], 0))
		require.NoError(t, honest.AddTx(txs[2], 1))
		honestBody, serErr := honest.Serialize()
		require.NoError(t, serErr)

		var nodes []byte
		nodes = append(nodes, txs[1].TxIDChainHash()[:]...)
		nodes = append(nodes, txs[2].TxIDChainHash()[:]...)

		fake := &subtreeAttributionP2PClient{
			peers: []*p2p.PeerInfo{
				{
					ID:         peer.ID("alternative-peer-serving-the-honest-body"),
					DataHubURL: altBaseURL,
					Height:     1000,
					IsBanned:   false,
					// Must stay at or above 20, and DataHubURL non-empty, or
					// GetPeersAtMaxHeight filters this peer out silently, no failover
					// happens, and the test passes for the wrong reason.
					ReputationScore: 50,
				},
			},
		}

		altServer := &Server{
			logger:       ulogger.TestLogger{},
			subtreeStore: memory.New(),
			settings:     test.CreateBaseTestSettings(t),
			p2pClient:    fake,
		}

		var (
			mu            sync.Mutex
			primaryData   []string // RawQuery of each subtree_data request to the primary
			altDataCalls  int
			altSubtreeGot int
		)

		httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree/%s", baseURL, mismatchedHash.String()),
			httpmock.NewBytesResponder(200, nodes))

		// The primary serves the same mismatched bytes to the cache-busted retry too, so
		// the cache is ruled out and the peer itself is the fault.
		httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree_data/%s", baseURL, mismatchedHash.String()),
			func(req *http.Request) (*http.Response, error) {
				mu.Lock()
				primaryData = append(primaryData, req.URL.RawQuery)
				mu.Unlock()

				return httpmock.NewBytesResponse(200, badBody), nil
			})

		httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree/%s", altBaseURL, mismatchedHash.String()),
			func(*http.Request) (*http.Response, error) {
				mu.Lock()
				altSubtreeGot++
				mu.Unlock()

				return httpmock.NewBytesResponse(200, nodes), nil
			})

		httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree_data/%s", altBaseURL, mismatchedHash.String()),
			func(*http.Request) (*http.Response, error) {
				mu.Lock()
				altDataCalls++
				mu.Unlock()

				return httpmock.NewBytesResponse(200, honestBody), nil
			})

		servingPeer, fetchErr := altServer.fetchAndStoreSubtreeAndSubtreeData(ctx, &model.Block{Height: 100}, mismatchedHash, peerID, baseURL, nil)
		require.NoError(t, fetchErr, "the alternative peer's honest body must complete the fetch")
		require.Equal(t, altPeerID, servingPeer, "the alternative peer must be recorded as the one that served it")

		mu.Lock()
		defer mu.Unlock()

		require.Len(t, primaryData, 2, "the marker must buy exactly one cache-busted retry against the primary")
		require.Empty(t, primaryData[0], "the first attempt must not carry a cachebust parameter")
		require.Contains(t, primaryData[1], "cachebust=", "the retry must bust the cache")
		require.Equal(t, 1, altDataCalls, "the alternative must be asked for the body exactly once")
		require.Zero(t, altSubtreeGot,
			"the node list was stored by the primary's honest /subtree response, so the alternative is only needed for the body")

		// The stored body is the alternative's, not the primary's: had the mismatched one
		// been written, the read side would later find it, see only a local file, and
		// quarantine it with nobody charged.
		storedBody, getErr := altServer.subtreeStore.Get(ctx, mismatchedHash[:], fileformat.FileTypeSubtreeData)
		require.NoError(t, getErr)
		require.Equal(t, honestBody, storedBody, "the rejected body must never reach the store")
	})
}

// TestFetchAndStoreSubtreeAndSubtreeData_AllPeersFailedErrorNamesEveryPeer covers
// issue-1368 Defect A: the reported cause used to be whichever alternative failed
// last, so an operator saw an unrelated peer's error. Every attempt must appear, and
// the wrapped cause must be the primary's error.
func TestFetchAndStoreSubtreeAndSubtreeData_AllPeersFailedErrorNamesEveryPeer(t *testing.T) {
	baseURL := "http://primary-peer:8000"
	peerID := "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ"
	ctx := context.Background()

	subtreeHash := chainhash.HashH([]byte("subtree-1368-defect-a"))

	server := &Server{
		logger:       ulogger.TestLogger{},
		subtreeStore: memory.New(),
		settings:     test.CreateBaseTestSettings(t),
	}

	httpmock.ActivateNonDefault(util.HTTPClient())
	defer httpmock.DeactivateAndReset()

	// No p2pClient, so there are no alternatives: the primary's error must survive.
	httpmock.RegisterResponder("GET",
		fmt.Sprintf("%s/subtree/%s", baseURL, subtreeHash.String()),
		httpmock.NewStringResponder(404, `{"message":"NOT_FOUND (3): subtree not found"}`))

	_, err := server.fetchAndStoreSubtreeAndSubtreeData(ctx, &model.Block{Height: 100}, &subtreeHash, peerID, baseURL, nil)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.ErrExternal))
	require.Contains(t, err.Error(), "primary "+peerID, "the primary attempt must be named in the summary")
	require.Contains(t, err.Error(), baseURL)
	require.Contains(t, err.Error(), "404")
}

func TestFormatSubtreeFetchAttempts(t *testing.T) {
	attempts := []subtreeFetchAttempt{
		{peerID: "peer-a", baseURL: "http://a:8000", role: "primary", err: errors.NewNotFoundError("404 from a")},
		{peerID: "peer-b", baseURL: "http://b:8000", role: "alternative", err: errors.NewExternalError("empty body from b")},
	}

	got := formatSubtreeFetchAttempts(attempts)
	require.Contains(t, got, "primary peer-a (http://a:8000)=")
	require.Contains(t, got, "404 from a")
	require.Contains(t, got, "alternative peer-b (http://b:8000)=")
	require.Contains(t, got, "empty body from b")
	require.Contains(t, got, "; ", "attempts must be separated so each is readable in one log line")
	require.Empty(t, formatSubtreeFetchAttempts(nil))
}

// r2SubtreeFixture builds a 4-leaf subtree plus the honest wire bytes a peer would serve for
// /subtree (the node hashes) and /subtree_data (the serialized txs), for the R2 cache-bypass tests
// (bitcoin-sv/teranode#4692).
type r2SubtreeFixture struct {
	subtree       *subtreepkg.Subtree
	hash          *chainhash.Hash
	honestNodes   []byte
	honestData    []byte
	subtreeURL    string
	subtreeDatURL string
}

func newR2SubtreeFixture(t *testing.T, baseURL string) r2SubtreeFixture {
	t.Helper()

	txs := transactions.CreateTestTransactionChainWithCount(t, 5)

	subtree, err := subtreepkg.NewIncompleteTreeByLeafCount(4)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())
	require.NoError(t, subtree.AddNode(*txs[1].TxIDChainHash(), 1, 11))
	require.NoError(t, subtree.AddNode(*txs[2].TxIDChainHash(), 2, 12))
	require.NoError(t, subtree.AddNode(*txs[3].TxIDChainHash(), 3, 13))

	// The /subtree wire format is the bare concatenation of node hashes, which is what
	// fetchAndStoreSubtree parses.
	honestNodes := make([]byte, 0, subtree.Length()*chainhash.HashSize)
	for _, n := range subtree.Nodes {
		honestNodes = append(honestNodes, n.Hash[:]...)
	}

	subtreeData := subtreepkg.NewSubtreeData(subtree)
	require.NoError(t, subtreeData.AddTx(txs[0], 0))
	require.NoError(t, subtreeData.AddTx(txs[1], 1))
	require.NoError(t, subtreeData.AddTx(txs[2], 2))
	require.NoError(t, subtreeData.AddTx(txs[3], 3))
	honestData, err := subtreeData.Serialize()
	require.NoError(t, err)

	hash := subtree.RootHash()

	return r2SubtreeFixture{
		subtree:       subtree,
		hash:          hash,
		honestNodes:   honestNodes,
		honestData:    honestData,
		subtreeURL:    fmt.Sprintf("%s/subtree/%s", baseURL, hash.String()),
		subtreeDatURL: fmt.Sprintf("%s/subtree_data/%s", baseURL, hash.String()),
	}
}

// wrongRootNodes returns a well-formed node list (a whole number of hashes) that does NOT hash to
// the requested subtree root — the "doctored but well-shaped" case, distinct from a truncated body.
func (f r2SubtreeFixture) wrongRootNodes() []byte {
	out := make([]byte, len(f.honestNodes))
	copy(out, f.honestNodes)
	// Flip a byte in the LAST node, which changes the computed root while keeping the length legal.
	out[len(out)-1] ^= 0xFF

	return out
}

// TestFetchAndStoreSubtree_PoisonedResponses pins the marker at the two /subtree rejection sites
// (bitcoin-sv/teranode#4692), independently of the retry harness below. Both were plain
// ProcessingErrors with no cache-bypass marker, so isCacheBypassRetryable was false and
// tryPeerForSubtree never cache-busted: a caching layer replaying one poisoned generation stalled
// every peer behind it for the whole TTL, which is the issue-1368 failure on a new error class.
//
// The marker must not disturb the error CLASS at either site: ProcessingError is deliberate (a
// corrupt code here would hit reportCatchupFailureForError's corrupt exemption) and it must stay
// non-IsLocalError so the alternative-peer walk still runs.
func TestFetchAndStoreSubtree_PoisonedResponses(t *testing.T) {
	baseURL := "http://poisoned-peer:8000"
	peerID := "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ"
	ctx := context.Background()
	testBlock := &model.Block{Height: 100}

	newServer := func() *Server {
		return &Server{
			logger:       ulogger.TestLogger{},
			subtreeStore: memory.New(),
			settings:     test.CreateBaseTestSettings(t),
		}
	}

	t.Run("TruncatedBodyIsCacheBypassRetryable", func(t *testing.T) {
		f := newR2SubtreeFixture(t, baseURL)
		server := newServer()
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// One byte short of a whole number of node hashes.
		httpmock.RegisterResponder("GET", f.subtreeURL,
			httpmock.NewBytesResponder(200, f.honestNodes[:len(f.honestNodes)-1]))

		_, err := server.fetchAndStoreSubtree(ctx, testBlock, f.hash, peerID, baseURL, false, nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "not a whole number")
		require.True(t, errors.Is(err, errors.ErrNetworkInvalidResponse), "the class must stay peer-attributable")
		require.False(t, errors.IsLocalError(err), "must not short-circuit the alternative-peer loop")
		require.True(t, isCacheBypassRetryable(err), "a truncated body is the issue-1368 signature and must be retryable")
	})

	t.Run("WrongRootBodyIsCacheBypassRetryable", func(t *testing.T) {
		f := newR2SubtreeFixture(t, baseURL)
		server := newServer()
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder("GET", f.subtreeURL, httpmock.NewBytesResponder(200, f.wrongRootNodes()))

		_, err := server.fetchAndStoreSubtree(ctx, testBlock, f.hash, peerID, baseURL, false, nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "that hash to")
		require.True(t, errors.Is(err, errors.ErrNetworkInvalidResponse), "the class must stay peer-attributable")
		require.False(t, errors.IsLocalError(err))
		require.True(t, isCacheBypassRetryable(err))
	})

	t.Run("EmptyBodyIsAPeerFaultAndCacheBypassRetryable", func(t *testing.T) {
		f := newR2SubtreeFixture(t, baseURL)
		server := newServer()
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder("GET", f.subtreeURL, httpmock.NewBytesResponder(200, []byte{}))

		_, err := server.fetchAndStoreSubtree(ctx, testBlock, f.hash, peerID, baseURL, false, nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "empty subtree received")
		require.True(t, errors.Is(err, errors.ErrNotFound), "the class must stay peer-attributable")
		require.False(t, errors.IsLocalError(err), "must not short-circuit the alternative-peer loop")
		require.False(t, isLocalProcessingFault(err), "must not short-circuit the alternative-peer loop")
		require.True(t, isCacheBypassRetryable(err), "an empty body is the issue-1368 signature and must be retryable")
	})
}

// TestTryPeerForSubtree_MalformedSubtreeRecoversViaCacheBypass is icellan's reported failure driven
// end to end (bitcoin-sv/teranode#4692): the gap was that tryPeerForSubtree never cache-busted for a
// malformed /subtree, so the unit-level marker assertions above are necessary but not sufficient.
//
// The /subtree case differs from the existing subtree_data case in a way that matters: a failed
// /subtree attempt stores NOTHING — both rejection sites return before the Set — and the local
// short-circuit at the top of fetchAndStoreSubtree does not consult bypassCache, so the retry must
// genuinely re-issue /subtree/<hash>?cachebust=… rather than reading a local file.
func TestTryPeerForSubtree_MalformedSubtreeRecoversViaCacheBypass(t *testing.T) {
	baseURL := "http://poisoned-peer:8000"
	peerID := "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ"
	ctx := context.Background()
	testBlock := &model.Block{Height: 100}

	f := newR2SubtreeFixture(t, baseURL)

	server := &Server{
		logger:       ulogger.TestLogger{},
		subtreeStore: memory.New(),
		settings:     test.CreateBaseTestSettings(t),
	}

	httpmock.ActivateNonDefault(util.HTTPClient())
	defer httpmock.DeactivateAndReset()

	var (
		mu          sync.Mutex
		subtreeReqs []string // RawQuery of each /subtree request, in order
	)

	httpmock.RegisterResponder("GET", f.subtreeURL, func(req *http.Request) (*http.Response, error) {
		mu.Lock()
		n := len(subtreeReqs)
		subtreeReqs = append(subtreeReqs, req.URL.RawQuery)
		mu.Unlock()

		// First request: a truncated body, as a cache replaying a failed generation would serve.
		// Cache-busted request: the honest bytes the peer can still produce on demand.
		if n == 0 {
			return httpmock.NewBytesResponse(200, f.honestNodes[:len(f.honestNodes)-1]), nil
		}

		return httpmock.NewBytesResponse(200, f.honestNodes), nil
	})
	httpmock.RegisterResponder("GET", f.subtreeDatURL, httpmock.NewBytesResponder(200, f.honestData))

	require.NoError(t, server.tryPeerForSubtree(ctx, testBlock, f.hash, peerID, baseURL, nil),
		"the cache-busted retry must recover the subtree")

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, subtreeReqs, 2, "exactly one retry: the first attempt plus the cache-busted one")
	require.Empty(t, subtreeReqs[0], "the first attempt must not carry a cachebust parameter")
	require.Contains(t, subtreeReqs[1], "cachebust=", "the retry must bust the cache, or a poisoned entry is replayed for the whole TTL")

	stored, err := server.subtreeStore.Exists(ctx, f.hash[:], fileformat.FileTypeSubtreeToCheck)
	require.NoError(t, err)
	require.True(t, stored, "the recovered subtree must be stored")
}

// TestTryPeerForSubtree_WrongRootSubtreeStrikesOnlyAfterCacheBypass pins the strike gating
// (bitcoin-sv/teranode#4692). With a caching layer interposed, "these bytes do not match this hash"
// is a claim about the cache, not the peer — so a poisoned wrong-root generation replayed for the
// whole TTL would otherwise charge every peer behind that cache. The strike now requires the
// cache-busted attempt to fail too, which can only under-strike, never over-strike.
func TestTryPeerForSubtree_WrongRootSubtreeStrikesOnlyAfterCacheBypass(t *testing.T) {
	baseURL := "http://poisoned-peer:8000"
	peerID := "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ"
	ctx := context.Background()
	testBlock := &model.Block{Height: 100}

	newServer := func(t *testing.T) (*Server, *banScoreRecorder) {
		t.Helper()

		rec := &banScoreRecorder{}
		bv := &BlockValidation{
			logger:    ulogger.TestLogger{},
			settings:  test.CreateBaseTestSettings(t),
			p2pClient: rec,
		}

		return &Server{
			logger:          ulogger.TestLogger{},
			subtreeStore:    memory.New(),
			settings:        test.CreateBaseTestSettings(t),
			blockValidation: bv,
		}, rec
	}

	t.Run("still wrong after the bypass: struck exactly once", func(t *testing.T) {
		f := newR2SubtreeFixture(t, baseURL)
		server, rec := newServer(t)

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		var (
			mu      sync.Mutex
			queries []string
		)

		httpmock.RegisterResponder("GET", f.subtreeURL, func(req *http.Request) (*http.Response, error) {
			mu.Lock()
			queries = append(queries, req.URL.RawQuery)
			mu.Unlock()

			return httpmock.NewBytesResponse(200, f.wrongRootNodes()), nil
		})

		err := server.tryPeerForSubtree(ctx, testBlock, f.hash, peerID, baseURL, nil)
		require.Error(t, err)
		require.True(t, errors.Is(err, errors.ErrNetworkInvalidResponse))
		require.True(t, isCacheBypassRetryable(err))

		mu.Lock()
		defer mu.Unlock()
		require.Len(t, queries, 2, "the marker must buy exactly one cache-busted retry")
		require.Contains(t, queries[1], "cachebust=")

		require.Equal(t, []string{peerID}, rec.struck(),
			"the peer must be struck once, and only on the attempt that ruled the cache out")
	})

	t.Run("honest after the bypass: recovered with no strike at all", func(t *testing.T) {
		f := newR2SubtreeFixture(t, baseURL)
		server, rec := newServer(t)

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		var callCount atomic.Int32

		httpmock.RegisterResponder("GET", f.subtreeURL, func(_ *http.Request) (*http.Response, error) {
			if callCount.Add(1) == 1 {
				return httpmock.NewBytesResponse(200, f.wrongRootNodes()), nil
			}

			return httpmock.NewBytesResponse(200, f.honestNodes), nil
		})
		httpmock.RegisterResponder("GET", f.subtreeDatURL, httpmock.NewBytesResponder(200, f.honestData))

		require.NoError(t, server.tryPeerForSubtree(ctx, testBlock, f.hash, peerID, baseURL, nil))

		require.Empty(t, rec.struck(),
			"a peer whose cache-busted response is honest was never at fault: the cache was, so it must not be charged")
	})
}

// ---------------------------------------------------------------------------------------
// Catch-up subtree-data prefetch byte budget (bsv-blockchain/teranode#1139)
// ---------------------------------------------------------------------------------------

// newBudgetedPrefetchServer builds the minimal Server the budget helpers need, with the
// semaphore sized exactly as New() sizes it.
func newBudgetedPrefetchServer(t *testing.T, budget int64) *Server {
	t.Helper()

	return &Server{
		logger:                     ulogger.TestLogger{},
		catchupPrefetchBudgetBytes: budget,
		catchupPrefetchBudget:      semaphore.NewWeighted(budget),
	}
}

// newBudgetedPrefetchWorkerServer extends newBudgetedPrefetchServer with the two fields
// blockWorker itself needs: a stat for the tracing span and an adaptive-fetch state to
// sample the mode from.
// notStoredBlockValidation is block validation for worker fixtures: every block reads as not yet
// stored, so the worker goes on to prewarm it.
func notStoredBlockValidation(t *testing.T) *BlockValidation {
	t.Helper()

	client := &blockchain.Mock{}
	client.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil)

	cache := expiringmap.New[chainhash.Hash, bool](time.Minute)
	t.Cleanup(cache.Stop)

	return &BlockValidation{blockchainClient: client, blockExistsCache: cache}
}

func newBudgetedPrefetchWorkerServer(t *testing.T, budget int64, mode adaptivefetch.Mode) *Server {
	t.Helper()

	cfg := adaptivefetch.DefaultConfig()
	cfg.BootstrapMode = mode

	af, err := adaptivefetch.New(cfg, "test-prefetch-budget", prometheus.NewRegistry())
	require.NoError(t, err)

	if mode == adaptivefetch.ModeOptimistic {
		// The state starts pinned pessimistic; arm it (simulating first FSM RUNNING) so
		// the optimistic bootstrap mode takes effect.
		af.Arm()
		require.Equal(t, adaptivefetch.ModeOptimistic, af.Mode())
	}

	server := newBudgetedPrefetchServer(t, budget)
	server.stats = gocore.NewStat("test-prefetch-budget")
	server.adaptiveFetch = af
	server.blockValidation = notStoredBlockValidation(t)

	return server
}

func TestAcquireCatchupPrefetch_NilBudgetIsNoop(t *testing.T) {
	server := &Server{logger: ulogger.TestLogger{}}

	weight, err := server.acquireCatchupPrefetch(context.Background(), &model.Block{SizeInBytes: 1 << 30})
	require.NoError(t, err)
	require.Zero(t, weight, "a disabled budget must reserve nothing")

	require.NotPanics(t, func() { server.releaseCatchupPrefetch(0) })
	require.NotPanics(t, func() { server.releaseCatchupPrefetch(1 << 30) },
		"releasing against a nil budget must be a no-op, not a semaphore panic")
}

func TestAcquireCatchupPrefetch_FloorsTinyBlocks(t *testing.T) {
	const budget = 4 * minCatchupPrefetchWeight

	server := newBudgetedPrefetchServer(t, budget)

	weight, err := server.acquireCatchupPrefetch(context.Background(), &model.Block{SizeInBytes: 1})
	require.NoError(t, err)
	require.Equal(t, int64(minCatchupPrefetchWeight), weight,
		"a one-byte block must still be charged the floor, or a run of tiny blocks admits unbounded concurrent prewarms")

	server.releaseCatchupPrefetch(weight)
	require.True(t, server.catchupPrefetchBudget.TryAcquire(budget), "the floor weight must be released in full")
}

func TestAcquireCatchupPrefetch_ClampsOversizedBlock(t *testing.T) {
	const budget = 2 * minCatchupPrefetchWeight

	server := newBudgetedPrefetchServer(t, budget)

	// 10x the whole budget. Without the clamp this Acquire could never be satisfied and
	// the worker would park forever against capacity it cannot fit in.
	weight, err := server.acquireCatchupPrefetch(context.Background(), &model.Block{SizeInBytes: 10 * budget})
	require.NoError(t, err)
	require.Equal(t, int64(budget), weight, "an oversized block must be clamped to the whole budget and admitted alone")

	require.False(t, server.catchupPrefetchBudget.TryAcquire(1), "a clamped block holds the entire capacity")

	server.releaseCatchupPrefetch(weight)
	require.True(t, server.catchupPrefetchBudget.TryAcquire(budget))
}

func TestAcquireCatchupPrefetch_BlocksUntilRelease(t *testing.T) {
	const budget = 2 * minCatchupPrefetchWeight

	server := newBudgetedPrefetchServer(t, budget)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Fill the capacity with one clamped block.
	held, err := server.acquireCatchupPrefetch(ctx, &model.Block{SizeInBytes: 10 * budget})
	require.NoError(t, err)
	require.Equal(t, int64(budget), held)

	type acquireResult struct {
		weight int64
		err    error
	}

	second := make(chan acquireResult, 1)

	go func() {
		weight, acqErr := server.acquireCatchupPrefetch(ctx, &model.Block{SizeInBytes: 1})
		second <- acquireResult{weight: weight, err: acqErr}
	}()

	select {
	case got := <-second:
		t.Fatalf("second acquire completed while the whole budget was held (weight %d, err %v)", got.weight, got.err)
	case <-time.After(200 * time.Millisecond):
	}

	server.releaseCatchupPrefetch(held)

	select {
	case got := <-second:
		require.NoError(t, got.err)
		require.Equal(t, int64(minCatchupPrefetchWeight), got.weight)
		server.releaseCatchupPrefetch(got.weight)
	case <-time.After(5 * time.Second):
		t.Fatal("second acquire never completed after the first reservation was released")
	}

	require.True(t, server.catchupPrefetchBudget.TryAcquire(budget), "every reservation must have been handed back")
}

func TestAcquireCatchupPrefetch_CancelledContextWhenBudgetExhausted(t *testing.T) {
	const budget = 2 * minCatchupPrefetchWeight

	server := newBudgetedPrefetchServer(t, budget)

	held, err := server.acquireCatchupPrefetch(context.Background(), &model.Block{SizeInBytes: 10 * budget})
	require.NoError(t, err)
	require.Equal(t, int64(budget), held)

	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	weight, err := server.acquireCatchupPrefetch(cancelledCtx, &model.Block{SizeInBytes: 1})
	require.Error(t, err)
	require.Zero(t, weight, "a failed acquire must report zero weight so the caller does not release")

	server.releaseCatchupPrefetch(held)
	require.True(t, server.catchupPrefetchBudget.TryAcquire(budget),
		"the cancelled acquire must not have consumed any capacity")
}

// TestAcquireCatchupPrefetch_CancelledContextWhenBudgetAvailable guards the ordering in
// acquireCatchupPrefetch: the ctx.Err() check sits BEFORE the TryAcquire fast path, because
// semaphore.Weighted.TryAcquire does not consult the context. Move the check after the fast
// path and this test fails while every other budget test still passes.
func TestAcquireCatchupPrefetch_CancelledContextWhenBudgetAvailable(t *testing.T) {
	const budget = 2 * minCatchupPrefetchWeight

	server := newBudgetedPrefetchServer(t, budget)

	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	weight, err := server.acquireCatchupPrefetch(cancelledCtx, &model.Block{SizeInBytes: 1})
	require.Error(t, err)
	require.Zero(t, weight)

	require.True(t, server.catchupPrefetchBudget.TryAcquire(budget),
		"a cancelled caller must walk away with nothing reserved even when the whole capacity was free")
}

// TestBlockWorker_ReleasesPrefetchBudgetOnFetchError guards the defer-in-loop trap: the
// release must run on EVERY exit of the fetch, including the error path. A reservation that
// survives a failed fetch leaks capacity for the lifetime of the worker and permanently
// wedges catch-up.
//
// The discrimination this test depends on: blockWorker releases BEFORE it sends the result,
// so by the time the result arrives the capacity is already back. Every assertion below
// therefore runs while the worker is still ALIVE and parked on an open, empty work queue.
// Closing the queue first and waiting for the worker to return — as an earlier version of
// this test did — cannot detect the trap at all: a bare `defer` at for-loop scope also fires
// on worker exit, so the buggy implementation would pass. Mentally substitute that defer and
// the first TryAcquire below must fail.
func TestBlockWorker_ReleasesPrefetchBudgetOnFetchError(t *testing.T) {
	const budget = 4 * minCatchupPrefetchWeight

	server := newBudgetedPrefetchWorkerServer(t, budget, adaptivefetch.ModePessimistic)

	var fetchCalls atomic.Int32

	server.fetchSubtreeDataForBlockFn = func(_ context.Context, _ *model.Block, _, _ string) (map[string]struct{}, map[chainhash.Hash]map[fileformat.FileType]struct{}, error) {
		fetchCalls.Add(1)
		return nil, nil, errors.NewProcessingError("injected prewarm failure")
	}

	blocks := testhelpers.CreateTestBlockChain(t, 3)

	// Each block declares more than the whole budget, so its weight clamps to the entire
	// capacity: a single retained reservation is enough to starve everything after it.
	blocks[1].SizeInBytes = 10 * budget
	blocks[2].SizeInBytes = 10 * budget

	// Deliberately NOT closed until the very end, so the worker stays parked on it between
	// the two blocks instead of exiting and running any loop-scoped defer. blockWorker's
	// loop selects on the work queue alone, so closing the queue is the only thing that
	// retires it — hence the once-guarded close, which also retires the worker on a t.Fatal
	// path rather than leaving it parked for the rest of the package run.
	workQueue := make(chan workItem, 2)
	resultQueue := make(chan resultItem, 2)

	var closeQueue sync.Once

	closeWorkQueue := func() { closeQueue.Do(func() { close(workQueue) }) }
	defer closeWorkQueue()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	workerErr := make(chan error, 1)

	go func() {
		workerErr <- server.blockWorker(ctx, 0, workQueue, resultQueue, "peer", "http://peer/", blocks[1])
	}()

	awaitResult := func(which string) {
		t.Helper()

		select {
		case result := <-resultQueue:
			require.Error(t, result.err, "the injected failure must still reach the result queue (%s block)", which)
		case <-time.After(5 * time.Second):
			t.Fatalf("no result for the %s block: the worker is parked, which is itself the leak this test guards", which)
		}
	}

	workQueue <- workItem{block: blocks[1], index: 0}
	awaitResult("first")

	require.Equal(t, int32(1), fetchCalls.Load())

	// THE assertion. The worker has not exited and will not exit: the whole capacity can
	// only be free here if the failed fetch released it at the fetch's exit rather than at
	// the worker's.
	require.True(t, server.catchupPrefetchBudget.TryAcquire(budget),
		"a failed prewarm must hand its reservation back immediately, not at worker exit")

	// Hand it straight back so the still-running worker can admit the next block.
	server.catchupPrefetchBudget.Release(budget)

	// Same worker, second full-budget block: it can only be admitted if the first block's
	// reservation is genuinely gone, so this fails as a hang-then-timeout rather than
	// silently passing if the release were skipped.
	workQueue <- workItem{block: blocks[2], index: 1}
	awaitResult("second")

	require.Equal(t, int32(2), fetchCalls.Load(),
		"the second block's prewarm must have run, which it cannot do while a stale reservation is held")

	require.True(t, server.catchupPrefetchBudget.TryAcquire(budget),
		"the second failed prewarm must also have handed its reservation back before the worker exits")

	server.catchupPrefetchBudget.Release(budget)

	closeWorkQueue()

	select {
	case err := <-workerErr:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("blockWorker did not shut down after its work queue was closed")
	}

	require.True(t, server.catchupPrefetchBudget.TryAcquire(budget),
		"nothing may remain reserved once the worker has exited either")
}

// TestBlockWorker_OptimisticDoesNotChargeBudget holds the ENTIRE capacity for the whole
// worker run. An optimistic worker that took a reservation would park on it forever, so the
// worker completing at all is the assertion.
func TestBlockWorker_OptimisticDoesNotChargeBudget(t *testing.T) {
	const budget = 4 * minCatchupPrefetchWeight

	server := newBudgetedPrefetchWorkerServer(t, budget, adaptivefetch.ModeOptimistic)

	require.True(t, server.catchupPrefetchBudget.TryAcquire(budget))
	defer server.catchupPrefetchBudget.Release(budget)

	var fetchCalls atomic.Int32

	server.fetchSubtreeDataForBlockFn = func(_ context.Context, _ *model.Block, _, _ string) (map[string]struct{}, map[chainhash.Hash]map[fileformat.FileType]struct{}, error) {
		fetchCalls.Add(1)
		return nil, map[chainhash.Hash]map[fileformat.FileType]struct{}{}, nil
	}

	blocks := testhelpers.CreateTestBlockChain(t, 2)
	realBlock := blocks[1]
	realBlock.TransactionCount = 100
	realBlock.SizeInBytes = 10 * budget

	workQueue := make(chan workItem, 1)
	resultQueue := make(chan resultItem, 1)
	workQueue <- workItem{block: realBlock, index: 0}
	close(workQueue)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	require.NoError(t, server.blockWorker(ctx, 0, workQueue, resultQueue, "peer", "http://peer/", realBlock))
	require.Zero(t, fetchCalls.Load(), "optimistic mode must not call fetchSubtreeDataForBlock")

	result := <-resultQueue
	require.NoError(t, result.err)
}

// TestBlockWorker_SecondBlockWaitsForBudget proves the block-level bound: with capacity for
// exactly one clamped block, the second worker's prewarm cannot start until the first
// releases.
func TestBlockWorker_SecondBlockWaitsForBudget(t *testing.T) {
	const budget = 2 * minCatchupPrefetchWeight

	server := newBudgetedPrefetchWorkerServer(t, budget, adaptivefetch.ModePessimistic)

	var starts atomic.Int32

	firstStarted := make(chan struct{}, 2)
	release := make(chan struct{})

	server.fetchSubtreeDataForBlockFn = func(_ context.Context, _ *model.Block, _, _ string) (map[string]struct{}, map[chainhash.Hash]map[fileformat.FileType]struct{}, error) {
		starts.Add(1)
		firstStarted <- struct{}{}
		<-release

		return nil, map[chainhash.Hash]map[fileformat.FileType]struct{}{}, nil
	}

	blocks := testhelpers.CreateTestBlockChain(t, 3)

	// Each block declares more than the whole budget, so each clamps to the whole budget
	// and only one can be admitted at a time.
	blocks[1].SizeInBytes = 10 * budget
	blocks[2].SizeInBytes = 10 * budget

	workQueue := make(chan workItem, 2)
	resultQueue := make(chan resultItem, 2)
	workQueue <- workItem{block: blocks[1], index: 0}
	workQueue <- workItem{block: blocks[2], index: 1}
	close(workQueue)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	workerErrs := make(chan error, 2)

	var wg sync.WaitGroup

	for i := 0; i < 2; i++ {
		workerID := i

		wg.Add(1)

		go func() {
			defer wg.Done()

			workerErrs <- server.blockWorker(ctx, workerID, workQueue, resultQueue, "peer", "http://peer/", blocks[1])
		}()
	}

	select {
	case <-firstStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("the first block's prewarm never started")
	}

	time.Sleep(200 * time.Millisecond)
	require.Equal(t, int32(1), starts.Load(),
		"the second block's prewarm must not start while the first holds the whole budget")

	close(release)
	wg.Wait()

	close(workerErrs)

	for err := range workerErrs {
		require.NoError(t, err)
	}

	require.Equal(t, int32(2), starts.Load(), "the second prewarm must run once the first releases")
	require.True(t, server.catchupPrefetchBudget.TryAcquire(budget), "both reservations must have been handed back")
}

func TestBoundSubtreeConcurrencyByBudget(t *testing.T) {
	const (
		budget     = 16 * minCatchupPrefetchWeight
		configured = 32
	)

	tests := []struct {
		name     string
		budget   int64
		block    *model.Block
		expected int
	}{
		{
			name:     "disabled budget leaves the configured concurrency alone",
			budget:   0,
			block:    &model.Block{SizeInBytes: 1 << 40},
			expected: configured,
		},
		{
			name:     "nil block leaves the configured concurrency alone",
			budget:   budget,
			block:    nil,
			expected: configured,
		},
		{
			name:     "undeclared size drops to a single subtree at a time",
			budget:   budget,
			block:    &model.Block{SizeInBytes: 0},
			expected: 1,
		},
		{
			name:     "block below the budget keeps the configured concurrency",
			budget:   budget,
			block:    &model.Block{SizeInBytes: budget - 1},
			expected: configured,
		},
		{
			name:     "block exactly at the budget keeps the configured concurrency",
			budget:   budget,
			block:    &model.Block{SizeInBytes: budget},
			expected: configured,
		},
		{
			name:     "one byte over the budget drops to a single subtree at a time",
			budget:   budget,
			block:    &model.Block{SizeInBytes: budget + 1},
			expected: 1,
		},
		{
			name:     "the largest representable int64 drops to one",
			budget:   budget,
			block:    &model.Block{SizeInBytes: math.MaxInt64},
			expected: 1,
		},
		{
			name:     "the first value the int64 conversion rejects drops to one",
			budget:   budget,
			block:    &model.Block{SizeInBytes: 1 << 63},
			expected: 1,
		},
		{
			name:     "a declared size too large for an int64 also drops to one",
			budget:   budget,
			block:    &model.Block{SizeInBytes: math.MaxUint64},
			expected: 1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			server := &Server{logger: ulogger.TestLogger{}, catchupPrefetchBudgetBytes: tc.budget}
			require.Equal(t, tc.expected, server.boundSubtreeConcurrencyByBudget(configured, tc.block))
		})
	}
}

// TestBoundSubtreeConcurrencyByBudget_SkewedSubtreeSizes pins the counter-example that rules
// out an average-based divisor: a 4 GiB block with 1024 subtrees averages 4 MiB, comfortably
// under a 256 MiB budget, so an average rule would permit the full 32-way concurrency — yet
// if two of those subtrees hold ~2 GiB each, both can be in flight and ~4 GiB is retained.
// The fits/does-not-fit predicate is skew-independent and requires 1.
//
// The skew cannot be measured before the fetch, which is why the predicate has to be
// size-free. /subtree serves bare node hashes with no per-node fee or size, and the receive
// path rebuilds every node with subtree.AddNode(hash, 0, 0) (get_blocks.go), so a freshly
// peer-fetched Subtree.SizeInBytes is 0. /subtree_data is served as a chunked stream with no
// Content-Length, so no final per-subtree size exists before its body has been consumed
// either. A weight source that is populated only for a locally held, already-validated subtree
// cannot bound the peer-supplied path, which is the path that needs bounding.
func TestBoundSubtreeConcurrencyByBudget_SkewedSubtreeSizes(t *testing.T) {
	const (
		budgetBytes = 256 << 20
		configured  = 32
		subtreeQty  = 1024
	)

	subtrees := make([]*chainhash.Hash, subtreeQty)
	for i := range subtrees {
		hash := chainhash.DoubleHashH([]byte(fmt.Sprintf("skewed-subtree-%d", i)))
		subtrees[i] = &hash
	}

	block := &model.Block{
		SizeInBytes: 4 << 30,
		Subtrees:    subtrees,
	}

	require.Less(t, block.SizeInBytes/subtreeQty, uint64(budgetBytes),
		"the fixture must have an average per-subtree size well under the budget, or it does not rule out the average rule")

	server := &Server{catchupPrefetchBudgetBytes: budgetBytes}
	require.Equal(t, 1, server.boundSubtreeConcurrencyByBudget(configured, block),
		"a block larger than the budget must parse its subtrees one at a time, whatever the average says")
}

// TestBoundSubtreeConcurrencyByBudget_UndeclaredSizeIsNotExempt pins the shape a peer gets for
// free: declaring no size at all. Exempting it would make "no declaration" the cheapest way to
// claim the full configured subtree fan-out while promising nothing, so an undeclared size is
// treated as the least trustworthy value rather than the most.
func TestBoundSubtreeConcurrencyByBudget_UndeclaredSizeIsNotExempt(t *testing.T) {
	const (
		budgetBytes = 256 << 20
		configured  = 32
		subtreeQty  = 128
	)

	subtrees := make([]*chainhash.Hash, subtreeQty)
	for i := range subtrees {
		hash := chainhash.DoubleHashH([]byte(fmt.Sprintf("undeclared-subtree-%d", i)))
		subtrees[i] = &hash
	}

	block := &model.Block{
		SizeInBytes: 0,
		Subtrees:    subtrees,
	}

	server := &Server{logger: ulogger.TestLogger{}, catchupPrefetchBudgetBytes: budgetBytes}
	require.Equal(t, 1, server.boundSubtreeConcurrencyByBudget(configured, block),
		"a block that declares no size must parse its subtrees one at a time")
}

// TestBoundSubtreeConcurrencyByBudget_CounterBranches pins which counter each clamping branch
// increments. The undeclared-size counter is the attack signal, so it must never be muddied by
// ordinary oversized blocks, and a declaration too large to represent is oversized — it exceeds
// every positive budget — rather than a category of its own.
func TestBoundSubtreeConcurrencyByBudget_CounterBranches(t *testing.T) {
	const (
		budgetBytes = 256 << 20
		configured  = 32
	)

	initPrometheusMetrics()

	server := &Server{logger: ulogger.TestLogger{}, catchupPrefetchBudgetBytes: budgetBytes}

	tests := []struct {
		name                string
		block               *model.Block
		expectOversized     float64
		expectUndeclared    float64
		expectedConcurrency int
	}{
		{
			name:                "undeclared size counts as undeclared only",
			block:               &model.Block{SizeInBytes: 0},
			expectUndeclared:    1,
			expectedConcurrency: 1,
		},
		{
			name:                "over budget counts as oversized only",
			block:               &model.Block{SizeInBytes: budgetBytes + 1},
			expectOversized:     1,
			expectedConcurrency: 1,
		},
		{
			name:                "a size too large to represent counts as oversized only",
			block:               &model.Block{SizeInBytes: math.MaxUint64},
			expectOversized:     1,
			expectedConcurrency: 1,
		},
		{
			name:                "a fitting block counts nothing",
			block:               &model.Block{SizeInBytes: budgetBytes - 1},
			expectedConcurrency: configured,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			oversizedBefore := testutil.ToFloat64(prometheusCatchupPrefetchOversizedBlocks)
			undeclaredBefore := testutil.ToFloat64(prometheusCatchupPrefetchUndeclaredSizeBlocks)

			require.Equal(t, tc.expectedConcurrency, server.boundSubtreeConcurrencyByBudget(configured, tc.block))

			require.Equal(t, tc.expectOversized,
				testutil.ToFloat64(prometheusCatchupPrefetchOversizedBlocks)-oversizedBefore)
			require.Equal(t, tc.expectUndeclared,
				testutil.ToFloat64(prometheusCatchupPrefetchUndeclaredSizeBlocks)-undeclaredBefore)
		})
	}
}

// withNilCatchupPrefetchCollectors sets the three catch-up prefetch counters to nil for the
// duration of one test and restores them afterwards, so a test can assert what happens on a
// server built before initPrometheusMetrics has ever run. Merely NOT calling
// initPrometheusMetrics is not enough: it is a package-level sync.Once and any earlier test in
// the binary may already have fired it, which would make the arrangement silently vacuous.
//
// Safe because this package adds no t.Parallel() anywhere, so Go runs its tests one at a time,
// and these three globals are read from exactly two functions — acquireCatchupPrefetch and
// boundSubtreeConcurrencyByBudget — which the caller below drives synchronously on the test
// goroutine. The only way a concurrent read could reach them during the swap is a catch-up
// goroutine leaked by an earlier test, which is a defect in that test rather than a hazard
// this helper can design around.
func withNilCatchupPrefetchCollectors(t *testing.T) {
	t.Helper()

	parked := prometheusCatchupPrefetchBudgetParked
	oversized := prometheusCatchupPrefetchOversizedBlocks
	undeclared := prometheusCatchupPrefetchUndeclaredSizeBlocks

	t.Cleanup(func() {
		prometheusCatchupPrefetchBudgetParked = parked
		prometheusCatchupPrefetchOversizedBlocks = oversized
		prometheusCatchupPrefetchUndeclaredSizeBlocks = undeclared
	})

	prometheusCatchupPrefetchBudgetParked = nil
	prometheusCatchupPrefetchOversizedBlocks = nil
	prometheusCatchupPrefetchUndeclaredSizeBlocks = nil
}

// TestCatchupPrefetchMetrics_NilCollectorsDoNotPanic drives every site that increments one of
// the new counters with that counter actually set to nil, which is the state of a server built
// before initPrometheusMetrics has run — the bare &Server{...} shape most of this package's
// tests use. Remove any one of the nil guards and the matching subtest panics.
//
// The logger is covered on the clamp branches only, where it is genuinely nil-guarded. The
// budget-park log is not guarded and never was: that path only runs when a budget semaphore
// exists, which New() only ever builds alongside a logger.
func TestCatchupPrefetchMetrics_NilCollectorsDoNotPanic(t *testing.T) {
	withNilCatchupPrefetchCollectors(t)

	require.Nil(t, prometheusCatchupPrefetchBudgetParked, "the arrangement must really be nil, or this test proves nothing")
	require.Nil(t, prometheusCatchupPrefetchOversizedBlocks)
	require.Nil(t, prometheusCatchupPrefetchUndeclaredSizeBlocks)

	t.Run("clamp branches with a nil logger too", func(t *testing.T) {
		const budgetBytes = 256 << 20

		server := &Server{catchupPrefetchBudgetBytes: budgetBytes}
		require.Nil(t, server.logger)

		require.NotPanics(t, func() {
			require.Equal(t, 1, server.boundSubtreeConcurrencyByBudget(32, &model.Block{SizeInBytes: 0}))
			require.Equal(t, 1, server.boundSubtreeConcurrencyByBudget(32, &model.Block{SizeInBytes: math.MaxUint64}))
			require.Equal(t, 1, server.boundSubtreeConcurrencyByBudget(32, &model.Block{SizeInBytes: budgetBytes + 1}))
		})
	})

	t.Run("budget park", func(t *testing.T) {
		const budget = int64(minCatchupPrefetchWeight)

		server := &Server{
			logger:                     ulogger.TestLogger{},
			catchupPrefetchBudgetBytes: budget,
			catchupPrefetchBudget:      semaphore.NewWeighted(budget),
		}

		// Hold the whole capacity, so the next acquire misses the TryAcquire fast path and
		// takes the park branch that logs and counts.
		require.True(t, server.catchupPrefetchBudget.TryAcquire(budget))

		// Alive on entry — acquireCatchupPrefetch returns early on an already-cancelled
		// context, before it can reach the park — and short enough that the blocking
		// Acquire below it gives up promptly.
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()

		require.NotPanics(t, func() {
			weight, err := server.acquireCatchupPrefetch(ctx, &model.Block{SizeInBytes: 1})
			require.Error(t, err, "the park must end in the context expiring, not in a reservation")
			require.Zero(t, weight)
		})
	})
}

// TestFetchSubtreeDataForBlock_OversizedBlockAppliesToAnyCaller documents the deliberate
// scope of the oversized-block rule rather than leaving it implicit: it is applied inside
// fetchSubtreeDataForBlock, so it reaches RevalidateBlock (Server.go calls that function
// directly) as well as the catch-up pipeline. Unlike the semaphore, the rule never makes an
// operator operation WAIT on catch-up — it only lowers that call's own parallelism.
func TestFetchSubtreeDataForBlock_OversizedBlockAppliesToAnyCaller(t *testing.T) {
	const (
		budget      = 16 * minCatchupPrefetchWeight
		concurrency = 4
	)

	baseURL := "http://oversized-peer:8080"
	peerID := "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ"

	txs := transactions.CreateTestTransactionChainWithCount(t, 16)

	fixtures := []fetchSubtreeFixture{
		distinctFetchSubtree(t, txs, 1),
		distinctFetchSubtree(t, txs, 4),
		distinctFetchSubtree(t, txs, 7),
		distinctFetchSubtree(t, txs, 10),
	}

	subtreeHashes := make([]*chainhash.Hash, 0, len(fixtures))
	for _, f := range fixtures {
		subtreeHashes = append(subtreeHashes, f.hash)
	}

	// maxObservedConcurrency drives one fetchSubtreeDataForBlock call and reports the
	// highest number of per-subtree fetches that were ever in flight together, measured in
	// the /subtree responder each of those goroutines has to pass through.
	maxObservedConcurrency := func(t *testing.T, budgetBytes int64, sizeInBytes uint64) int32 {
		t.Helper()

		tSettings := test.CreateBaseTestSettings(t)
		tSettings.BlockValidation.SubtreeFetchConcurrency = concurrency

		server := &Server{
			logger:       ulogger.TestLogger{},
			subtreeStore: memory.New(),
			settings:     tSettings,
			stats:        gocore.NewStat("test-oversized"),
		}

		if budgetBytes > 0 {
			server.catchupPrefetchBudgetBytes = budgetBytes
			server.catchupPrefetchBudget = semaphore.NewWeighted(budgetBytes)
		}

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		var inFlight, maxInFlight atomic.Int32

		for _, f := range fixtures {
			fixture := f

			httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree/%s", baseURL, fixture.hash.String()),
				func(_ *http.Request) (*http.Response, error) {
					current := inFlight.Add(1)

					for {
						previous := maxInFlight.Load()
						if current <= previous || maxInFlight.CompareAndSwap(previous, current) {
							break
						}
					}

					// Long enough that genuinely concurrent goroutines overlap here.
					time.Sleep(50 * time.Millisecond)
					inFlight.Add(-1)

					return httpmock.NewBytesResponse(200, fixture.nodeBytes), nil
				})

			httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree_data/%s", baseURL, fixture.hash.String()),
				httpmock.NewBytesResponder(200, fixture.dataBytes))
		}

		block := &model.Block{
			Height:      1,
			SizeInBytes: sizeInBytes,
			Subtrees:    subtreeHashes,
		}

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		_, _, err := server.fetchSubtreeDataForBlock(ctx, block, peerID, baseURL)
		require.NoError(t, err)

		return maxInFlight.Load()
	}

	t.Run("block within the budget keeps its configured concurrency", func(t *testing.T) {
		require.Greater(t, maxObservedConcurrency(t, budget, budget-1), int32(1),
			"a fitting block must still prewarm its subtrees in parallel")
	})

	t.Run("oversized block prewarms one subtree at a time", func(t *testing.T) {
		require.Equal(t, int32(1), maxObservedConcurrency(t, budget, budget+1),
			"a block larger than the budget must never have two subtree_data payloads in flight")
	})

	t.Run("disabled budget leaves every caller unchanged", func(t *testing.T) {
		require.Greater(t, maxObservedConcurrency(t, 0, 1<<40), int32(1),
			"blockvalidation_catchup_prefetch_budget_bytes=0 must disable the subtree-concurrency rule for every caller")
	})
}

// TestFetchAndStoreSubtreeData_ExtendedFormatExceedsDeclaredSize pins the §2.6 gap: the
// reservation weight is the peer's DECLARED block size, but subtree_data may carry extended
// transactions. Tx.ReadFrom auto-detects the extended marker and the only check
// serializeFromReader applies is the txid, which is computed over the STANDARD bytes — so an
// extended payload is accepted, stored, and served onward, while being strictly larger than
// the declared size by every input's previous locking script.
//
// The fixture uses WELL-FORMED transactions only. This documents format expansion, not the
// malformed-parser allocation issues tracked elsewhere.
func TestFetchAndStoreSubtreeData_ExtendedFormatExceedsDeclaredSize(t *testing.T) {
	baseURL := "http://extended-peer:8080"
	peerID := "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ"

	txs := transactions.CreateTestTransactionChainWithCount(t, 5)

	subtree, err := subtreepkg.NewIncompleteTreeByLeafCount(4)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())

	// A previous locking script far larger than anything in the chain fixture, so the
	// expansion is unambiguous rather than marginal.
	previousScript := bscript.NewFromBytes(bytes.Repeat([]byte{0x51}, 4096))

	// declaredSize is what an honest peer would put in the block header's size field: the
	// sum of the STANDARD serialization of every transaction in the block.
	declaredSize := uint64(len(txs[0].Bytes()))

	extendedBody := make([]byte, 0, 3*8192)

	for i, tx := range txs[1:4] {
		require.NoError(t, subtree.AddNode(*tx.TxIDChainHash(), uint64(i+1), uint64(i+11))) //nolint:gosec

		for _, input := range tx.Inputs {
			input.PreviousTxScript = previousScript
			input.PreviousTxSatoshis = 100_000
		}

		require.True(t, tx.IsExtended(), "the fixture must actually be in extended format")

		// The txid is DoubleHashH over the STANDARD bytes, so attaching the previous
		// output data above cannot have changed the hash added to the subtree.
		declaredSize += uint64(len(tx.Bytes()))
		extendedBody = append(extendedBody, tx.ExtendedBytes()...)
	}

	subtreeHash := subtree.RootHash()

	require.Greater(t, uint64(len(extendedBody)), declaredSize,
		"the fixture must expand beyond the declared block size, or it does not exercise the gap")

	server := &Server{
		logger:       ulogger.TestLogger{},
		subtreeStore: memory.New(),
		settings:     test.CreateBaseTestSettings(t),
	}

	httpmock.ActivateNonDefault(util.HTTPClient())
	defer httpmock.DeactivateAndReset()

	httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree_data/%s", baseURL, subtreeHash.String()),
		httpmock.NewBytesResponder(200, extendedBody))

	block := &model.Block{Height: 100, SizeInBytes: declaredSize}
	ctx := context.Background()

	freshness := newSubtreeFreshness()

	// (a) The parser does not distinguish the formats: the over-declared payload is
	// accepted and stored.
	require.NoError(t, server.fetchAndStoreSubtreeData(ctx, block, subtreeHash, subtree, peerID, baseURL, false, freshness))

	stored, err := server.subtreeStore.Get(ctx, subtreeHash[:], fileformat.FileTypeSubtreeData)
	require.NoError(t, err)
	require.Equal(t, extendedBody, stored,
		"the store must round-trip the extended bytes, which is how a format-preserving node carries them onward")

	// (b) The bytes pulled off the wire — the whole body, which is what the fetch reads —
	// exceed the size the budget reservation was sized from.
	require.Greater(t, uint64(len(stored)), block.SizeInBytes,
		"the payload for a single subtree already exceeds the whole block's declared size")
}

// ---------------------------------------------------------------------------------------
// Streaming the stored subtree_data instead of a second in-memory Serialize() copy
// ---------------------------------------------------------------------------------------

// stubSetFromReaderStore fails SetFromReader after consuming readBytes bytes of the reader.
// It implements the two methods fetchAndStoreSubtreeData actually calls; the embedded
// blob.Store is left nil deliberately, so any other method would fail loudly rather than
// silently exercise a real store. Nothing is constructed that needs closing, which keeps the
// goroutine-leak check honest.
type stubSetFromReaderStore struct {
	blob.Store

	readBytes int64
	err       error

	calls     atomic.Int32
	bytesRead atomic.Int64
}

func (s *stubSetFromReaderStore) Exists(_ context.Context, _ []byte, _ fileformat.FileType,
	_ ...options.FileOption) (bool, error) {
	return false, nil
}

func (s *stubSetFromReaderStore) SetFromReader(_ context.Context, _ []byte, _ fileformat.FileType,
	reader io.ReadCloser, _ ...options.FileOption) error {
	s.calls.Add(1)

	if s.readBytes > 0 {
		n, _ := io.CopyN(io.Discard, reader, s.readBytes)
		s.bytesRead.Store(n)
	}

	return s.err
}

// newStreamingSubtreeDataFixture builds a subtree, its serialized subtree_data body and the
// hash the two are served under.
func newStreamingSubtreeDataFixture(t *testing.T) (*subtreepkg.Subtree, *subtreepkg.Data, []byte) {
	t.Helper()

	txs := transactions.CreateTestTransactionChainWithCount(t, 5)

	subtree, err := subtreepkg.NewIncompleteTreeByLeafCount(4)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())
	require.NoError(t, subtree.AddNode(*txs[1].TxIDChainHash(), 1, 11))
	require.NoError(t, subtree.AddNode(*txs[2].TxIDChainHash(), 2, 12))
	require.NoError(t, subtree.AddNode(*txs[3].TxIDChainHash(), 3, 13))

	data := subtreepkg.NewSubtreeData(subtree)
	require.NoError(t, data.AddTx(txs[0], 0))
	require.NoError(t, data.AddTx(txs[1], 1))
	require.NoError(t, data.AddTx(txs[2], 2))
	require.NoError(t, data.AddTx(txs[3], 3))

	body, err := data.Serialize()
	require.NoError(t, err)
	require.NotEmpty(t, body)

	return subtree, data, body
}

// TestFetchAndStoreSubtreeData_StoredBytesMatchSerialize is the equivalence assertion for
// replacing Serialize()+Set with WriteTransactionsToWriter over a pipe into SetFromReader:
// the stored blob must be byte-for-byte what Serialize() would have produced.
func TestFetchAndStoreSubtreeData_StoredBytesMatchSerialize(t *testing.T) {
	baseURL := "http://streaming-peer:8080"
	peerID := "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ"

	subtree, data, body := newStreamingSubtreeDataFixture(t)
	subtreeHash := subtree.RootHash()

	// Closed on cleanup: the memory store owns a TTL cleaner goroutine, and this test is
	// also run under goleak by TestFetchAndStoreSubtreeData_NoGoroutineLeak.
	store := memory.New()
	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

	server := &Server{
		logger:       ulogger.TestLogger{},
		subtreeStore: store,
		settings:     test.CreateBaseTestSettings(t),
	}

	httpmock.ActivateNonDefault(util.HTTPClient())
	defer httpmock.DeactivateAndReset()

	httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree_data/%s", baseURL, subtreeHash.String()),
		httpmock.NewBytesResponder(200, body))

	ctx := context.Background()
	freshness := newSubtreeFreshness()

	require.NoError(t, server.fetchAndStoreSubtreeData(ctx, &model.Block{Height: 100}, subtreeHash, subtree,
		peerID, baseURL, false, freshness))

	stored, err := server.subtreeStore.Get(ctx, subtreeHash[:], fileformat.FileTypeSubtreeData)
	require.NoError(t, err)

	expected, err := data.Serialize()
	require.NoError(t, err)
	require.Equal(t, expected, stored, "the streamed write must produce exactly the bytes Serialize() would have")

	require.Contains(t, freshness.snapshot()[*subtreeHash], fileformat.FileTypeSubtreeData,
		"a successful streamed write must still mark the blob fresh")
}

// runStoreFailureScenario drives fetchAndStoreSubtreeData against a store that fails after
// consuming readBytes bytes, and asserts the three things the pipe rewrite must preserve:
// the store's error is returned, the blob is never marked fresh, and the producer goroutine
// was joined before the function returned (pr.Close() then <-done).
func runStoreFailureScenario(t *testing.T, readBytes int64) {
	t.Helper()

	baseURL := "http://failing-store-peer:8080"
	peerID := "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ"

	subtree, _, body := newStreamingSubtreeDataFixture(t)
	subtreeHash := subtree.RootHash()

	require.Greater(t, int64(len(body)), readBytes,
		"the fixture body must outlast the partial read, or the producer is never left parked")

	store := &stubSetFromReaderStore{
		readBytes: readBytes,
		err:       errors.NewStorageError("injected store failure"),
	}

	server := &Server{
		logger:       ulogger.TestLogger{},
		subtreeStore: store,
		settings:     test.CreateBaseTestSettings(t),
	}

	httpmock.ActivateNonDefault(util.HTTPClient())
	defer httpmock.DeactivateAndReset()

	httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree_data/%s", baseURL, subtreeHash.String()),
		httpmock.NewBytesResponder(200, body))

	ctx := context.Background()
	freshness := newSubtreeFreshness()

	err := server.fetchAndStoreSubtreeData(ctx, &model.Block{Height: 100}, subtreeHash, subtree,
		peerID, baseURL, false, freshness)
	require.Error(t, err)
	require.Contains(t, err.Error(), "injected store failure")
	require.True(t, errors.Is(err, errors.ErrStorageError),
		"a store-side failure must stay a StorageError, whatever the producer reported once the pipe was closed")

	require.Equal(t, int32(1), store.calls.Load())
	require.Equal(t, readBytes, store.bytesRead.Load())

	require.Empty(t, freshness.snapshot(),
		"a failed write must never mark the subtree_data blob fresh")
}

// TestFetchAndStoreSubtreeData_StoreReturnsBeforeReading covers the worst case for the pipe:
// the store errors WITHOUT reading a byte, so the producer is parked in its first flush and
// only pr.Close() can release it. Reversing pr.Close() and <-done deadlocks this test.
func TestFetchAndStoreSubtreeData_StoreReturnsBeforeReading(t *testing.T) {
	runStoreFailureScenario(t, 0)
}

// TestFetchAndStoreSubtreeData_StoreFailsPartwayThrough is the same shape with the store
// erroring mid-stream, leaving the producer parked with bytes still unconsumed.
func TestFetchAndStoreSubtreeData_StoreFailsPartwayThrough(t *testing.T) {
	runStoreFailureScenario(t, 32)
}

// TestFetchAndStoreSubtreeData_NoGoroutineLeak proves the producer goroutine terminates on
// every path. -race does not prove goroutine termination; goleak plus the structural <-done
// join does.
func TestFetchAndStoreSubtreeData_NoGoroutineLeak(t *testing.T) {
	ignoreExisting := goleak.IgnoreCurrent()

	defer goleak.VerifyNone(t,
		ignoreExisting,
		// gocore's init-time goroutine has no exit path; it is matched by name rather than
		// by top frame, whose frame is time.Sleep.
		goleak.IgnoreAnyFunction("github.com/ordishs/gocore.init.0.func1"),
	)

	t.Run("store returns before reading", func(t *testing.T) { runStoreFailureScenario(t, 0) })
	t.Run("store fails partway through", func(t *testing.T) { runStoreFailureScenario(t, 32) })
	t.Run("successful write", func(t *testing.T) { TestFetchAndStoreSubtreeData_StoredBytesMatchSerialize(t) })
}

// twoVerbWrap reproduces the error shape Data.WriteTransactionsToWriter produces when a write
// fails: it wraps a sentinel AND the underlying cause in one error, so errors.Is matches both.
// go-subtree builds it with two %w verbs in one fmt.Errorf; that call is forbidden here, and
// Unwrap() []error is the same thing the two-verb form compiles down to, so errors.Is traverses
// it identically. Constructing it directly also keeps the test honest about what it is pinning:
// an error that satisfies two sentinels at once, whatever produced it.
type twoVerbWrap struct {
	sentinel error
	index    int
	cause    error
}

func newTwoVerbWrap(sentinel error, index int, cause error) error {
	return &twoVerbWrap{sentinel: sentinel, index: index, cause: cause}
}

func (e *twoVerbWrap) Error() string {
	return e.sentinel.Error() + " at index " + strconv.Itoa(e.index) + ": " + e.cause.Error()
}

func (e *twoVerbWrap) Unwrap() []error { return []error{e.sentinel, e.cause} }

// TestSubtreeDataWriteFailure_Classification pins the check order, which is not
// interchangeable. Data.WriteTransactionsToWriter wraps a writer failure with two %w verbs, so
// an error raised because the store aborted and fetchAndStoreSubtreeData then closed the read
// side satisfies errors.Is for BOTH ErrTransactionWrite and io.ErrClosedPipe. Matching the
// producer sentinel first would charge an innocent peer for our own storage failure, and a
// peer-attributable error is what drives alternative-peer failover and the peer-failure charge.
func TestSubtreeDataWriteFailure_Classification(t *testing.T) {
	subtreeHash := chainhash.DoubleHashH([]byte("write-failure-classification"))
	peerID := "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ"
	baseURL := "http://classification-peer:8080"

	storeErr := errors.NewStorageError("injected store failure")

	tests := []struct {
		name        string
		writeErr    error
		storeErr    error
		expectNil   bool
		expectLocal bool
	}{
		{
			name:      "no failure at all",
			expectNil: true,
		},
		{
			name:        "store error alone stays local",
			storeErr:    storeErr,
			expectLocal: true,
		},
		{
			name:        "a bare closed pipe alongside a store error stays local",
			writeErr:    io.ErrClosedPipe,
			storeErr:    storeErr,
			expectLocal: true,
		},
		{
			name:        "a producer error whose cause is our own closed pipe stays local",
			writeErr:    newTwoVerbWrap(subtreepkg.ErrTransactionWrite, 3, io.ErrClosedPipe),
			storeErr:    storeErr,
			expectLocal: true,
		},
		{
			// The store reported success without draining the pipe, so the producer's own
			// Write came back with our pr.Close(). Nothing here is the peer's doing, and a
			// silently-nil verdict would store a truncated blob as if it were complete.
			name:        "a wrapped closed pipe with no store error stays local",
			writeErr:    newTwoVerbWrap(subtreepkg.ErrTransactionWrite, 2, io.ErrClosedPipe),
			expectLocal: true,
		},
		{
			// The store succeeded, so only the producer failed: the body the peer served
			// parsed but cannot be re-serialized. It must stay peer-attributable rather than
			// be accepted merely because storeErr is nil.
			name:        "a genuine producer error with no store error stays the peer's",
			writeErr:    subtreepkg.ErrTransactionNil,
			expectLocal: false,
		},
		{
			name:        "a nil transaction is the peer's unusable body",
			writeErr:    subtreepkg.ErrTransactionNil,
			storeErr:    storeErr,
			expectLocal: false,
		},
		{
			name:        "a producer write failure over a non-pipe cause is the peer's",
			writeErr:    newTwoVerbWrap(subtreepkg.ErrTransactionWrite, 1, io.ErrShortWrite),
			storeErr:    storeErr,
			expectLocal: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := subtreeDataWriteFailure(peerID, baseURL, &subtreeHash, tc.writeErr, tc.storeErr)

			if tc.expectNil {
				require.NoError(t, err)
				return
			}

			require.Error(t, err)
			require.Equal(t, tc.expectLocal, errors.IsLocalError(err))

			if tc.expectLocal {
				require.True(t, errors.Is(err, errors.ErrStorageError))
				return
			}

			require.True(t, errors.Is(err, errors.ErrNetworkInvalidResponse))
			require.Contains(t, err.Error(), peerID, "a peer-attributable error must name the peer")
		})
	}
}

// TestFetchAndStoreSubtreeData_StoreAbortMidStreamStaysLocal is the end-to-end form of the
// classification's critical row. The body is larger than the pooled 64 KiB write buffer, so the
// producer is genuinely parked inside a Write within SerializeTo rather than only in the final
// Flush, and the store fails without reading a byte. The producer therefore reports a wrapped
// io.ErrClosedPipe raised by our own pr.Close(), and the peer must not be charged for it.
func TestFetchAndStoreSubtreeData_StoreAbortMidStreamStaysLocal(t *testing.T) {
	baseURL := "http://aborting-store-peer:8080"
	peerID := "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ"

	subtree, body := newLargeStreamingSubtreeDataFixture(t)
	subtreeHash := subtree.RootHash()

	require.Greater(t, len(body), 64*1024,
		"the body must exceed the pooled write buffer, or the producer never blocks inside a Write")

	store := &stubSetFromReaderStore{
		readBytes: 0,
		err:       errors.NewStorageError("injected store failure"),
	}

	server := &Server{
		logger:       ulogger.TestLogger{},
		subtreeStore: store,
		settings:     test.CreateBaseTestSettings(t),
	}

	httpmock.ActivateNonDefault(util.HTTPClient())
	defer httpmock.DeactivateAndReset()

	httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree_data/%s", baseURL, subtreeHash.String()),
		httpmock.NewBytesResponder(200, body))

	err := server.fetchAndStoreSubtreeData(context.Background(), &model.Block{Height: 100}, subtreeHash,
		subtree, peerID, baseURL, false, newSubtreeFreshness())
	require.Error(t, err)
	require.True(t, errors.IsLocalError(err),
		"our own pipe close must never be reclassified as a peer-supplied unusable body")
	require.NotContains(t, err.Error(), peerID, "a local failure must not name the peer")
}

// newLargeStreamingSubtreeDataFixture builds a subtree whose serialized subtree_data body is
// several times the pooled 64 KiB write buffer, using one large unlocking script per
// transaction. Nothing on this path verifies signatures, only that each transaction hashes to
// the subtree node it sits under.
func newLargeStreamingSubtreeDataFixture(t *testing.T) (*subtreepkg.Subtree, []byte) {
	t.Helper()

	const (
		leafCount   = 4
		scriptBytes = 64 * 1024
	)

	txs := make([]*bt.Tx, 0, leafCount)

	for i := 0; i < leafCount; i++ {
		tx := bt.NewTx()

		previous := chainhash.DoubleHashH([]byte(fmt.Sprintf("large-streaming-fixture-%d", i)))
		unlocking := bscript.Script(bytes.Repeat([]byte{0x51}, scriptBytes))

		input := &bt.Input{
			PreviousTxOutIndex: 0,
			UnlockingScript:    &unlocking,
			SequenceNumber:     0xfffffffe,
		}
		require.NoError(t, input.PreviousTxIDAdd(&previous))

		tx.Inputs = append(tx.Inputs, input)

		locking := bscript.Script([]byte{0x52})
		tx.AddOutput(&bt.Output{Satoshis: 1000, LockingScript: &locking})

		txs = append(txs, tx)
	}

	subtree, err := subtreepkg.NewIncompleteTreeByLeafCount(leafCount)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())

	for i, tx := range txs[1:] {
		require.NoError(t, subtree.AddNode(*tx.TxIDChainHash(), uint64(i+1), uint64(tx.Size()))) //nolint:gosec
	}

	// Index 0 holds the coinbase placeholder, so it carries no transaction: AddTx validates the
	// transaction against the node hash it is filed under, and the placeholder matches none.
	// Data.Serialize skips index 0 under exactly that condition.
	data := subtreepkg.NewSubtreeData(subtree)
	for i, tx := range txs[1:] {
		require.NoError(t, data.AddTx(tx, i+1))
	}

	body, err := data.Serialize()
	require.NoError(t, err)

	return subtree, body
}

// TestBufioWriterPool_SizeAndAbandonedWriterReset pins exactly two things and deliberately
// claims no more than that.
//
//  1. Every writer the pool hands out is the configured 64 KiB, which is the size the streamed
//     store write is sized against.
//  2. Reset is what clears a writer abandoned MID-WRITE. That is the shape
//     fetchAndStoreSubtreeData leaves behind when the store aborts: the producer is parked in a
//     Write, pr.Close() releases it, and the writer goes back to the pool still holding
//     buffered bytes that were never flushed.
//
// What this does NOT prove is that the production deferred Reset(nil)+Put ran. sync.Pool gives
// no identity guarantee, so a later Get cannot be asserted to return the same writer, and
// dropping the production Reset(nil) is a RETENTION defect — a pooled writer keeps a live
// *io.PipeWriter and up to 64 KiB of stale bytes reachable while it sits idle — rather than a
// behavioural one, because the next user calls Reset(dst) before writing and that discards
// both. There is no observable behaviour to assert on there, so no assertion here pretends to.
func TestBufioWriterPool_SizeAndAbandonedWriterReset(t *testing.T) {
	const poolBufferBytes = 64 * 1024

	abandoned := bufioWriterPool.Get().(*bufio.Writer)

	// A destination that fails every write, standing in for the pipe whose read side has been
	// closed: the abandoned writer must be safe to recycle whatever its destination did.
	abandoned.Reset(&failingWriter{})
	require.Equal(t, poolBufferBytes, abandoned.Available(), "the pool must hand out 64 KiB writers")

	_, err := abandoned.Write([]byte("abandoned-payload"))
	require.NoError(t, err, "a short write stays in the buffer and never reaches the destination")
	require.Positive(t, abandoned.Buffered(), "the fixture must leave bytes buffered, or it is not the abandoned case")

	abandoned.Reset(nil)
	require.Zero(t, abandoned.Buffered(), "Reset must drop the unflushed bytes, not carry them into the pool")
	require.Equal(t, poolBufferBytes, abandoned.Available())

	bufioWriterPool.Put(abandoned)

	// Not necessarily the same writer; the assertions below hold either way.
	next := bufioWriterPool.Get().(*bufio.Writer)

	var out bytes.Buffer

	next.Reset(&out)
	require.Equal(t, poolBufferBytes, next.Available())
	require.Zero(t, next.Buffered())

	_, err = next.Write([]byte("next-use"))
	require.NoError(t, err)
	require.NoError(t, next.Flush())
	require.Equal(t, "next-use", out.String(), "a recycled writer must emit only its own bytes")

	next.Reset(nil)
	bufioWriterPool.Put(next)
}

// failingWriter rejects every write, so a bufio.Writer over it can only ever hold its bytes in
// the buffer.
type failingWriter struct{}

func (failingWriter) Write(_ []byte) (int, error) {
	return 0, io.ErrClosedPipe
}

// TestFetchAndStoreSubtreeAndSubtreeData_TruncatedLocalSubtreeIsLocal pins the local exits of the
// alternative-peer walk. A subtree file already on our disk that does not deserialize fails as a
// bare ProcessingError, which is local. Every alternative would hit the same file, so none is
// tried, and the result must not become the External all-peers-failed aggregate, which charges and
// rotates the primary.
func TestFetchAndStoreSubtreeAndSubtreeData_TruncatedLocalSubtreeIsLocal(t *testing.T) {
	ctx := context.Background()
	primaryURL := "http://primary-peer:8000"
	primaryID := "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ"

	subtreeHash := chainhash.HashH([]byte("truncated-local-subtree"))

	store := memory.New()
	require.NoError(t, store.Set(ctx, subtreeHash[:], fileformat.FileTypeSubtreeToCheck, []byte{0x01, 0x02, 0x03}))

	p2pClient := &subtreeAttributionP2PClient{
		peers: []*p2p.PeerInfo{{
			ID:              peer.ID("alternative-peer"),
			DataHubURL:      "http://alternative-peer:8000",
			Height:          1000,
			ReputationScore: 50,
		}},
	}

	server := &Server{
		logger:       ulogger.TestLogger{},
		subtreeStore: store,
		settings:     test.CreateBaseTestSettings(t),
		p2pClient:    p2pClient,
	}

	httpmock.ActivateNonDefault(util.HTTPClient())
	defer httpmock.DeactivateAndReset()

	_, err := server.fetchAndStoreSubtreeAndSubtreeData(ctx, &model.Block{Height: 100}, &subtreeHash, primaryID, primaryURL, nil)
	require.Error(t, err)
	require.False(t, errors.Is(err, errors.ErrExternal), "a local read failure must not become the all-peers-failed aggregate")
	require.True(t, isLocalCatchupFault(err))
	require.Zero(t, httpmock.GetTotalCallCount(), "no peer can fix our own file, so none is asked")

	server.reportCatchupFailureForError(ctx, primaryID, err)
	require.Zero(t, p2pClient.totalCharges(), "our own file must not be charged to any peer")
}

// lookupFailingP2PClient fails the catch-up peer lookup, so nobody but the primary was asked.
type lookupFailingP2PClient struct {
	*subtreeAttributionP2PClient
}

func (c *lookupFailingP2PClient) GetPeersForCatchup(_ context.Context) ([]*p2p.PeerInfo, error) {
	return nil, errors.NewServiceUnavailableError("p2p service unavailable")
}

// TestFetchAndStoreSubtreeAndSubtreeData_EveryPeerAnswersNotFound pins when a block's data counts
// as gone: every peer catch-up asked answered 404. No peer is charged for it unless it was the only one asked. Any other mix
// keeps today's charges and is not called gone.
func TestFetchAndStoreSubtreeAndSubtreeData_EveryPeerAnswersNotFound(t *testing.T) {
	const (
		primaryURL = "http://primary-peer:8000"
		altURL     = "http://alternative-peer:8000"
		alt2URL    = "http://second-alternative:8000"
		primaryID  = "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ"
	)

	altID := peer.ID("alternative-peer")
	alt2ID := peer.ID("second-alternative")
	parent := chainhash.HashH([]byte("data-gone-parent"))
	merkle := chainhash.HashH([]byte("data-gone-merkle"))

	// A real subtree list, so a row can keep it on disk and reach the /subtree_data request.
	list, err := subtreepkg.NewIncompleteTreeByLeafCount(2)
	require.NoError(t, err)
	require.NoError(t, list.AddNode(chainhash.HashH([]byte("data-gone-tx-1")), 1, 10))
	require.NoError(t, list.AddNode(chainhash.HashH([]byte("data-gone-tx-2")), 1, 10))
	listBytes, err := list.Serialize()
	require.NoError(t, err)
	subtreeHash := *list.RootHash()

	block := &model.Block{Header: &model.BlockHeader{HashPrevBlock: &parent, HashMerkleRoot: &merkle}, Height: 417, Subtrees: []*chainhash.Hash{&subtreeHash}}
	blockBytes, err := block.Bytes()
	require.NoError(t, err)

	// The alternative's copy of the same block, listing another subtree, as when the catch-up peer
	// sent a block body with a subtree that does not exist.
	otherSubtree := chainhash.HashH([]byte("data-gone-other-subtree"))
	omittingCopy := &model.Block{Header: block.Header, Height: 417, Subtrees: []*chainhash.Hash{&otherSubtree}}
	omittingBytes, err := omittingCopy.Bytes()
	require.NoError(t, err)

	for _, tc := range []struct {
		name           string
		altStatus      int
		lookupFails    bool
		noAlternatives bool
		cancelAfter404 bool
		// listStored keeps the subtree list on disk, so every peer is asked only for its data.
		listStored bool
		// bypassThen404 has the primary serve an unusable list, then answer 404 to the cache-bypass retry.
		bypassThen404 bool
		// altCopy is the alternative's copy of the block: "" lists the subtree, "omits" lists
		// another, "none" is not served. alt2Copy, when set, adds a second alternative after it.
		altCopy       string
		alt2Copy      string
		wantGone      bool
		wantPeers     int
		wantCharged   []string
		wantUncharged []string
	}{
		{name: "every peer answers 404", altStatus: http.StatusNotFound, wantGone: true, wantPeers: 2, wantUncharged: []string{primaryID, altID.String()}},
		{name: "the only peer answers 404", noAlternatives: true, wantGone: true, wantPeers: 1, wantCharged: []string{primaryID}},
		{name: "one peer fails another way", altStatus: http.StatusInternalServerError, wantCharged: []string{primaryID, altID.String()}},
		{name: "the peer lookup fails", lookupFails: true, wantCharged: []string{primaryID}},
		{name: "our own cancellation after a 404", altStatus: http.StatusInternalServerError, cancelAfter404: true, wantUncharged: []string{primaryID, altID.String()}},
		{name: "every peer answers 404 for the data of a list we hold", listStored: true, wantGone: true, wantPeers: 2, wantUncharged: []string{primaryID, altID.String()}},
		{name: "the cache-bypass retry answers 404", altStatus: http.StatusNotFound, bypassThen404: true, wantGone: true, wantPeers: 2, wantUncharged: []string{primaryID, altID.String()}},
		{name: "one other copy of the block leaves the subtree out", altStatus: http.StatusNotFound, altCopy: "omits", wantUncharged: []string{primaryID, altID.String()}},
		{name: "two other copies of the block leave the subtree out", altStatus: http.StatusNotFound, altCopy: "omits", alt2Copy: "omits", wantCharged: []string{primaryID}, wantUncharged: []string{altID.String(), alt2ID.String()}},
		{name: "one other copy leaves the subtree out and the next lists it", altStatus: http.StatusNotFound, altCopy: "omits", alt2Copy: "lists", wantUncharged: []string{primaryID, altID.String(), alt2ID.String()}},
		{name: "no other peer serves its copy of the block", altStatus: http.StatusNotFound, altCopy: "none", wantCharged: []string{primaryID, altID.String()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := &subtreeAttributionP2PClient{peers: []*p2p.PeerInfo{{
				ID:              altID,
				DataHubURL:      altURL,
				Height:          1000,
				ReputationScore: 50,
			}}}

			if tc.noAlternatives {
				recorder.peers = nil
			}

			if tc.alt2Copy != "" {
				recorder.peers = append(recorder.peers, &p2p.PeerInfo{ID: alt2ID, DataHubURL: alt2URL, Height: 1000, ReputationScore: 40})
			}

			var p2pClient P2PClientI = recorder
			if tc.lookupFails {
				p2pClient = &lookupFailingP2PClient{subtreeAttributionP2PClient: recorder}
			}

			server := &Server{
				logger:           ulogger.TestLogger{},
				subtreeStore:     memory.New(),
				settings:         test.CreateBaseTestSettings(t),
				p2pClient:        p2pClient,
				activeCatchupCtx: &CatchupContext{},
			}

			httpmock.ActivateNonDefault(util.HTTPClient())
			defer httpmock.DeactivateAndReset()

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			if tc.listStored {
				require.NoError(t, server.subtreeStore.Set(ctx, subtreeHash[:], fileformat.FileTypeSubtreeToCheck, listBytes))
				httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree_data/%s", primaryURL, subtreeHash.String()), httpmock.NewStringResponder(http.StatusNotFound, "not found"))
				httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree_data/%s", altURL, subtreeHash.String()), httpmock.NewStringResponder(http.StatusNotFound, "not found"))
			}

			primaryCalls := 0
			httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree/%s", primaryURL, subtreeHash.String()), func(*http.Request) (*http.Response, error) {
				primaryCalls++

				if tc.bypassThen404 && primaryCalls == 1 {
					return httpmock.NewStringResponse(http.StatusOK, ""), nil
				}

				return httpmock.NewStringResponse(http.StatusNotFound, "not found"), nil
			})
			httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree/%s", altURL, subtreeHash.String()), func(*http.Request) (*http.Response, error) {
				if tc.cancelAfter404 {
					cancel() // after the primary's 404: a gone verdict for a sibling subtree ends the fetch
				}

				return httpmock.NewStringResponse(tc.altStatus, "no"), nil
			})

			blockURL := fmt.Sprintf("%s/block/%s", altURL, block.Hash().String())

			var (
				copyFetched     bool
				copyDeadline    time.Time
				copyHasDeadline bool
			)

			// The catch-up peer's own copy always lists the subtree; only another peer's copy can refute it.
			httpmock.RegisterResponder("GET", fmt.Sprintf("%s/block/%s", primaryURL, block.Hash().String()), httpmock.NewBytesResponder(http.StatusOK, blockBytes))

			switch tc.altCopy {
			case "omits":
				httpmock.RegisterResponder("GET", blockURL, httpmock.NewBytesResponder(http.StatusOK, omittingBytes))
			case "none":
				httpmock.RegisterResponder("GET", blockURL, httpmock.NewStringResponder(http.StatusNotFound, "not found"))
			default:
				httpmock.RegisterResponder("GET", blockURL, func(req *http.Request) (*http.Response, error) {
					copyFetched = true
					copyDeadline, copyHasDeadline = req.Context().Deadline()

					return httpmock.NewBytesResponse(http.StatusOK, blockBytes), nil
				})
			}

			if tc.alt2Copy != "" {
				alt2Bytes := blockBytes
				if tc.alt2Copy == "omits" {
					alt2Bytes = omittingBytes
				}

				httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree/%s", alt2URL, subtreeHash.String()), httpmock.NewStringResponder(http.StatusNotFound, "not found"))
				httpmock.RegisterResponder("GET", fmt.Sprintf("%s/block/%s", alt2URL, block.Hash().String()), httpmock.NewBytesResponder(http.StatusOK, alt2Bytes))
			}

			_, err := server.fetchAndStoreSubtreeAndSubtreeData(ctx, block, &subtreeHash, primaryID, primaryURL, nil)
			require.Error(t, err)

			if copyFetched {
				// A copy is fetched under the block-fetch deadline, so a stalling peer cannot hold catch-up.
				require.True(t, copyHasDeadline)
				require.LessOrEqual(t, time.Until(copyDeadline), peerBlockFetchTimeout)
			}

			if !tc.cancelAfter404 {
				require.True(t, errors.Is(err, errors.ErrExternal), "every outcome here is still the all-peers-failed error")
			}

			if tc.bypassThen404 {
				require.Equal(t, 2, primaryCalls, "the unusable list is retried once with the cache bypassed")
			}

			if tc.listStored {
				require.Equal(t, 0, primaryCalls, "a list we hold is not fetched again")
			}

			gone := blockDataGoneFrom(err)
			if !tc.wantGone {
				require.Nil(t, gone)
			} else {
				require.NotNil(t, gone)
				require.Equal(t, *block.Hash(), gone.blockHash)
				require.Equal(t, parent, gone.parentHash)
				require.Equal(t, uint32(417), gone.height)
				require.Equal(t, subtreeHash, gone.subtreeHash)
				require.Equal(t, tc.wantPeers, gone.peers)
				require.Len(t, gone.askedPeers, tc.wantPeers)
				require.Equal(t, primaryID, gone.askedPeers[0])
			}

			failed := server.activeCatchupCtx.failedPeers
			for _, id := range tc.wantCharged {
				require.Contains(t, failed, id)
			}

			for _, id := range tc.wantUncharged {
				require.NotContains(t, failed, id, "a 404 from every peer is pruned data, not a peer fault")
			}
		})
	}
}

// With parallel fetch a subtree can be assigned to a peer above the catch-up peer's height, and the
// alternatives are the other top-height peers. The catch-up peer is asked before the data counts as
// gone, so two higher peers answering 404 cannot stop catch-up while it serves the block.
func TestFetchSubtreeDataForBlock_AsksTheCatchupPeerBeforeDataGone(t *testing.T) {
	const (
		sourceID  = "12D3KooWL1NF6fdTJ9cucEuwvuX8V8KtpJZZnUE4umdLBuK15eUZ"
		sourceURL = "http://catchup-peer:8000"
		highURL1  = "http://high-1:8000"
		highURL2  = "http://high-2:8000"
	)

	high1, high2 := peer.ID("high-1").String(), peer.ID("high-2").String()

	subtrees := newTwoSubtrees(t)
	firstHash, secondHash := subtrees.firstHash, subtrees.secondHash
	parent := chainhash.HashH([]byte("source-peer-parent"))
	merkle := chainhash.HashH([]byte("source-peer-merkle"))

	for _, tc := range []struct {
		name          string
		sourceServes  bool
		storeFails    bool
		wantGonePeers []string
		wantCharged   []string
	}{
		{name: "the catchup peer serves the subtree", sourceServes: true, wantCharged: []string{high1, high2}},
		{name: "the catchup peer answers 404 too", wantGonePeers: []string{high1, high2, sourceID}},
		{name: "storing the catchup peer's subtree fails here", sourceServes: true, storeFails: true, wantCharged: []string{high1, high2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.BlockValidation.CatchupParallelFetchEnabled = true

			var store blob.Store = memory.New()
			if tc.storeFails {
				store = &subtreeListSetFailingStore{Store: store, hash: *secondHash}
			}

			server := &Server{
				logger:       ulogger.TestLogger{},
				subtreeStore: store,
				settings:     tSettings,
				// Both advertise a height the catch-up peer is below. Distinct scores fix the order,
				// so subtree 1 goes to high-1 and high-2 is its only alternative.
				p2pClient: &subtreeAttributionP2PClient{peers: []*p2p.PeerInfo{
					{ID: peer.ID("high-1"), DataHubURL: highURL1, Height: 1000, ReputationScore: 60},
					{ID: peer.ID("high-2"), DataHubURL: highURL2, Height: 1000, ReputationScore: 50},
				}},
				activeCatchupCtx: &CatchupContext{},
			}

			httpmock.ActivateNonDefault(util.HTTPClient())
			defer httpmock.DeactivateAndReset()

			httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree/%s", sourceURL, firstHash.String()), httpmock.NewBytesResponder(http.StatusOK, subtrees.firstNodes))
			httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree_data/%s", sourceURL, firstHash.String()), httpmock.NewBytesResponder(http.StatusOK, subtrees.firstData))

			if tc.sourceServes {
				httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree/%s", sourceURL, secondHash.String()), httpmock.NewBytesResponder(http.StatusOK, subtrees.secondNodes))
				httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree_data/%s", sourceURL, secondHash.String()), httpmock.NewBytesResponder(http.StatusOK, subtrees.secondData))
			} else {
				httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree/%s", sourceURL, secondHash.String()), httpmock.NewStringResponder(http.StatusNotFound, "not found"))
			}

			for _, url := range []string{highURL1, highURL2} {
				httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree/%s", url, secondHash.String()), httpmock.NewStringResponder(http.StatusNotFound, "not found"))
			}

			block := &model.Block{
				Header:   &model.BlockHeader{HashPrevBlock: &parent, HashMerkleRoot: &merkle},
				Height:   100,
				Subtrees: []*chainhash.Hash{firstHash, secondHash},
			}

			// high-1's copy of the block lists the subtree every peer answered 404 for.
			blockBytes, err := block.Bytes()
			require.NoError(t, err)
			httpmock.RegisterResponder("GET", fmt.Sprintf("%s/block/%s", highURL1, block.Hash().String()), httpmock.NewBytesResponder(http.StatusOK, blockBytes))

			contributing, _, err := server.fetchSubtreeDataForBlock(context.Background(), block, sourceID, sourceURL)

			counts := httpmock.GetCallCountInfo()
			require.Equal(t, 1, counts[fmt.Sprintf("GET %s/subtree/%s", highURL1, secondHash.String())], "subtree 1 was assigned to high-1")
			require.Equal(t, 1, counts[fmt.Sprintf("GET %s/subtree/%s", highURL2, secondHash.String())], "high-2 was the alternative")

			failed := server.activeCatchupCtx.failedPeers

			if tc.storeFails {
				require.Error(t, err)
				require.False(t, errors.Is(err, errors.ErrExternal), "our own store failing is not the peers' all-failed error")
				require.Nil(t, blockDataGoneFrom(err))

				for _, id := range tc.wantCharged {
					require.Contains(t, failed, id, "a 404 for data another peer served is the peer's fault")
				}

				return
			}

			if tc.sourceServes {
				require.NoError(t, err)
				require.Contains(t, contributing, sourceID)

				for _, id := range tc.wantCharged {
					require.Contains(t, failed, id, "a 404 for data another peer served is the peer's fault")
				}

				return
			}

			require.Error(t, err)

			gone := blockDataGoneFrom(err)
			require.NotNil(t, gone)
			require.Equal(t, tc.wantGonePeers, gone.askedPeers)
			require.Empty(t, failed, "a 404 from every peer is pruned data, not a peer fault")
		})
	}
}

// subtreeListSetFailingStore fails to store the subtree list for hash, as a failing disk would.
type subtreeListSetFailingStore struct {
	blob.Store
	hash chainhash.Hash
}

func (s *subtreeListSetFailingStore) Set(ctx context.Context, key []byte, fileType fileformat.FileType, value []byte, opts ...options.FileOption) error {
	if fileType == fileformat.FileTypeSubtreeToCheck && chainhash.Hash(key) == s.hash {
		return errors.NewStorageError("subtree store unavailable")
	}

	return s.Store.Set(ctx, key, fileType, value, opts...)
}

// A block whose data is gone from every peer must not cost the blocks before it: they are delivered
// to validation first, and nothing past it is handed out. Any other worker error still ends
// delivery at once, past the gone block too.
func TestOrderedDelivery_GoneBlockWaitsForTheBlocksBeforeIt(t *testing.T) {
	goneErr := errors.NewExternalError("all 2 peer attempts failed to fetch subtree aa")
	goneErr.SetData(blockDataGoneKey, &blockDataGone{blockHash: chainhash.HashH([]byte("gone")), height: 3, peers: 2})
	localErr := errors.NewStorageError("subtree store unavailable")

	tests := []struct {
		name          string
		third, fourth error
		fourthFirst   bool
		wantDelivered int
		wantGone      bool
		wantCutoff    int64
	}{
		{name: "data gone from every peer", third: goneErr, wantDelivered: 2, wantGone: true, wantCutoff: 2},
		{name: "any other failure", third: errors.NewServiceError("peer failed"), wantDelivered: 0, wantCutoff: -1},
		{name: "a local failure past the gone block", third: goneErr, fourth: localErr, wantDelivered: 0, wantCutoff: 2},
		{name: "an earlier gone block reported after a later one", third: goneErr, fourth: goneErr, fourthFirst: true, wantDelivered: 2, wantGone: true, wantCutoff: 2},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			server, _, _, cleanup := setupTestCatchupServer(t)
			defer cleanup()

			blocks := testhelpers.CreateTestBlockChain(t, 5)
			resultQueue := make(chan resultItem, 4)
			validateBlocksChan := make(chan blockForValidation, 4)

			// The third and fourth blocks arrive first, then the two before them.
			third := resultItem{block: blocks[3], index: 2, err: tc.third}
			fourth := resultItem{block: blocks[4], index: 3, err: tc.fourth}
			if tc.fourthFirst {
				third, fourth = fourth, third
			}

			resultQueue <- third
			resultQueue <- fourth
			resultQueue <- resultItem{block: blocks[1], index: 0}
			resultQueue <- resultItem{block: blocks[2], index: 1}

			var size atomic.Int64
			size.Store(4)

			cutoff := newGoneCutoff()

			err := server.orderedDelivery(context.Background(), resultQueue, validateBlocksChan, 4, blocks[4], &size, cutoff)
			require.Error(t, err)
			require.Equal(t, tc.wantGone, blockDataGoneFrom(err) != nil)
			require.Equal(t, errors.Is(tc.fourth, errors.ErrStorageError), errors.Is(err, errors.ErrStorageError), "a local failure must not be hidden by a gone verdict")
			require.Equal(t, tc.wantCutoff, cutoff.index.Load())

			var delivered []*model.Block
			for item := range validateBlocksChan {
				delivered = append(delivered, item.block)
			}

			require.Len(t, delivered, tc.wantDelivered)
			for i, block := range delivered {
				require.Equal(t, blocks[i+1].Hash(), block.Hash(), "delivered in order")
			}
		})
	}
}

// Once a block's data is gone from every peer, blocks past it are not handed to the workers, so a
// run waiting on the blocks before it does not download the rest of the range.
func TestBatchFetchAndDistribute_StopsPastAGoneBlock(t *testing.T) {
	suite := NewCatchupTestSuite(t)
	defer suite.Cleanup()

	blocks := testhelpers.CreateTestBlockChain(t, 5)
	blockHeaders := []*model.BlockHeader{blocks[1].Header, blocks[2].Header, blocks[3].Header, blocks[4].Header}

	httpmock.ActivateNonDefault(util.HTTPClient())
	defer httpmock.DeactivateAndReset()

	var body []byte
	for _, block := range []*model.Block{blocks[4], blocks[3], blocks[2], blocks[1]} {
		blockBytes, err := block.Bytes()
		require.NoError(t, err)
		body = append(body, blockBytes...)
	}
	httpmock.RegisterNoResponder(httpmock.NewBytesResponder(200, body))

	cutoff := newGoneCutoff()
	cutoff.set(1)

	workQueue := make(chan workItem, 4)
	require.NoError(t, suite.Server.batchFetchAndDistribute(context.Background(), blockHeaders, workQueue, "peerA", "http://test-peer", blocks[4], 4, 1, cutoff))
	close(workQueue)

	var indexes []int
	for work := range workQueue {
		indexes = append(indexes, work.index)
	}

	require.Equal(t, []int{0, 1}, indexes)
}
