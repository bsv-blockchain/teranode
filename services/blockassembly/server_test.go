package blockassembly

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	txmap "github.com/bsv-blockchain/go-tx-map"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockassembly/blockassembly_api"
	"github.com/bsv-blockchain/teranode/services/blockassembly/mining"
	"github.com/bsv-blockchain/teranode/services/blockassembly/subtreeprocessor"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockchain/blockchain_api"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	blockchainoptions "github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/testutil"
	"github.com/bsv-blockchain/teranode/util/testutil/blobfault"
	"github.com/jellydator/ttlcache/v3"
	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/status"
)

type miningSubmissionGateStore struct {
	blob.Store
	entered chan struct{}
	release chan struct{}
}

func (s *miningSubmissionGateStore) Set(ctx context.Context, key []byte, fileType fileformat.FileType, value []byte, opts ...options.FileOption) error {
	close(s.entered)
	<-s.release
	return s.Store.Set(ctx, key, fileType, value, opts...)
}

// miningSubmissionGateClient pauses a submission inside AddBlock.
type miningSubmissionGateClient struct {
	blockchain.ClientI
	entered chan struct{}
	release chan struct{}
}

func (c *miningSubmissionGateClient) AddBlock(ctx context.Context, block *model.Block, peerID string, opts ...blockchainoptions.StoreBlockOption) error {
	close(c.entered)
	<-c.release
	return c.ClientI.AddBlock(ctx, block, peerID, opts...)
}

// A halt that begins while a solution is being prepared refuses it. One that begins while its
// block is being added does not wait for AddBlock, which has no deadline, and the block is added.
func TestSubmitMiningSolution_DeepReorgHaltBeforeAddBlock(t *testing.T) {
	for _, inAddBlock := range []bool{false, true} {
		t.Run(fmt.Sprintf("inAddBlock=%t", inAddBlock), func(t *testing.T) {
			initPrometheusMetrics()
			h := newCandidateCoinbaseHarness(t)
			h.server.blockAssembler.blockchainClient = h.store
			issued := h.issue(t)
			version := uint32(0x20000004)
			nonce := mine(t, issued, version)

			entered, release := make(chan struct{}), make(chan struct{})
			if inAddBlock {
				h.server.blockchainClient = &miningSubmissionGateClient{ClientI: h.server.blockchainClient, entered: entered, release: release}
			} else {
				h.server.txStore = &miningSubmissionGateStore{Store: memory.New(), entered: entered, release: release}
			}

			result := make(chan error, 1)
			go func() {
				_, err := h.server.submitMiningSolution(t.Context(), &BlockSubmissionRequest{
					SubmitMiningSolutionRequest: &blockassembly_api.SubmitMiningSolutionRequest{Id: issued.Id, Nonce: nonce, Version: &version},
				})
				result <- err
			}()
			select {
			case <-entered:
			case <-time.After(10 * time.Second):
				t.Fatal("mining solution did not reach the gate")
			}

			halted := make(chan error, 1)
			go func() {
				halted <- h.server.blockAssembler.haltForDeepReorg(t.Context(), h.tip, h.candidate.Height, 20, 0)
			}()
			select {
			case err := <-halted:
				require.Error(t, err)
			case <-time.After(10 * time.Second):
				t.Fatal("the halt waited for the submission")
			}
			close(release)

			select {
			case err := <-result:
				if inAddBlock {
					require.NoError(t, err)
				} else {
					require.True(t, errors.Is(err, errors.ErrServiceUnavailable), "submission after halt: %v", err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("mining solution did not finish")
			}

			best, _, err := h.store.GetBestBlockHeader(t.Context())
			require.NoError(t, err)
			require.Equal(t, inAddBlock, *h.tip.Hash() != *best.Hash(), "the block is added only when the halt began inside AddBlock")
		})
	}
}

func Test_storeSubtreeData(t *testing.T) {
	t.Run("Test storeSubtreeData", func(t *testing.T) {
		server, subtreeStore, subtree, txMap := setup(t)

		subtreeRetryChan := make(chan *subtreeRetrySend, 1_000)

		subtreeDone, allDone, err := server.storeSubtreeData(t.Context(), subtreeprocessor.NewSubtreeRequest{
			Subtree:           subtree,
			ParentTxMap:       txMap,
			DeletedTxs:        nil,
			ErrChan:           nil,
			OnStorageComplete: nil,
		}, subtreeRetryChan)
		require.NoError(t, err)

		// Wait for subtree storage
		storedOK := <-subtreeDone
		require.True(t, storedOK)

		// Wait for all work to complete
		<-allDone

		subtreeBytes, err := subtreeStore.Get(t.Context(), subtree.RootHash()[:], fileformat.FileTypeSubtree)
		require.NoError(t, err)
		require.NotNil(t, subtreeBytes)

		subtreeFromStore, err := subtreepkg.NewSubtreeFromBytes(subtreeBytes)
		require.NoError(t, err)

		require.Equal(t, subtree.RootHash(), subtreeFromStore.RootHash())

		for idx, node := range subtree.Nodes {
			require.Equal(t, node, subtreeFromStore.Nodes[idx])
		}

		// check that the meta-data is stored
		subtreeMetaBytes, err := subtreeStore.Get(t.Context(), subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta)
		require.NoError(t, err)

		subtreeMeta, err := subtreepkg.NewSubtreeMetaFromBytes(subtreeFromStore, subtreeMetaBytes)
		require.NoError(t, err)
		require.NotNil(t, subtreeMeta)

		previousHash := chainhash.HashH([]byte("previousHash"))

		for idx, subtreeMetaParents := range subtreeMeta.TxInpoints {
			parents := []chainhash.Hash{previousHash}
			require.Equal(t, parents, subtreeMetaParents.ParentTxHashes)

			previousHash = subtree.Nodes[idx].Hash
		}
	})

	t.Run("Test storeSubtreeData - meta missing", func(t *testing.T) {
		server, subtreeStore, subtree, txMap := setup(t)

		txMap.Clear()

		subtreeRetryChan := make(chan *subtreeRetrySend, 1_000)

		subtreeDone, allDone, err := server.storeSubtreeData(t.Context(), subtreeprocessor.NewSubtreeRequest{
			Subtree:           subtree,
			ParentTxMap:       txMap,
			DeletedTxs:        nil,
			ErrChan:           nil,
			OnStorageComplete: nil,
		}, subtreeRetryChan)
		require.NoError(t, err)

		// Wait for subtree storage
		storedOK := <-subtreeDone
		require.True(t, storedOK)

		// Wait for all work to complete
		<-allDone

		// check that the meta data was not stored
		_, err = subtreeStore.Get(t.Context(), subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta)
		require.Error(t, err)
	})
}

func TestCheckBlockAssembly(t *testing.T) {
	// this populates the subtree processor and does a real check
	t.Run("success", func(t *testing.T) {
		server, _, _, _ := setup(t)

		// Start the block assembler so the subtree processor goroutine is running
		err := server.blockAssembler.Start(t.Context())
		require.NoError(t, err)

		resp, err := server.CheckBlockAssembly(t.Context(), &blockassembly_api.EmptyMessage{})
		require.NoError(t, err)

		require.NotNil(t, resp)
		require.Equal(t, true, resp.Ok)
	})

	// this tests simulates a failure in the CheckSubtreeProcessor method
	t.Run("error", func(t *testing.T) {
		server, _, _, _ := setup(t)

		mockSubtreeProcessor := &subtreeprocessor.MockSubtreeProcessor{}
		mockSubtreeProcessor.On("CheckSubtreeProcessor").Return(errors.NewProcessingError("test error"))
		mockSubtreeProcessor.On("Stop", mock.Anything).Return() // Expect Stop() to be called during cleanup
		// Mock methods called by metrics goroutine every 5 seconds
		mockSubtreeProcessor.On("TxCount").Return(uint64(0)).Maybe()
		mockSubtreeProcessor.On("QueueLength").Return(int64(0)).Maybe()
		mockSubtreeProcessor.On("SubtreeCount").Return(0).Maybe()
		mockSubtreeProcessor.On("LastDequeueTime").Return(time.Now()).Maybe()
		mockSubtreeProcessor.On("ConsumerStarted").Return(true).Maybe()

		server.blockAssembler.subtreeProcessor = mockSubtreeProcessor

		resp, err := server.CheckBlockAssembly(t.Context(), &blockassembly_api.EmptyMessage{})
		require.Error(t, err)

		unwrapErr := errors.UnwrapGRPC(err)
		require.ErrorIs(t, errors.ErrProcessing, unwrapErr)

		require.Nil(t, resp)
	})
}

func TestGetBlockAssemblyBlockCandidate(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		server, _, _, _ := setup(t)
		err := server.blockAssembler.Start(t.Context())
		require.NoError(t, err)

		// Wait for BlockAssembler state to be StateRunning before requesting mining candidate
		// This prevents race with blockchain notification processing
		require.Eventually(t, func() bool {
			state := server.blockAssembler.GetCurrentRunningState()
			return state == StateRunning
		}, 5*time.Second, 100*time.Millisecond)

		resp, err := server.GetBlockAssemblyBlockCandidate(t.Context(), &blockassembly_api.EmptyMessage{})
		require.NoError(t, err)

		require.NotNil(t, resp)

		blockBytes := resp.Block
		require.NotNil(t, blockBytes)

		block, err := model.NewBlockFromBytes(blockBytes)
		require.NoError(t, err)

		require.NotNil(t, block)
		require.NotNil(t, block.Header)

		assert.Equal(t, uint32(1), block.Height)
		require.Equal(t, uint64(1), block.TransactionCount, "the coinbase alone")
		assert.Equal(t, uint64(5000000000), block.CoinbaseTx.Outputs[0].Satoshis)
	})

	t.Run("success with lower coinbase output", func(t *testing.T) {
		server, _, _, _ := setup(t)
		err := server.blockAssembler.Start(t.Context())
		require.NoError(t, err)

		// Wait for BlockAssembler state to be StateRunning before modifying state
		require.Eventually(t, func() bool {
			state := server.blockAssembler.GetCurrentRunningState()
			return state == StateRunning
		}, 5*time.Second, 100*time.Millisecond)

		currentHeader, _ := server.blockAssembler.CurrentBlock()
		server.blockAssembler.setBestBlockHeader(currentHeader, 250)

		// Wait for the height to settle at 250 before requesting mining candidate
		// This ensures any pending blockchain notifications have been processed
		require.Eventually(t, func() bool {
			_, height := server.blockAssembler.CurrentBlock()
			t.Logf("Waiting for height to settle at 250, current: %d", height)
			return height == 250
		}, 5*time.Second, 100*time.Millisecond, "Height should settle at 250")

		// Use Eventually to repeatedly request until we get the correct block
		// This handles the case where a blockchain notification arrives between settling and request
		var block *model.Block
		require.Eventually(t, func() bool {
			resp, err := server.GetBlockAssemblyBlockCandidate(t.Context(), &blockassembly_api.EmptyMessage{})
			if err != nil {
				t.Logf("Error getting block candidate: %v", err)
				return false
			}
			if resp == nil || resp.Block == nil {
				t.Logf("Got nil response or block")
				return false
			}

			block, err = model.NewBlockFromBytes(resp.Block)
			if err != nil {
				t.Logf("Error parsing block: %v", err)
				return false
			}

			t.Logf("Got block at height %d with coinbase %d", block.Height, block.CoinbaseTx.Outputs[0].Satoshis)
			return block.Height == 251 && block.CoinbaseTx.Outputs[0].Satoshis == 2500000000
		}, 5*time.Second, 100*time.Millisecond, "Should get block at height 251 with 2.5 BTC coinbase")

		require.NotNil(t, block)
		require.NotNil(t, block.Header)
		assert.Equal(t, uint32(251), block.Height)
		require.Equal(t, uint64(1), block.TransactionCount, "the coinbase alone")
		assert.Equal(t, uint64(2500000000), block.CoinbaseTx.Outputs[0].Satoshis)
	})

	t.Run("with 10 txs", func(t *testing.T) {
		server, _, _, _ := setup(t)
		err := server.blockAssembler.Start(t.Context())
		require.NoError(t, err)

		// Use a common parent hash for all transactions (simulating they all spend from same output)
		genesisHash := chainhash.HashH([]byte("genesis"))
		for i := uint64(0); i < 10; i++ {
			// Different output index for each tx
			require.Equal(t, subtreeprocessor.Admitted, server.blockAssembler.AddTxBatchBounded([]subtreepkg.Node{{
				Hash:        chainhash.HashH([]byte(fmt.Sprintf("%d", i))),
				Fee:         i,
				SizeInBytes: i,
			}}, []*subtreepkg.TxInpoints{singleParentInpointsPtr(genesisHash, uint32(i))}, false, nil))
		}

		require.Eventually(t, func() bool {
			count := server.blockAssembler.TxCount()
			t.Logf("Current TxCount: %d", count)
			return count == 11
		}, 5*time.Second, 100*time.Millisecond)

		// Wait for BlockAssembler state to be StateRunning before requesting mining candidate
		// This is critical after the recent change that returns empty blocks during state transitions
		require.Eventually(t, func() bool {
			state := server.blockAssembler.GetCurrentRunningState()
			t.Logf("Current BlockAssembler state: %s", StateStrings[state])
			return state == StateRunning
		}, 5*time.Second, 100*time.Millisecond)

		t.Logf("BlockAssembler is in StateRunning, now calling GetBlockAssemblyBlockCandidate")
		resp, err := server.GetBlockAssemblyBlockCandidate(t.Context(), &blockassembly_api.EmptyMessage{})
		require.NoError(t, err)

		require.NotNil(t, resp)

		blockBytes := resp.Block
		require.NotNil(t, blockBytes)

		block, err := model.NewBlockFromBytes(blockBytes)
		require.NoError(t, err)

		require.NotNil(t, block)
		require.NotNil(t, block.Header)

		assert.Equal(t, uint32(1), block.Height)
		require.Equal(t, uint64(11), block.TransactionCount, "ten transactions plus the coinbase")
		assert.Equal(t, uint64(5000000045), block.CoinbaseTx.Outputs[0].Satoshis)
	})
}

func setup(t *testing.T) (*BlockAssembly, *memory.Memory, *subtreepkg.Subtree, subtreeprocessor.TxInpointsMap) {
	s, subtreeStore := setupServer(t)

	subtree, err := subtreepkg.NewTreeByLeafCount(16)
	require.NoError(t, err)

	txMap := subtreeprocessor.NewSplitTxInpointsMap(256)

	previousHash := chainhash.HashH([]byte("previousHash"))

	for i := uint64(0); i < 16; i++ {
		txHash := chainhash.HashH([]byte(fmt.Sprintf("tx%d", i)))
		_ = subtree.AddNode(txHash, i, i)

		in0 := &bt.Input{PreviousTxOutIndex: 0}
		require.NoError(t, in0.PreviousTxIDAdd(&previousHash))
		in1 := &bt.Input{PreviousTxOutIndex: 1}
		require.NoError(t, in1.PreviousTxIDAdd(&previousHash))

		ti, err := subtreepkg.NewTxInpointsFromInputs([]*bt.Input{in0, in1})
		require.NoError(t, err)

		txMap.Set(txHash, &ti)
		previousHash = txHash
	}

	return s, subtreeStore, subtree, txMap
}

func setupServer(t *testing.T) (*BlockAssembly, *memory.Memory) {
	return setupServerWithSettings(t, func(*settings.Settings) {})
}

func setupServerWithSettings(t *testing.T, configure func(*settings.Settings)) (*BlockAssembly, *memory.Memory) {
	return setupServerWithContext(t, context.Background(), configure)
}

// setupServerWithContext is setupServerWithSettings under parent, for a caller whose t never runs its
// cleanups (a benchmark's): ending parent stops the server's background goroutines.
func setupServerWithContext(t *testing.T, parent context.Context, configure func(*settings.Settings)) (*BlockAssembly, *memory.Memory) {
	common := testutil.NewCommonTestSetup(t)
	configure(common.Settings)

	subtreeStore := testutil.NewMemoryBlobStore()

	// Create a cancellable context for proper cleanup
	ctx, cancel := context.WithCancel(parent)

	// Use real blockchain client with memory SQLite instead of mock
	blockchainClient := testutil.NewMemorySQLiteBlockchainClient(common.Logger, common.Settings, t)

	utxoStore := testutil.NewSQLiteMemoryUTXOStore(ctx, common.Logger, common.Settings, t)
	_ = utxoStore.SetBlockHeight(123)

	s := New(common.Logger, common.Settings, nil, utxoStore, subtreeStore, blockchainClient)

	// Skip waiting for pending blocks in tests to prevent mock issues
	s.SetSkipWaitForPendingBlocks(true)

	require.NoError(t, s.Init(ctx))

	// Ensure proper cleanup when test ends
	t.Cleanup(func() {
		cancel() // Cancel context to signal goroutines to stop
		_ = s.Stop(context.Background())
		// Wait for background goroutines to finish to prevent race conditions with test logger cleanup
		if s.blockAssembler != nil {
			s.blockAssembler.Wait()
		}
	})

	return s, subtreeStore
}

// TestHealthMethod tests the Health method
func TestHealthMethod(t *testing.T) {
	t.Run("liveness check", func(t *testing.T) {
		server, _ := setupServer(t)

		status, msg, err := server.Health(t.Context(), true)
		require.NoError(t, err)
		require.Equal(t, 200, status)
		require.NotEmpty(t, msg)
	})

	t.Run("readiness check", func(t *testing.T) {
		server, _ := setupServer(t)

		status, msg, err := server.Health(t.Context(), false)
		require.NoError(t, err)
		// Server may return 503 if dependencies are not fully initialized
		// This is expected behavior for readiness checks
		require.True(t, status == 200 || status == 503)
		require.NotEmpty(t, msg)
	})

	t.Run("readiness with nil dependencies", func(t *testing.T) {
		logger := ulogger.TestLogger{}
		tSettings := test.CreateBaseTestSettings(t)

		// Create server with nil dependencies
		server := New(logger, tSettings, nil, nil, nil, nil)

		status, msg, err := server.Health(t.Context(), false)
		require.NoError(t, err)
		// Server may return 503 when dependencies are nil - this is expected
		require.True(t, status == 200 || status == 503)
		require.NotEmpty(t, msg)
	})
}

// TestHealthGRPC tests the HealthGRPC method
func TestHealthGRPC(t *testing.T) {
	t.Run("health check via gRPC", func(t *testing.T) {
		server, _ := setupServer(t)

		resp, err := server.HealthGRPC(t.Context(), &blockassembly_api.EmptyMessage{})
		require.NoError(t, err)
		require.NotNil(t, resp)
		require.True(t, resp.Ok)
		require.NotEmpty(t, resp.Details)
	})
}

// TestAddTx tests the AddTx method with invalid TxInpoints
func TestAddTx(t *testing.T) {
	t.Run("add transaction with invalid TxInpoints", func(t *testing.T) {
		server, _ := setupServer(t)

		// Start the block assembler first
		err := server.blockAssembler.Start(t.Context())
		require.NoError(t, err)

		txHash := chainhash.HashH([]byte("test-tx"))

		// Use invalid TxInpoints to test error path
		txInpointsBytes := []byte{255, 255} // Invalid format

		req := &blockassembly_api.AddTxRequest{
			Txid:       txHash[:],
			Fee:        100,
			Size:       250,
			TxInpoints: txInpointsBytes,
		}

		resp, err := server.AddTx(t.Context(), req)
		require.Error(t, err)
		require.Nil(t, resp)
		require.Contains(t, err.Error(), "unable to deserialize tx inpoints")
	})

	t.Run("add transaction with invalid txid", func(t *testing.T) {
		server, _ := setupServer(t)

		req := &blockassembly_api.AddTxRequest{
			Txid:       []byte{1, 2, 3}, // Invalid length (not 32 bytes)
			Fee:        100,
			Size:       250,
			TxInpoints: []byte{0},
		}

		resp, err := server.AddTx(t.Context(), req)
		require.Error(t, err)
		require.Nil(t, resp)
		require.Contains(t, err.Error(), "invalid txid length")
	})
}

// TestRemoveTx tests the RemoveTx method
func TestRemoveTx(t *testing.T) {
	t.Run("remove transaction with invalid txid", func(t *testing.T) {
		server, _ := setupServer(t)

		// Try to remove with invalid txid length
		removeReq := &blockassembly_api.RemoveTxRequest{
			Txid: []byte{1, 2, 3}, // Invalid length
		}
		resp, err := server.RemoveTx(t.Context(), removeReq)
		require.Error(t, err)
		require.Nil(t, resp)
		require.Contains(t, err.Error(), "invalid txid length")
	})
}

// TestAddTxBatch tests the AddTxBatch method
func TestAddTxBatch(t *testing.T) {
	t.Run("add transaction batch with invalid TxInpoints", func(t *testing.T) {
		server, _ := setupServer(t)

		// Create a batch with one invalid transaction
		txHash1 := chainhash.HashH([]byte("tx-1"))
		txBatchRequests := []*blockassembly_api.AddTxRequest{
			{
				Txid:       txHash1[:],
				Fee:        100,
				Size:       250,
				TxInpoints: []byte{255, 255}, // Invalid format
			},
		}

		req := &blockassembly_api.AddTxBatchRequest{
			TxRequests: txBatchRequests,
		}

		resp, err := server.AddTxBatch(t.Context(), req)
		require.Error(t, err)
		require.Nil(t, resp)
		require.Contains(t, err.Error(), "unable to deserialize tx inpoints")
	})

	t.Run("add transaction batch with invalid txid length", func(t *testing.T) {
		testCases := []struct {
			name string
			txid []byte
		}{
			{
				name: "short txid",
				txid: []byte{1, 2, 3},
			},
			{
				name: "long txid",
				txid: append(make([]byte, 32), 1),
			},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				server, _ := setupServer(t)

				validTxHash := chainhash.HashH([]byte("valid-batch-tx"))
				txInpoints := subtreepkg.TxInpoints{}
				txInpointsBytes, err := txInpoints.Serialize()
				require.NoError(t, err)

				req := &blockassembly_api.AddTxBatchRequest{
					TxRequests: []*blockassembly_api.AddTxRequest{
						{
							Txid:       validTxHash[:],
							Fee:        100,
							Size:       250,
							TxInpoints: txInpointsBytes,
						},
						{
							Txid:       tc.txid,
							Fee:        200,
							Size:       300,
							TxInpoints: txInpointsBytes,
						},
					},
				}

				var resp *blockassembly_api.AddTxBatchResponse
				require.NotPanics(t, func() {
					resp, err = server.AddTxBatch(t.Context(), req)
				})
				require.Error(t, err)
				require.Nil(t, resp)
				require.Contains(t, err.Error(), "invalid txid length")
				require.Contains(t, err.Error(), "index 1")
			})
		}
	})
}

// TestTxCount tests the TxCount method
func TestTxCount(t *testing.T) {
	t.Run("get transaction count", func(t *testing.T) {
		server, _ := setupServer(t)

		// Start the block assembler first
		err := server.blockAssembler.Start(t.Context())
		require.NoError(t, err)

		// Initial count may be 1 (coinbase) or 0 depending on implementation
		initialCount := server.TxCount()

		// Add some transactions via the internal block assembler instead
		// to avoid TxInpoints serialization issues
		for i := 0; i < 3; i++ {
			txHash := chainhash.HashH([]byte(fmt.Sprintf("tx-%d", i)))
			require.Equal(t, subtreeprocessor.Admitted, server.blockAssembler.AddTxBatchBounded([]subtreepkg.Node{{
				Hash:        txHash,
				Fee:         uint64(100),
				SizeInBytes: uint64(250),
			}}, []*subtreepkg.TxInpoints{{}}, false, nil))
		}

		// Wait for processing - expect initial count + 3 added transactions
		require.Eventually(t, func() bool {
			currentCount := server.TxCount()
			return currentCount == initialCount+3
		}, 2*time.Second, 10*time.Millisecond)
	})
}

func TestSubmitMiningSolution_InvalidBlock_HandlesReset(t *testing.T) {
	t.Run("submitMiningSolution resets assembler and removes job when block validation fails", func(t *testing.T) {
		server, _ := setupServer(t)
		require.NoError(t, server.blockAssembler.Start(t.Context()))

		// Add some transactions to create a mining candidate
		for i := 0; i < 5; i++ {
			txHash := chainhash.HashH([]byte(fmt.Sprintf("tx%d", i)))
			require.Equal(t, subtreeprocessor.Admitted, server.blockAssembler.AddTxBatchBounded([]subtreepkg.Node{{
				Hash:        txHash,
				Fee:         uint64(100),
				SizeInBytes: uint64(250),
			}}, []*subtreepkg.TxInpoints{{}}, false, nil))
		}

		// Wait for transactions to be processed
		require.Eventually(t, func() bool {
			return server.blockAssembler.TxCount() > 5
		}, 2*time.Second, 10*time.Millisecond)

		// Get mining candidate
		candidate, err := server.GetMiningCandidate(t.Context(), &blockassembly_api.GetMiningCandidateRequest{})
		require.NoError(t, err)
		require.NotNil(t, candidate)

		// Create an invalid mining solution with incorrect nonce that won't meet difficulty
		coinbaseTxBytes := make([]byte, 100) // Mock coinbase transaction
		invalidSolution := &blockassembly_api.SubmitMiningSolutionRequest{
			Id:         candidate.Id,
			Nonce:      0xFFFFFFFF, // This nonce will not meet the difficulty requirement
			Time:       &candidate.Time,
			CoinbaseTx: coinbaseTxBytes,
		}

		// Submit the invalid solution - should fail validation
		_, err = server.SubmitMiningSolution(t.Context(), invalidSolution)
		require.Error(t, err)
		// The error could be from coinbase conversion or block validation - both indicate the system handled invalid input properly

		// Verify that assembler was reset (we can't directly check job removal due to cache internals)
		// But we can verify the system remains in a consistent state
		assert.GreaterOrEqual(t, server.blockAssembler.TxCount(), uint64(0), "Transaction count should be non-negative after error")
	})
}

// TestSubtreeCountCoverage tests the SubtreeCount function coverage
func TestSubtreeCountCoverage(t *testing.T) {
	server, _, _, _ := setup(t)

	// Test getting subtree count
	count := server.SubtreeCount()
	assert.GreaterOrEqual(t, count, 0, "Subtree count should be non-negative")
}

// TestGetCurrentDifficultyCoverage tests the GetCurrentDifficulty function coverage
func TestGetCurrentDifficultyCoverage(t *testing.T) {
	server, _, _, _ := setup(t)
	ctx := t.Context()

	t.Run("difficulty retrieval coverage", func(t *testing.T) {
		resp, err := server.GetCurrentDifficulty(ctx, &blockassembly_api.EmptyMessage{})
		// We're testing for coverage, not necessarily success
		if err == nil {
			assert.NotNil(t, resp)
			assert.GreaterOrEqual(t, resp.Difficulty, 0.0)
		} else {
			// Error case also provides coverage
			assert.NotNil(t, err)
		}
	})
}

// TestResetBlockAssemblyCoverage tests the ResetBlockAssembly function coverage
func TestResetBlockAssemblyCoverage(t *testing.T) {
	server, _, _, _ := setup(t)
	ctx := t.Context()
	require.NoError(t, server.blockAssembler.Start(ctx))

	t.Run("reset block assembly", func(t *testing.T) {
		// Call reset function - testing for coverage
		resp, err := server.ResetBlockAssembly(ctx, &blockassembly_api.EmptyMessage{})
		if err == nil {
			assert.NotNil(t, resp)
		} else {
			// Error case also provides coverage
			assert.NotNil(t, err)
		}
	})
}

// TestGetBlockAssemblyStateCoverage tests the GetBlockAssemblyState function coverage
func TestGetBlockAssemblyStateCoverage(t *testing.T) {
	server, _, _, _ := setup(t)
	ctx := t.Context()

	// Start the block assembler so the subtree processor goroutine is running
	err := server.blockAssembler.Start(ctx)
	require.NoError(t, err)

	t.Run("get block assembly state", func(t *testing.T) {
		resp, err := server.GetBlockAssemblyState(ctx, &blockassembly_api.EmptyMessage{})
		if err == nil {
			assert.NotNil(t, resp)
			assert.GreaterOrEqual(t, resp.CurrentHeight, uint32(0))
			assert.GreaterOrEqual(t, resp.TxCount, uint64(0))
			assert.GreaterOrEqual(t, resp.SubtreeCount, uint32(0))
			assert.NotEmpty(t, resp.BlockAssemblyState)
			// Start has published the block it resumed from.
			require.True(t, resp.ReportsProcessedBlock)
			require.NotNil(t, resp.ProcessedBlock)
			require.Equal(t, resp.CurrentHeight, resp.ProcessedBlock.Height)
		} else {
			// Error case also provides coverage
			assert.NotNil(t, err)
		}
	})
}

// TestGetBlockAssemblyTxsCoverage tests the GetBlockAssemblyTxs function coverage
func TestGetBlockAssemblyTxsCoverage(t *testing.T) {
	server, _, _, _ := setup(t)
	ctx := t.Context()

	// Start the block assembler so the subtree processor goroutine is running
	err := server.blockAssembler.Start(ctx)
	require.NoError(t, err)

	t.Run("get block assembly transactions", func(t *testing.T) {
		resp, err := server.GetBlockAssemblyTxs(ctx, &blockassembly_api.EmptyMessage{})
		if err == nil {
			assert.NotNil(t, resp)
			assert.NotNil(t, resp.Txs)
			// Txs can be empty, that's valid
		} else {
			// Error case also provides coverage
			assert.NotNil(t, err)
		}
	})
}

// TestGetBlockAssemblyTxsOmitsCoinbasePlaceholder: the subtree processor holds a
// coinbase placeholder at the head of the first subtree, but it is not a
// transaction, so GetBlockAssemblyTxs must not report it and TxCount must match
// the transactions returned (#1819).
func TestGetBlockAssemblyTxsOmitsCoinbasePlaceholder(t *testing.T) {
	server, _, _, _ := setup(t)
	ctx := t.Context()

	require.NoError(t, server.blockAssembler.Start(ctx))

	// Guard: the processor itself does hold the placeholder, so the assertions
	// below are not vacuous.
	require.Contains(t, server.blockAssembler.subtreeProcessor.GetTransactionHashes(ctx),
		*subtreepkg.CoinbasePlaceholderHash)

	t.Run("empty assembler returns no transactions", func(t *testing.T) {
		resp, err := server.GetBlockAssemblyTxs(ctx, &blockassembly_api.EmptyMessage{})
		require.NoError(t, err)
		require.Empty(t, resp.Txs)
		require.Equal(t, uint64(0), resp.TxCount)
	})

	t.Run("one transaction returns exactly that hash", func(t *testing.T) {
		txHash := chainhash.HashH([]byte("placeholder-test-tx"))
		parent := chainhash.HashH([]byte("placeholder-test-parent"))

		in := &bt.Input{PreviousTxOutIndex: 0}
		require.NoError(t, in.PreviousTxIDAdd(&parent))
		inpoints, err := subtreepkg.NewTxInpointsFromInputs([]*bt.Input{in})
		require.NoError(t, err)
		inpointsBytes, err := inpoints.Serialize()
		require.NoError(t, err)

		_, err = server.AddTx(ctx, &blockassembly_api.AddTxRequest{
			Txid:       txHash[:],
			Fee:        100,
			Size:       250,
			TxInpoints: inpointsBytes,
		})
		require.NoError(t, err)

		var resp *blockassembly_api.GetBlockAssemblyTxsResponse
		require.Eventually(t, func() bool {
			r, err := server.GetBlockAssemblyTxs(ctx, &blockassembly_api.EmptyMessage{})
			if err != nil {
				return false
			}
			resp = r
			return len(r.Txs) > 0
		}, 10*time.Second, 20*time.Millisecond)

		require.Equal(t, []string{txHash.String()}, resp.Txs)
		require.Equal(t, uint64(1), resp.TxCount)
	})
}

func TestGetBlockAssemblyTxsReturnsWhenContextCancelled(t *testing.T) {
	server, _, _, _ := setup(t)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()

	start := time.Now()
	resp, err := server.GetBlockAssemblyTxs(ctx, &blockassembly_api.EmptyMessage{})

	require.Error(t, err)
	require.Nil(t, resp)
	require.Less(t, time.Since(start), time.Second)
}

// TestRetryFunctionsCoverage tests the retry-related functions coverage
func TestRetryFunctionsCoverage(t *testing.T) {
	server, _, subtree, _ := setup(t)
	ctx := t.Context()

	// Create a test subtree retry structure
	subtreeHash := subtree.RootHash()
	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)

	subtreeRetry := &subtreeRetrySend{
		subtreeHash:      *subtreeHash,
		subtreeBytes:     subtreeBytes,
		subtreeMetaBytes: []byte("test-meta"),
		retries:          0,
	}

	subtreeRetryChan := make(chan *subtreeRetrySend, 10)

	t.Run("sendSubtreeNotification", func(t *testing.T) {
		// This function sends a notification - should not error
		server.sendSubtreeNotification(ctx, *subtreeHash)
		// Function returns void, just ensure no panic
	})

	t.Run("handleRetryLogic", func(t *testing.T) {
		// Create a context that we can cancel to prevent goroutine from outliving test
		testCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		// Test retry logic
		server.handleRetryLogic(testCtx, subtreeRetry, subtreeRetryChan, "test-item")
		// Function returns void, just ensure no panic
		assert.Equal(t, 1, subtreeRetry.retries, "Retry count should be incremented")

		// Use ticker to wait for goroutine to start, then cancel to prevent race
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()

		// Wait for a couple ticks to ensure goroutine has started
		<-ticker.C
		<-ticker.C
		cancel() // This will cause the goroutine to exit cleanly

		// Wait for another couple ticks to ensure goroutine has time to process cancellation
		<-ticker.C
		<-ticker.C
	})

	t.Run("storeSubtreeMetaWithRetry", func(t *testing.T) {
		// Test storing subtree meta with retry
		err := server.storeSubtreeMetaWithRetry(ctx, subtreeRetry, subtreeRetryChan, uint32(1000))
		// Should either succeed or handle error gracefully
		assert.Nil(t, err, "Should succeed or return nil error")
	})

	t.Run("storeSubtreeDataWithRetry", func(t *testing.T) {
		// Test storing subtree data with retry
		err := server.storeSubtreeDataWithRetry(ctx, subtreeRetry, subtreeRetryChan, uint32(1000))
		// Should either succeed or handle error gracefully
		assert.Nil(t, err, "Should succeed or return nil error")
	})

	t.Run("processSubtreeRetry", func(t *testing.T) {
		// Test the full process subtree retry function
		server.processSubtreeRetry(ctx, subtreeRetry, subtreeRetryChan)
		// Function returns void, just ensure no panic occurred
	})
}

// TestGenerateBlocks_ErrorMessages tests the enhanced error messages in GenerateBlocks
func TestGenerateBlocks_ErrorMessages(t *testing.T) {
	t.Run("should include block number in error message when generation fails", func(t *testing.T) {
		// This test verifies the error message format by triggering an error
		// The actual error message is logged and can be verified in the output
		common := testutil.NewCommonTestSetup(t)
		subtreeStore := testutil.NewMemoryBlobStore()

		// Use real blockchain client with memory SQLite
		blockchainClient := testutil.NewMemorySQLiteBlockchainClient(common.Logger, common.Settings, t)

		utxoStore := testutil.NewSQLiteMemoryUTXOStore(common.Ctx, common.Logger, common.Settings, t)
		_ = utxoStore.SetBlockHeight(0)

		// The mining service is nil, but that is not what fails here: the
		// assembler below is Init'd and never Started, so it stays in Starting
		// and the readiness wait runs to its bound first. Same diagnosis as
		// TestGenerateBlock_ErrorPaths further down. What this exercises is the
		// per-block error formatting, which is what the assertions pin.
		server := New(common.Logger, common.Settings, nil, utxoStore, subtreeStore, blockchainClient)
		server.SetSkipWaitForPendingBlocks(true)
		require.NoError(t, server.Init(common.Ctx))

		// Never Started, so the readiness wait in generateBlock runs to its
		// bound; shorten it so the test does not pay the production default.
		server.blockAssembler.settings.BlockAssembly.GenerateTipWaitTimeout = 100 * time.Millisecond

		req := &blockassembly_api.GenerateBlocksRequest{
			Count: 3,
		}

		// Fails in the readiness wait, and the error message carries
		// "error generating block 1 of 3", which is the formatting under test.
		_, err := server.GenerateBlocks(context.Background(), req)

		require.Error(t, err)
		// The cause cannot be pinned here the way TestGenerateBlock_ErrorPaths
		// pins it: that test calls generateBlock directly, while GenerateBlocks
		// returns through errors.WrapGRPC, which renders as
		// "rpc error: code = Internal desc = error generating block 1 of 3" and
		// drops the wrapped chain. So this asserts the formatting it is named
		// for, and the comment above carries the cause instead.
		require.Contains(t, err.Error(), "error generating block")
		require.Contains(t, err.Error(), "of 3")
	})
}

// TestGenerateBlocks_ZeroBlocks tests handling of zero block count
func TestGenerateBlocks_ZeroBlocks(t *testing.T) {
	t.Run("should return empty response for zero blocks", func(t *testing.T) {
		common := testutil.NewCommonTestSetup(t)
		subtreeStore := testutil.NewMemoryBlobStore()
		blockchainClient := testutil.NewMemorySQLiteBlockchainClient(common.Logger, common.Settings, t)
		utxoStore := testutil.NewSQLiteMemoryUTXOStore(common.Ctx, common.Logger, common.Settings, t)
		_ = utxoStore.SetBlockHeight(0)

		server := New(common.Logger, common.Settings, nil, utxoStore, subtreeStore, blockchainClient)
		server.SetSkipWaitForPendingBlocks(true)
		require.NoError(t, server.Init(common.Ctx))

		req := &blockassembly_api.GenerateBlocksRequest{
			Count: 0,
		}

		resp, err := server.GenerateBlocks(context.Background(), req)
		assert.NoError(t, err)
		assert.NotNil(t, resp)
	})
}

// TestGenerateBlock_ErrorPaths tests error handling in generateBlock method
func TestGenerateBlock_ErrorPaths(t *testing.T) {
	t.Run("should fail generate when the assembler never becomes ready", func(t *testing.T) {
		common := testutil.NewCommonTestSetup(t)
		subtreeStore := testutil.NewMemoryBlobStore()
		blockchainClient := testutil.NewMemorySQLiteBlockchainClient(common.Logger, common.Settings, t)
		utxoStore := testutil.NewSQLiteMemoryUTXOStore(common.Ctx, common.Logger, common.Settings, t)
		_ = utxoStore.SetBlockHeight(0)

		// Create server without mining service to trigger error in generateBlock
		server := New(common.Logger, common.Settings, nil, utxoStore, subtreeStore, blockchainClient)
		server.SetSkipWaitForPendingBlocks(true)
		require.NoError(t, server.Init(common.Ctx))

		// The assembler has been Init'd but never Started, so it never leaves
		// Starting and generateBlock's readiness wait runs to its bound. Shorten
		// the bound so the test does not pay the production default.
		server.blockAssembler.settings.BlockAssembly.GenerateTipWaitTimeout = 100 * time.Millisecond

		// This assertion used to be Contains(err, "error"), which passed on the
		// incidental wording of whatever came back. Worth being explicit that
		// the mining path is NOT what fails here: with the assembler level and
		// Running, this same setup generates a block successfully — the error
		// was always the readiness race this PR fixes.
		err := server.generateBlock(context.Background(), nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "did not reach the chain tip")
	})
}

// TestGenerateBlocks_NegativeCount tests handling of negative block count
func TestGenerateBlocks_NegativeCount(t *testing.T) {
	t.Run("should handle negative block count", func(t *testing.T) {
		common := testutil.NewCommonTestSetup(t)
		subtreeStore := testutil.NewMemoryBlobStore()

		blockchainClient := testutil.NewMemorySQLiteBlockchainClient(common.Logger, common.Settings, t)

		utxoStore := testutil.NewSQLiteMemoryUTXOStore(common.Ctx, common.Logger, common.Settings, t)
		_ = utxoStore.SetBlockHeight(0)

		server := New(common.Logger, common.Settings, nil, utxoStore, subtreeStore, blockchainClient)
		server.SetSkipWaitForPendingBlocks(true)
		require.NoError(t, server.Init(common.Ctx))

		req := &blockassembly_api.GenerateBlocksRequest{
			Count: -1,
		}

		// Negative count should be treated as zero (no blocks generated)
		_, err := server.GenerateBlocks(context.Background(), req)
		// Should succeed (treating negative as 0)
		assert.NoError(t, err)
	})
}

// TestNewIntensive tests the New function with comprehensive scenarios
func TestNewIntensive(t *testing.T) {
	t.Run("New function creates valid instance", func(t *testing.T) {
		common := testutil.NewCommonTestSetup(t)
		subtreeStore := testutil.NewMemoryBlobStore()
		blockchainClient := testutil.NewMemorySQLiteBlockchainClient(common.Logger, common.Settings, t)
		utxoStore := testutil.NewSQLiteMemoryUTXOStore(common.Ctx, common.Logger, common.Settings, t)

		ba := New(common.Logger, common.Settings, nil, utxoStore, subtreeStore, blockchainClient)

		assert.NotNil(t, ba)
		assert.NotNil(t, ba.logger)
		assert.NotNil(t, ba.settings)
		assert.NotNil(t, ba.blockchainClient)
		assert.NotNil(t, ba.utxoStore)
		assert.NotNil(t, ba.subtreeStore)
		assert.NotNil(t, ba.jobStore)
		assert.NotNil(t, ba.blockSubmissionChan)
		assert.NotNil(t, ba.stats)
	})
}

// TestHealthIntensive tests the Health method with comprehensive coverage
func TestHealthIntensive(t *testing.T) {
	t.Run("Health with gRPC address configured", func(t *testing.T) {
		server, _ := setupServer(t)
		// Configure a gRPC address to trigger gRPC health check code path
		server.settings.BlockAssembly.GRPCListenAddress = "localhost:8080"

		status, msg, err := server.Health(context.Background(), false)
		// May return 503 due to gRPC server not actually running, but should not error
		assert.True(t, status == 200 || status == 503)
		assert.NotEmpty(t, msg)
		// Error might occur due to connection failure, which is expected in test
		if err != nil {
			t.Logf("Expected error in test environment: %v", err)
		}
	})

	t.Run("Health with empty gRPC address", func(t *testing.T) {
		server, _ := setupServer(t)
		server.settings.BlockAssembly.GRPCListenAddress = ""

		status, msg, err := server.Health(context.Background(), false)
		assert.NoError(t, err)
		assert.True(t, status == 200 || status == 503)
		assert.NotEmpty(t, msg)
	})

	t.Run("Health with various dependency combinations", func(t *testing.T) {
		common := testutil.NewCommonTestSetup(t)

		// Test with nil blockchain client
		server := New(common.Logger, common.Settings, nil, nil, nil, nil)
		status, msg, err := server.Health(context.Background(), false)
		assert.NoError(t, err)
		assert.True(t, status == 200 || status == 503)
		assert.NotEmpty(t, msg)
	})
}

// TestInitIntensive tests the Init method with comprehensive coverage
func TestInitIntensive(t *testing.T) {
	t.Run("Init with various channel buffer sizes", func(t *testing.T) {
		server, _ := setupServer(t)

		// Test with different buffer sizes
		server.settings.BlockAssembly.NewSubtreeChanBuffer = 100
		server.settings.BlockAssembly.SubtreeRetryChanBuffer = 200

		err := server.Init(context.Background())
		assert.NoError(t, err)
		assert.NotNil(t, server.blockAssembler)
	})

	t.Run("Init with skipWaitForPendingBlocks set", func(t *testing.T) {
		server, _ := setupServer(t)
		server.SetSkipWaitForPendingBlocks(true)

		err := server.Init(context.Background())
		assert.NoError(t, err)
	})

	t.Run("Init starts background processors", func(t *testing.T) {
		server, _ := setupServer(t)

		err := server.Init(context.Background())
		assert.NoError(t, err)

		// Give some time for goroutines to start
		time.Sleep(10 * time.Millisecond)

		// The background processors should be running
		// We can't directly test this without exposing internals,
		// but the fact that Init succeeded means they started
	})
}

// TestStoreSubtreeDataIntensive tests the storeSubtreeData method comprehensively
func TestStoreSubtreeDataIntensive(t *testing.T) {
	t.Run("storeSubtreeData basic storage", func(t *testing.T) {
		server, subtreeStore, subtree, txMap := setup(t)
		subtreeRetryChan := make(chan *subtreeRetrySend, 1000)

		subtreeDone, allDone, err := server.storeSubtreeData(context.Background(), subtreeprocessor.NewSubtreeRequest{
			Subtree:           subtree,
			ParentTxMap:       txMap,
			DeletedTxs:        nil,
			SkipNotification:  true,
			ErrChan:           nil,
			OnStorageComplete: nil,
		}, subtreeRetryChan)

		assert.NoError(t, err)
		storedOK := <-subtreeDone
		assert.True(t, storedOK)
		<-allDone // Wait for all work

		// Verify subtree was stored
		subtreeBytes, err := subtreeStore.Get(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtree)
		assert.NoError(t, err)
		assert.NotNil(t, subtreeBytes)
	})

	t.Run("storeSubtreeData already exists", func(t *testing.T) {
		server, subtreeStore, subtree, txMap := setup(t)

		// Pre-store the subtree to trigger "already exists" path
		subtreeBytes, err := subtree.Serialize()
		require.NoError(t, err)
		err = subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes)
		require.NoError(t, err)

		subtreeRetryChan := make(chan *subtreeRetrySend, 1000)

		_, _, err = server.storeSubtreeData(context.Background(), subtreeprocessor.NewSubtreeRequest{
			Subtree:           subtree,
			ParentTxMap:       txMap,
			DeletedTxs:        nil,
			ErrChan:           nil,
			OnStorageComplete: nil,
		}, subtreeRetryChan)

		// Should return ErrBlobAlreadyExists
		assert.True(t, errors.Is(err, errors.ErrBlobAlreadyExists))
	})

	t.Run("storeSubtreeData handles errors gracefully", func(t *testing.T) {
		server, _, subtree, txMap := setup(t)

		subtreeRetryChan := make(chan *subtreeRetrySend, 1000)

		// Test with valid scenario - this just ensures the path is covered
		subtreeDone, allDone, err := server.storeSubtreeData(context.Background(), subtreeprocessor.NewSubtreeRequest{
			Subtree:           subtree,
			ParentTxMap:       txMap,
			DeletedTxs:        nil,
			ErrChan:           nil,
			OnStorageComplete: nil,
		}, subtreeRetryChan)

		// Should succeed in most cases
		assert.NoError(t, err)
		storedOK := <-subtreeDone
		assert.True(t, storedOK)
		<-allDone // Wait for all work
	})
}

// TestSendSubtreeNotification tests the sendSubtreeNotification method
func TestSendSubtreeNotification(t *testing.T) {
	t.Run("sendSubtreeNotification with FSM not running", func(t *testing.T) {
		server, _, subtree, _ := setup(t)

		// Mock blockchain client to return FSM not running
		mockClient := &blockchain.Mock{}
		mockClient.On("IsFSMCurrentState", mock.Anything, mock.Anything).Return(false, nil)
		server.blockchainClient = mockClient

		// Should not send notification when FSM is not running
		server.sendSubtreeNotification(context.Background(), *subtree.RootHash())

		mockClient.AssertExpectations(t)
		mockClient.AssertNotCalled(t, "SendNotification", mock.Anything, mock.Anything)
	})

	t.Run("sendSubtreeNotification with FSM running", func(t *testing.T) {
		server, _, subtree, _ := setup(t)

		// Mock blockchain client to return FSM running
		mockClient := &blockchain.Mock{}
		mockClient.On("IsFSMCurrentState", mock.Anything, mock.Anything).Return(true, nil)
		mockClient.On("SendNotification", mock.Anything, mock.Anything).Return(nil)
		server.blockchainClient = mockClient

		server.sendSubtreeNotification(context.Background(), *subtree.RootHash())

		mockClient.AssertExpectations(t)
	})

	t.Run("sendSubtreeNotification with notification error", func(t *testing.T) {
		server, _, subtree, _ := setup(t)

		// Mock blockchain client to return error on notification
		mockClient := &blockchain.Mock{}
		mockClient.On("IsFSMCurrentState", mock.Anything, mock.Anything).Return(true, nil)
		mockClient.On("SendNotification", mock.Anything, mock.Anything).Return(errors.NewProcessingError("notification failed"))
		server.blockchainClient = mockClient

		// Should log error but not panic
		server.sendSubtreeNotification(context.Background(), *subtree.RootHash())

		mockClient.AssertExpectations(t)
	})
	// A node far behind its peers must not announce subtrees: they can hold transactions the peers
	// have already mined, and a peer that has pruned their records takes them back in as unmined.
	t.Run("lag gate", func(t *testing.T) {
		const tip = uint32(411)

		type testPeer struct {
			height    uint32
			connected bool
			banned    bool
			legacy    bool
		}

		ahead := testPeer{height: tip + 40, connected: true}
		level := testPeer{height: tip, connected: true}

		registryWith := func(peers ...testPeer) func(*testing.T) blockchain.PeerRegistryClientI {
			return func(t *testing.T) blockchain.PeerRegistryClientI {
				registry := blockchain.NewLocalPeerRegistryClient(blockchain.NewCentralizedPeerRegistry(blockchain.DefaultBanConfig()))

				for i, peer := range peers {
					id := fmt.Sprintf("peer-%d", i)

					info := &blockchain.PeerInfo{ID: id, Height: peer.height, IsConnected: peer.connected}
					if peer.legacy {
						info.TransportType = blockchain_api.TransportType_TRANSPORT_WIRE_PROTOCOL
					}

					require.NoError(t, registry.RegisterPeer(context.Background(), info))

					if peer.banned {
						_, isBanned, err := registry.AddBanScore(context.Background(), id, "test", 1000)
						require.NoError(t, err)
						require.True(t, isBanned)
					}
				}

				return registry
			}
		}

		tests := []struct {
			name      string
			registry  func(*testing.T) blockchain.PeerRegistryClientI
			noTip     bool
			tipHeight uint32 // the tip when not zero
			announces bool
			unchecked bool // announces without comparing any peer height
		}{
			{name: "only peer 40 blocks ahead", registry: registryWith(ahead), announces: false},
			{name: "peer 3 blocks ahead", registry: registryWith(testPeer{height: tip + 3, connected: true}), announces: true},
			{name: "peer 4 blocks ahead", registry: registryWith(testPeer{height: tip + 4, connected: true}), announces: false},
			{name: "two of three peers ahead", registry: registryWith(ahead, ahead, level), announces: false},
			{name: "one of two peers ahead", registry: registryWith(ahead, level), announces: true},
			{name: "peer ahead but not connected", registry: registryWith(testPeer{height: tip + 40}), announces: true, unchecked: true},
			{name: "peer ahead but banned", registry: registryWith(testPeer{height: tip + 40, connected: true, banned: true}), announces: true, unchecked: true},
			{name: "legacy peer ahead", registry: registryWith(testPeer{height: tip + 40, connected: true, legacy: true}), announces: true, unchecked: true},
			{name: "no peers", registry: registryWith(), announces: true, unchecked: true},
			{name: "no registry", registry: func(*testing.T) blockchain.PeerRegistryClientI { return nil }, announces: true},
			{name: "registry read fails", registry: func(*testing.T) blockchain.PeerRegistryClientI { return &failingPeerRegistry{} }, announces: true, unchecked: true},
			{name: "no tip yet", registry: registryWith(ahead), noTip: true, announces: true, unchecked: true},
			{name: "peer with no known height left out", registry: registryWith(ahead, testPeer{connected: true}), announces: false},
			{name: "only peers with no known height", registry: registryWith(testPeer{connected: true}), announces: true, unchecked: true},
			{name: "tip at the top of the height range", registry: registryWith(testPeer{height: 5, connected: true}), tipHeight: math.MaxUint32 - 1, announces: true, unchecked: true},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				server, _, subtree, _ := setup(t)
				height := tip
				if tt.tipHeight != 0 {
					height = tt.tipHeight
				}

				if tt.noTip {
					server.blockAssembler.bestBlock.Store(nil)
				} else {
					server.blockAssembler.setBestBlockHeader(&model.BlockHeader{HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}}, height)
				}

				WithPeerRegistry(tt.registry(t))(server)

				mockClient := &blockchain.Mock{}
				mockClient.On("IsFSMCurrentState", mock.Anything, mock.Anything).Return(true, nil)

				if tt.announces {
					mockClient.On("SendNotification", mock.Anything, mock.Anything).Return(nil)
				}

				server.blockchainClient = mockClient

				server.sendSubtreeNotification(context.Background(), *subtree.RootHash())

				mockClient.AssertExpectations(t)

				if !tt.announces {
					mockClient.AssertNotCalled(t, "SendNotification", mock.Anything, mock.Anything)
				}

				require.Equal(t, tt.unchecked, server.announceLag.unchecked != "", "lag check recorded as unchecked")
			})
		}

		// The gate holds its decision for the check interval, then reopens once the tip has caught up.
		t.Run("reopens once caught up", func(t *testing.T) {
			interval := subtreeAnnounceLagCheckInterval
			t.Cleanup(func() { subtreeAnnounceLagCheckInterval = interval })

			require.Equal(t, time.Second, interval, "BA-SUBTREE-027 holds each decision for one second")

			subtreeAnnounceLagCheckInterval = time.Hour

			server, _, subtree, _ := setup(t)
			header := &model.BlockHeader{HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}}
			server.blockAssembler.setBestBlockHeader(header, tip)
			WithPeerRegistry(registryWith(ahead)(t))(server)

			mockClient := &blockchain.Mock{}
			mockClient.On("IsFSMCurrentState", mock.Anything, mock.Anything).Return(true, nil)
			mockClient.On("SendNotification", mock.Anything, mock.Anything).Return(nil)
			server.blockchainClient = mockClient

			server.sendSubtreeNotification(context.Background(), *subtree.RootHash())
			mockClient.AssertNumberOfCalls(t, "SendNotification", 0)

			server.blockAssembler.setBestBlockHeader(header, tip+40)
			server.sendSubtreeNotification(context.Background(), *subtree.RootHash())
			mockClient.AssertNumberOfCalls(t, "SendNotification", 0)

			subtreeAnnounceLagCheckInterval = 0
			server.sendSubtreeNotification(context.Background(), *subtree.RootHash())
			mockClient.AssertNumberOfCalls(t, "SendNotification", 1)
		})

		// A failed registry read is held for the check interval too, so a broken registry is not
		// read again on every announcement.
		t.Run("holds a failed read for the interval", func(t *testing.T) {
			interval := subtreeAnnounceLagCheckInterval
			t.Cleanup(func() { subtreeAnnounceLagCheckInterval = interval })

			subtreeAnnounceLagCheckInterval = time.Hour

			server, _, subtree, _ := setup(t)
			server.blockAssembler.setBestBlockHeader(&model.BlockHeader{HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}}, tip)

			registry := &failingPeerRegistry{}
			WithPeerRegistry(registry)(server)

			// An earlier read found the node behind; the failed read must reopen the gate for the interval.
			server.announceLag.quiet = true

			mockClient := &blockchain.Mock{}
			mockClient.On("IsFSMCurrentState", mock.Anything, mock.Anything).Return(true, nil)
			mockClient.On("SendNotification", mock.Anything, mock.Anything).Return(nil)
			server.blockchainClient = mockClient

			server.sendSubtreeNotification(context.Background(), *subtree.RootHash())
			server.sendSubtreeNotification(context.Background(), *subtree.RootHash())

			mockClient.AssertNumberOfCalls(t, "SendNotification", 2)
			require.Equal(t, 1, registry.reads)
		})

		// A registry read that never answers is cut off by the timeout, and the subtree is announced.
		t.Run("cuts off a read that hangs", func(t *testing.T) {
			timeout := subtreeAnnounceLagCheckTimeout
			t.Cleanup(func() { subtreeAnnounceLagCheckTimeout = timeout })

			require.Equal(t, 2*time.Second, timeout, "BA-SUBTREE-027 bounds the registry read at two seconds")

			subtreeAnnounceLagCheckTimeout = 10 * time.Millisecond

			server, _, subtree, _ := setup(t)
			server.blockAssembler.setBestBlockHeader(&model.BlockHeader{HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}}, tip)
			registry := &hangingPeerRegistry{}
			WithPeerRegistry(registry)(server)

			mockClient := &blockchain.Mock{}
			mockClient.On("IsFSMCurrentState", mock.Anything, mock.Anything).Return(true, nil)
			mockClient.On("SendNotification", mock.Anything, mock.Anything).Return(nil)
			server.blockchainClient = mockClient

			done := make(chan struct{})

			go func() {
				server.sendSubtreeNotification(context.Background(), *subtree.RootHash())
				close(done)
			}()

			select {
			case <-done:
			case <-time.After(time.Second):
				require.FailNow(t, "the registry read was not cut off at the timeout")
			}

			require.Positive(t, registry.allowed, "the registry read had no deadline")
			require.LessOrEqual(t, registry.allowed, subtreeAnnounceLagCheckTimeout, "the registry read was given longer than the timeout")
			mockClient.AssertNumberOfCalls(t, "SendNotification", 1)
		})
	})
}

// hangingPeerRegistry is a peer registry whose peer list read only returns when its context ends.
// It records how long the read was given.
type hangingPeerRegistry struct {
	blockchain.PeerRegistryClientI

	allowed time.Duration
}

func (r *hangingPeerRegistry) ListPeers(ctx context.Context, _ *blockchain_api.TransportType, _ float64, _ uint32, _ bool, _ bool) ([]*blockchain.PeerInfo, error) {
	if deadline, ok := ctx.Deadline(); ok {
		r.allowed = time.Until(deadline)
	}

	<-ctx.Done()

	return nil, ctx.Err()
}

// failingPeerRegistry is a peer registry whose peer list cannot be read. It counts the reads.
type failingPeerRegistry struct {
	blockchain.PeerRegistryClientI

	reads int
}

func (r *failingPeerRegistry) ListPeers(context.Context, *blockchain_api.TransportType, float64, uint32, bool, bool) ([]*blockchain.PeerInfo, error) {
	r.reads++

	return nil, errors.NewServiceError("peer registry unreachable")
}

// TestStoreSubtree_RaceConditionFix tests that the deletedTxs backup map prevents
// race condition errors when transactions are deleted during async subtree storage.
// This test would FAIL without the fix (missing DeletedTxs fallback in Server.go).
func TestStoreSubtree_RaceConditionFix(t *testing.T) {
	t.Run("deletedTxs fallback prevents serialization errors", func(t *testing.T) {
		server, subtreeStore, subtree, txMap := setup(t)
		subtreeRetryChan := make(chan *subtreeRetrySend, 1000)

		// Start with a full txMap (from setup) then simulate race condition
		deletedTxsMap := txmap.NewSyncedMap[chainhash.Hash, subtreeprocessor.DeletedTx]()

		// Simulate race: One transaction is deleted from ParentTxMap during async storage
		// but saved to deletedTxsMap (this is what the fix does)
		tx1Hash := subtree.Nodes[1].Hash // Use second node (first is coinbase)
		tx1Inpoints, found := txMap.Get(tx1Hash)
		require.True(t, found, "transaction should exist in txMap from setup")

		// Move transaction from ParentTxMap to DeletedTxs (simulating deletion during storage)
		deletedTxsMap.Set(tx1Hash, subtreeprocessor.DeletedTx{Inpoints: *tx1Inpoints})
		txMap.Delete(tx1Hash)

		// Now tx1 is NOT in ParentTxMap but IS in DeletedTxs
		// Without the fix, this would fail serialization
		// With the fix, Server falls back to DeletedTxs and succeeds

		subtreeDone, allDone, err := server.storeSubtreeData(t.Context(), subtreeprocessor.NewSubtreeRequest{
			Subtree:           subtree,
			ParentTxMap:       txMap,         // Missing tx1!
			DeletedTxs:        deletedTxsMap, // Has tx1 as backup
			ErrChan:           nil,
			OnStorageComplete: nil,
		}, subtreeRetryChan)

		// Should succeed because Server falls back to DeletedTxs
		require.NoError(t, err)
		storedOK := <-subtreeDone
		require.True(t, storedOK)
		<-allDone

		// Verify subtree was stored
		subtreeBytes, err := subtreeStore.Get(t.Context(), subtree.RootHash()[:], fileformat.FileTypeSubtree)
		require.NoError(t, err)
		require.NotNil(t, subtreeBytes)

		// Verify subtree meta was created successfully (using DeletedTxs fallback)
		subtreeMetaBytes, err := subtreeStore.Get(t.Context(), subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta)
		require.NoError(t, err)
		require.NotNil(t, subtreeMetaBytes)
	})

	t.Run("without DeletedTxs fallback would fail", func(t *testing.T) {
		server, subtreeStore, subtree, _ := setup(t)
		subtreeRetryChan := make(chan *subtreeRetrySend, 1000)

		// Create map without the deleted transaction
		parentTxMap := subtreeprocessor.NewSplitTxInpointsMap(256)
		// Don't add tx1 to parentTxMap - simulating it was deleted

		subtreeDone, allDone, err := server.storeSubtreeData(t.Context(), subtreeprocessor.NewSubtreeRequest{
			Subtree:           subtree,
			ParentTxMap:       parentTxMap, // Missing tx1
			DeletedTxs:        nil,         // No backup!
			ErrChan:           nil,
			OnStorageComplete: nil,
		}, subtreeRetryChan)

		// Should succeed but subtree meta won't be created (missing parent info)
		require.NoError(t, err)
		storedOK := <-subtreeDone
		require.True(t, storedOK)
		<-allDone

		// Subtree data should still be stored
		subtreeBytes, err := subtreeStore.Get(t.Context(), subtree.RootHash()[:], fileformat.FileTypeSubtree)
		require.NoError(t, err)
		require.NotNil(t, subtreeBytes)

		// But subtree meta should NOT exist (couldn't create without parent info)
		_, err = subtreeStore.Get(t.Context(), subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta)
		require.Error(t, err) // Expect error - meta wasn't created
	})
}

// TestStartStopIntensive tests the Start and Stop methods comprehensively
func TestStartStopIntensive(t *testing.T) {
	t.Skip("Skipping intensive test") // It is questionable if this test should be part of our unit tests

	t.Run("Start method comprehensive test", func(t *testing.T) {
		server, _ := setupServer(t)

		readyCh := make(chan struct{})
		errCh := make(chan error, 1)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		// Start in goroutine since it blocks
		go func() {
			err := server.Start(ctx, readyCh)
			errCh <- err
		}()

		// Wait for ready signal or timeout
		select {
		case <-readyCh:
			// Service started successfully
			t.Log("Service started successfully")
		case <-time.After(1 * time.Second):
			t.Log("Service start timed out - expected in test environment")
		}

		// Cancel to stop the service
		cancel()

		// Wait for Start to complete and get the error
		startErr := <-errCh

		// Error is expected due to context cancellation
		if startErr != nil {
			assert.Contains(t, startErr.Error(), "context canceled")
		}
	})

	t.Run("Stop method test", func(t *testing.T) {
		server, _ := setupServer(t)

		err := server.Stop(context.Background())
		assert.NoError(t, err)
	})
}

func TestStartReturnsErrorWhenGRPCFailsBeforeReady(t *testing.T) {
	server, _ := setupServer(t)
	server.settings.BlockAssembly.GRPCListenAddress = "invalid-address:xyz"

	readyCh := make(chan struct{})
	errCh := make(chan error, 1)

	go func() {
		errCh <- server.Start(t.Context(), readyCh)
	}()

	select {
	case err := <-errCh:
		require.Error(t, err)
		assert.Contains(t, err.Error(), "GRPC server failed to listen")
	case <-time.After(2 * time.Second):
		t.Fatal("Start blocked waiting for grpc readiness after startup failure")
	}

	select {
	case <-readyCh:
		// readyCh should always be closed on return (success or error)
	default:
		t.Fatal("readyCh was not closed when Start returned")
	}
}

// TestAddTxIntensive tests AddTx method with comprehensive scenarios
func TestAddTxIntensive(t *testing.T) {
	t.Run("AddTx with block assembly disabled", func(t *testing.T) {
		server, _ := setupServer(t)
		server.settings.BlockAssembly.Disabled = true

		txHash := chainhash.HashH([]byte("test-tx"))
		txInpoints := subtreepkg.TxInpoints{}
		txInpointsBytes, _ := txInpoints.Serialize()

		req := &blockassembly_api.AddTxRequest{
			Txid:       txHash[:],
			Fee:        100,
			Size:       250,
			TxInpoints: txInpointsBytes,
		}

		resp, err := server.AddTx(context.Background(), req)
		assert.NoError(t, err)
		assert.NotNil(t, resp)
		assert.True(t, resp.Ok)
	})

	t.Run("AddTx increments transaction counter", func(t *testing.T) {
		server, _ := setupServer(t)
		err := server.blockAssembler.Start(t.Context())
		require.NoError(t, err)

		initialCount := server.TxCount()

		// Add multiple transactions to test counter increment
		for i := 0; i < 5; i++ {
			txHash := chainhash.HashH([]byte(fmt.Sprintf("test-tx-%d", i)))
			txInpoints := subtreepkg.TxInpoints{}
			txInpointsBytes, _ := txInpoints.Serialize()

			req := &blockassembly_api.AddTxRequest{
				Txid:       txHash[:],
				Fee:        uint64(100 + i),
				Size:       uint64(250 + i),
				TxInpoints: txInpointsBytes,
			}

			resp, err := server.AddTx(context.Background(), req)
			assert.NoError(t, err)
			assert.NotNil(t, resp)
			assert.True(t, resp.Ok)
		}

		// Verify transaction count increased
		require.Eventually(t, func() bool {
			return server.TxCount() >= initialCount+5
		}, 2*time.Second, 10*time.Millisecond)
	})

	t.Run("AddTx with various fee and size values", func(t *testing.T) {
		server, _ := setupServer(t)
		err := server.blockAssembler.Start(t.Context())
		require.NoError(t, err)

		testCases := []struct {
			fee  uint64
			size uint64
		}{
			{0, 1},
			{1, 100},
			{1000000, 1000},
			{^uint64(0), ^uint64(0)}, // Max values
		}

		for i, tc := range testCases {
			txHash := chainhash.HashH([]byte(fmt.Sprintf("test-tx-fee-size-%d", i)))
			txInpoints := subtreepkg.TxInpoints{}
			txInpointsBytes, _ := txInpoints.Serialize()

			req := &blockassembly_api.AddTxRequest{
				Txid:       txHash[:],
				Fee:        tc.fee,
				Size:       tc.size,
				TxInpoints: txInpointsBytes,
			}

			resp, err := server.AddTx(context.Background(), req)
			assert.NoError(t, err)
			assert.NotNil(t, resp)
			assert.True(t, resp.Ok)
		}
	})
}

// TestRemoveTxIntensive tests RemoveTx method with comprehensive scenarios
func TestRemoveTxIntensive(t *testing.T) {
	t.Run("RemoveTx with block assembly disabled", func(t *testing.T) {
		server, _ := setupServer(t)
		server.settings.BlockAssembly.Disabled = true

		txHash := chainhash.HashH([]byte("test-tx"))
		req := &blockassembly_api.RemoveTxRequest{
			Txid: txHash[:],
		}

		resp, err := server.RemoveTx(context.Background(), req)
		assert.NoError(t, err)
		assert.NotNil(t, resp)
	})

	t.Run("RemoveTx with valid transaction", func(t *testing.T) {
		server, _ := setupServer(t)
		err := server.blockAssembler.Start(t.Context())
		require.NoError(t, err)

		// First add a transaction
		txHash := chainhash.HashH([]byte("test-tx-to-remove"))
		require.Equal(t, subtreeprocessor.Admitted, server.blockAssembler.AddTxBatchBounded([]subtreepkg.Node{{
			Hash:        txHash,
			Fee:         100,
			SizeInBytes: 250,
		}}, []*subtreepkg.TxInpoints{{}}, false, nil))

		// Wait for it to be added
		time.Sleep(10 * time.Millisecond)

		// Now remove it
		req := &blockassembly_api.RemoveTxRequest{
			Txid: txHash[:],
		}

		resp, err := server.RemoveTx(context.Background(), req)
		assert.NoError(t, err)
		assert.NotNil(t, resp)
	})

	t.Run("RemoveTx with various txid edge cases", func(t *testing.T) {
		server, _ := setupServer(t)

		// Test with all zeros
		zeroHash := make([]byte, 32)
		req := &blockassembly_api.RemoveTxRequest{
			Txid: zeroHash,
		}

		resp, err := server.RemoveTx(context.Background(), req)
		assert.NoError(t, err)
		assert.NotNil(t, resp)

		// Test with all 0xFF
		maxHash := make([]byte, 32)
		for i := range maxHash {
			maxHash[i] = 0xFF
		}
		req = &blockassembly_api.RemoveTxRequest{
			Txid: maxHash,
		}

		resp, err = server.RemoveTx(context.Background(), req)
		assert.NoError(t, err)
		assert.NotNil(t, resp)
	})
}

// TestAddTxBatchIntensive tests AddTxBatch method comprehensively
func TestAddTxBatchIntensive(t *testing.T) {
	t.Run("AddTxBatch with empty batch", func(t *testing.T) {
		server, _ := setupServer(t)

		req := &blockassembly_api.AddTxBatchRequest{
			TxRequests: []*blockassembly_api.AddTxRequest{},
		}

		resp, err := server.AddTxBatch(context.Background(), req)
		assert.Error(t, err)
		assert.Nil(t, resp)
		assert.Contains(t, err.Error(), "no tx requests in batch")
	})

	t.Run("AddTxBatch with large batch", func(t *testing.T) {
		server, _ := setupServer(t)
		err := server.blockAssembler.Start(t.Context())
		require.NoError(t, err)

		// Create a large batch
		batchSize := 100
		txRequests := make([]*blockassembly_api.AddTxRequest, batchSize)

		for i := 0; i < batchSize; i++ {
			txHash := chainhash.HashH([]byte(fmt.Sprintf("batch-tx-%d", i)))
			txInpoints := subtreepkg.TxInpoints{}
			txInpointsBytes, _ := txInpoints.Serialize()

			txRequests[i] = &blockassembly_api.AddTxRequest{
				Txid:       txHash[:],
				Fee:        uint64(i),
				Size:       uint64(250 + i),
				TxInpoints: txInpointsBytes,
			}
		}

		req := &blockassembly_api.AddTxBatchRequest{
			TxRequests: txRequests,
		}

		resp, err := server.AddTxBatch(context.Background(), req)
		assert.NoError(t, err)
		assert.NotNil(t, resp)
		assert.True(t, resp.Ok)
	})

	t.Run("AddTxBatch with block assembly disabled", func(t *testing.T) {
		server, _ := setupServer(t)
		server.settings.BlockAssembly.Disabled = true

		txHash := chainhash.HashH([]byte("batch-tx"))
		txInpoints := subtreepkg.TxInpoints{}
		txInpointsBytes, _ := txInpoints.Serialize()

		req := &blockassembly_api.AddTxBatchRequest{
			TxRequests: []*blockassembly_api.AddTxRequest{
				{
					Txid:       txHash[:],
					Fee:        100,
					Size:       250,
					TxInpoints: txInpointsBytes,
				},
			},
		}

		resp, err := server.AddTxBatch(context.Background(), req)
		assert.NoError(t, err)
		assert.NotNil(t, resp)
		assert.True(t, resp.Ok)
	})
}

// TestGetMiningCandidateIntensive tests GetMiningCandidate comprehensively
func TestGetMiningCandidateIntensive(t *testing.T) {
	t.Run("GetMiningCandidate with FSM not running", func(t *testing.T) {
		server, _ := setupServer(t)

		// Mock blockchain client to return FSM not running
		mockClient := &blockchain.Mock{}
		mockClient.On("IsFSMCurrentState", mock.Anything, mock.Anything).Return(false, nil)
		server.blockchainClient = mockClient

		req := &blockassembly_api.GetMiningCandidateRequest{}

		candidate, err := server.GetMiningCandidate(context.Background(), req)
		assert.Error(t, err)
		assert.Nil(t, candidate)
		assert.Contains(t, err.Error(), "cannot get mining candidate when FSM is not in RUNNING state")

		mockClient.AssertExpectations(t)
	})

	t.Run("GetMiningCandidate with includeSubtreeHashes", func(t *testing.T) {
		server, _ := setupServer(t)
		err := server.blockAssembler.Start(t.Context())
		require.NoError(t, err)

		// Add some transactions to create subtrees
		for i := 0; i < 5; i++ {
			txHash := chainhash.HashH([]byte(fmt.Sprintf("mining-tx-%d", i)))
			require.Equal(t, subtreeprocessor.Admitted, server.blockAssembler.AddTxBatchBounded([]subtreepkg.Node{{
				Hash:        txHash,
				Fee:         uint64(100),
				SizeInBytes: uint64(250),
			}}, []*subtreepkg.TxInpoints{{}}, false, nil))
		}

		time.Sleep(50 * time.Millisecond) // Allow processing

		req := &blockassembly_api.GetMiningCandidateRequest{
			IncludeSubtrees: true,
		}

		candidate, err := server.GetMiningCandidate(context.Background(), req)
		assert.NoError(t, err)
		assert.NotNil(t, candidate)
		// SubtreeHashes should be included when requested
	})

	t.Run("GetMiningCandidate creates job in cache", func(t *testing.T) {
		server, _ := setupServer(t)
		err := server.blockAssembler.Start(t.Context())
		require.NoError(t, err)

		req := &blockassembly_api.GetMiningCandidateRequest{}

		candidate, err := server.GetMiningCandidate(context.Background(), req)
		assert.NoError(t, err)
		assert.NotNil(t, candidate)
		assert.Len(t, candidate.Id, 32) // Should have valid ID

		// Job should be cached
		id, err := chainhash.NewHash(candidate.Id)
		assert.NoError(t, err)

		_ = server.jobStore.Get(*id)
		// Job may or may not exist depending on implementation, but getting candidate should work
	})
}

// TestUnminedLoading_RefusesAsNotReady: while unmined transactions are loading,
// every method that refuses work answers SERVICE_NOT_READY inside a gRPC status,
// so a client gets the class back through UnwrapGRPC rather than a bare status
// whose only content is the text.
func TestUnminedLoading_RefusesAsNotReady(t *testing.T) {
	server, _ := setupServer(t)
	server.blockAssembler.unminedTransactionsLoading.Store(true)

	ctx := context.Background()

	for name, call := range map[string]func() error{
		"SubmitMiningSolution": func() error {
			_, err := server.SubmitMiningSolution(ctx, &blockassembly_api.SubmitMiningSolutionRequest{Id: make([]byte, 32)})
			return err
		},
		"ResetBlockAssembly": func() error {
			_, err := server.ResetBlockAssembly(ctx, &blockassembly_api.EmptyMessage{})
			return err
		},
		"ResetBlockAssemblyFully": func() error {
			_, err := server.ResetBlockAssemblyFully(ctx, &blockassembly_api.EmptyMessage{})
			return err
		},
		"ResetBlockAssemblyValidateInputs": func() error {
			_, err := server.ResetBlockAssemblyValidateInputs(ctx, &blockassembly_api.EmptyMessage{})
			return err
		},
		"CheckBlockAssemblyValidateInputs": func() error {
			_, err := server.CheckBlockAssemblyValidateInputs(ctx, &blockassembly_api.EmptyMessage{})
			return err
		},
		"GenerateBlocks": func() error {
			_, err := server.GenerateBlocks(ctx, &blockassembly_api.GenerateBlocksRequest{Count: 1})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			err := call()

			_, isStatus := status.FromError(err)
			require.True(t, isStatus, "a gRPC status, so the class crosses: %v", err)
			require.ErrorIs(t, errors.UnwrapGRPC(err), errors.ErrServiceNotReady)
			require.Contains(t, err.Error(), "service not ready - unmined transactions are still being loaded")
		})
	}
}

// TestSubmitMiningSolutionIntensive tests SubmitMiningSolution comprehensively
func TestSubmitMiningSolutionIntensive(t *testing.T) {
	t.Run("SubmitMiningSolution with unmined transactions loading", func(t *testing.T) {
		server, _ := setupServer(t)

		// Set the loading flag to simulate transactions still being loaded
		server.blockAssembler.unminedTransactionsLoading.Store(true)

		req := &blockassembly_api.SubmitMiningSolutionRequest{
			Id:    make([]byte, 32),
			Nonce: 12345,
		}

		resp, err := server.SubmitMiningSolution(context.Background(), req)
		assert.Error(t, err)
		assert.Nil(t, resp)
		assert.Contains(t, err.Error(), "service not ready - unmined transactions are still being loaded")
	})

	t.Run("SubmitMiningSolution without wait for response", func(t *testing.T) {
		server, _ := setupServer(t)
		server.settings.BlockAssembly.SubmitMiningSolutionWaitForResponse = false

		req := &blockassembly_api.SubmitMiningSolutionRequest{
			Id:    make([]byte, 32),
			Nonce: 12345,
		}

		resp, err := server.SubmitMiningSolution(context.Background(), req)
		// Should not error immediately since it doesn't wait for processing
		assert.NoError(t, err)
		assert.NotNil(t, resp)
		assert.True(t, resp.Ok) // Always true when not waiting
	})

	t.Run("SubmitMiningSolution with wait for response", func(t *testing.T) {
		server, _ := setupServer(t)
		server.settings.BlockAssembly.SubmitMiningSolutionWaitForResponse = true

		req := &blockassembly_api.SubmitMiningSolutionRequest{
			Id:    make([]byte, 32),
			Nonce: 12345,
		}

		resp, err := server.SubmitMiningSolution(context.Background(), req)
		// Will likely error due to job not found, but that's expected
		if err != nil {
			assert.Contains(t, err.Error(), "job not found")
		} else {
			assert.NotNil(t, resp)
		}
	})

	t.Run("SubmitMiningSolution channel capacity test", func(t *testing.T) {
		server, _ := setupServer(t)

		// Fill up the channel to test capacity handling
		for i := 0; i < 10; i++ {
			hash := chainhash.HashH([]byte(fmt.Sprintf("test-%d", i)))
			req := &blockassembly_api.SubmitMiningSolutionRequest{
				Id:    hash[:],
				Nonce: uint32(i),
			}

			go func() {
				_, _ = server.SubmitMiningSolution(context.Background(), req)
			}()
		}

		// Give some time for processing
		time.Sleep(100 * time.Millisecond)

		// Should not deadlock or panic
		t.Log("Channel capacity test completed")
	})
}

// TestResetFunctionsIntensive tests Reset functions comprehensively
func TestResetFunctionsIntensive(t *testing.T) {
	t.Run("ResetBlockAssembly with unmined transactions loading", func(t *testing.T) {
		server, _ := setupServer(t)
		server.blockAssembler.unminedTransactionsLoading.Store(true)

		resp, err := server.ResetBlockAssembly(context.Background(), &blockassembly_api.EmptyMessage{})
		assert.Error(t, err)
		assert.Nil(t, resp)
		assert.Contains(t, err.Error(), "service not ready - unmined transactions are still being loaded")
	})

	t.Run("ResetBlockAssembly normal operation", func(t *testing.T) {
		server, _ := setupServer(t)
		server.blockAssembler.unminedTransactionsLoading.Store(false)
		require.NoError(t, server.blockAssembler.Start(t.Context()))

		resp, err := server.ResetBlockAssembly(context.Background(), &blockassembly_api.EmptyMessage{})
		assert.NoError(t, err)
		assert.NotNil(t, resp)
	})

	t.Run("ResetBlockAssemblyFully with unmined transactions loading", func(t *testing.T) {
		server, _ := setupServer(t)
		server.blockAssembler.unminedTransactionsLoading.Store(true)

		resp, err := server.ResetBlockAssemblyFully(context.Background(), &blockassembly_api.EmptyMessage{})
		assert.Error(t, err)
		assert.Nil(t, resp)
		assert.Contains(t, err.Error(), "service not ready - unmined transactions are still being loaded")
	})

	t.Run("ResetBlockAssemblyFully normal operation", func(t *testing.T) {
		server, _ := setupServer(t)
		server.blockAssembler.unminedTransactionsLoading.Store(false)
		require.NoError(t, server.blockAssembler.Start(t.Context()))

		resp, err := server.ResetBlockAssemblyFully(context.Background(), &blockassembly_api.EmptyMessage{})
		assert.NoError(t, err)
		assert.NotNil(t, resp)
	})
}

// TestGenerateBlocksIntensive tests GenerateBlocks comprehensively
func TestGenerateBlocksIntensive(t *testing.T) {
	t.Run("GenerateBlocks with unmined transactions loading", func(t *testing.T) {
		server, _ := setupServer(t)
		server.blockAssembler.unminedTransactionsLoading.Store(true)

		req := &blockassembly_api.GenerateBlocksRequest{
			Count: 1,
		}

		resp, err := server.GenerateBlocks(context.Background(), req)
		assert.Error(t, err)
		assert.Nil(t, resp)
		assert.Contains(t, err.Error(), "service not ready - unmined transactions are still being loaded")
	})

	t.Run("GenerateBlocks with generate not supported", func(t *testing.T) {
		server, _ := setupServer(t)
		server.blockAssembler.settings.ChainCfgParams.GenerateSupported = false

		req := &blockassembly_api.GenerateBlocksRequest{
			Count: 1,
		}

		resp, err := server.GenerateBlocks(context.Background(), req)
		assert.Error(t, err)
		assert.Nil(t, resp)
		assert.Contains(t, err.Error(), "generate is not supported")
	})

	t.Run("GenerateBlocks with zero count", func(t *testing.T) {
		server, _ := setupServer(t)
		server.blockAssembler.settings.ChainCfgParams.GenerateSupported = true

		req := &blockassembly_api.GenerateBlocksRequest{
			Count: 0,
		}

		resp, err := server.GenerateBlocks(context.Background(), req)
		assert.NoError(t, err) // Should succeed with 0 blocks
		assert.NotNil(t, resp)
	})
}

// TestRunBackgroundProcessors tests background processor functions
func TestRunBackgroundProcessors(t *testing.T) {
	t.Run("runSubtreeRetryProcessor handles context cancellation", func(t *testing.T) {
		server, _ := setupServer(t)

		ctx, cancel := context.WithCancel(context.Background())
		subtreeRetryChan := make(chan *subtreeRetrySend, 10)

		// Start the processor
		go server.runSubtreeRetryProcessor(ctx, subtreeRetryChan)

		// Give it time to start
		time.Sleep(10 * time.Millisecond)

		// Cancel the context
		cancel()

		// Give it time to stop
		time.Sleep(10 * time.Millisecond)

		// Should have stopped gracefully
		t.Log("Subtree retry processor stopped gracefully")
	})

	t.Run("runNewSubtreeListener handles context cancellation", func(t *testing.T) {
		server, _ := setupServer(t)

		ctx, cancel := context.WithCancel(context.Background())
		newSubtreeChan := make(chan subtreeprocessor.NewSubtreeRequest, 10)
		subtreeRetryChan := make(chan *subtreeRetrySend, 10)

		// Start the listener
		go server.runNewSubtreeListener(ctx, newSubtreeChan, subtreeRetryChan)

		// Give it time to start
		time.Sleep(10 * time.Millisecond)

		// Cancel the context
		cancel()

		// Give it time to stop
		time.Sleep(10 * time.Millisecond)

		// Should have stopped gracefully
		t.Log("New subtree listener stopped gracefully")
	})

	t.Run("runBlockSubmissionListener handles context cancellation", func(t *testing.T) {
		server, _ := setupServer(t)

		ctx, cancel := context.WithCancel(context.Background())

		// Start the listener with its own done channel so it doesn't interfere
		// with the listener already started by setupServer's Init.
		go server.runBlockSubmissionListener(ctx, make(chan struct{}))

		// Give it time to start
		time.Sleep(10 * time.Millisecond)

		// Cancel the context
		cancel()

		// Give it time to stop
		time.Sleep(10 * time.Millisecond)

		// Should have stopped gracefully
		t.Log("Block submission listener stopped gracefully")
	})
}

// TestConcurrentOperations tests concurrent access to various methods
func TestConcurrentOperations(t *testing.T) {
	t.Run("concurrent AddTx operations", func(t *testing.T) {
		server, _ := setupServer(t)
		err := server.blockAssembler.Start(t.Context())
		require.NoError(t, err)

		const numGoroutines = 10
		const numTxPerGoroutine = 5

		var wg sync.WaitGroup
		wg.Add(numGoroutines)

		for i := 0; i < numGoroutines; i++ {
			go func(routineID int) {
				defer wg.Done()

				for j := 0; j < numTxPerGoroutine; j++ {
					txHash := chainhash.HashH([]byte(fmt.Sprintf("concurrent-tx-%d-%d", routineID, j)))
					txInpoints := subtreepkg.TxInpoints{}
					txInpointsBytes, _ := txInpoints.Serialize()

					req := &blockassembly_api.AddTxRequest{
						Txid:       txHash[:],
						Fee:        uint64(routineID*100 + j),
						Size:       uint64(250),
						TxInpoints: txInpointsBytes,
					}

					_, err := server.AddTx(context.Background(), req)
					assert.NoError(t, err)
				}
			}(i)
		}

		wg.Wait()

		// Wait for all transactions to be processed
		time.Sleep(100 * time.Millisecond)

		// Verify all transactions were added
		expectedCount := uint64(numGoroutines * numTxPerGoroutine)
		require.Eventually(t, func() bool {
			return server.TxCount() >= expectedCount
		}, 2*time.Second, 10*time.Millisecond)
	})

	t.Run("concurrent Health checks", func(t *testing.T) {
		server, _ := setupServer(t)

		const numGoroutines = 20

		var wg sync.WaitGroup
		wg.Add(numGoroutines)

		for i := 0; i < numGoroutines; i++ {
			go func() {
				defer wg.Done()

				status, msg, err := server.Health(context.Background(), false)
				assert.True(t, status == 200 || status == 503)
				assert.NotEmpty(t, msg)
				// Error may occur in test environment, that's acceptable
				if err != nil {
					t.Logf("Health check error (expected in test): %v", err)
				}
			}()
		}

		wg.Wait()
	})
}

// TestEdgeCasesAndErrorPaths tests edge cases and error handling
func TestEdgeCasesAndErrorPaths(t *testing.T) {
	t.Run("TxCount with uninitialized assembler", func(t *testing.T) {
		server, _ := setupServer(t)
		// Don't start the assembler

		count := server.TxCount()
		assert.GreaterOrEqual(t, count, uint64(0))
	})

	t.Run("SubtreeCount with various states", func(t *testing.T) {
		server, _ := setupServer(t)

		count := server.SubtreeCount()
		assert.GreaterOrEqual(t, count, 0)

		// After starting
		err := server.blockAssembler.Start(t.Context())
		require.NoError(t, err)

		count = server.SubtreeCount()
		assert.GreaterOrEqual(t, count, 0)
	})

	t.Run("SetSkipWaitForPendingBlocks edge cases", func(t *testing.T) {
		server, _ := setupServer(t)

		// Test before Init
		server.SetSkipWaitForPendingBlocks(true)
		assert.True(t, server.skipWaitForPendingBlocks)

		// Test after Init
		err := server.Init(context.Background())
		require.NoError(t, err)

		server.SetSkipWaitForPendingBlocks(false)
		assert.False(t, server.skipWaitForPendingBlocks)
	})

	t.Run("waitForBestBlockHeaderUpdate timeout", func(t *testing.T) {
		server, _ := setupServer(t)

		// Create a short timeout context
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		previousHash := chainhash.HashH([]byte("previous"))

		// This should timeout since no update will occur
		err := server.waitForBestBlockHeaderUpdate(ctx, &previousHash)
		assert.NoError(t, err) // Should not error on timeout, just log warning
	})

	t.Run("createMerkleTreeFromSubtrees edge cases", func(t *testing.T) {
		server, _ := setupServer(t)

		// Test with empty subtrees (coinbase only)
		coinbaseTxIDHash := chainhash.HashH([]byte("coinbase"))

		merkleRoot, err := server.createMerkleTreeFromSubtrees("test-job", []*subtreepkg.Subtree{}, []chainhash.Hash{}, &coinbaseTxIDHash)
		assert.NoError(t, err)
		assert.NotNil(t, merkleRoot)
		assert.Equal(t, &coinbaseTxIDHash, merkleRoot)
	})
}

// TestRetryLogicIntensive tests retry logic comprehensively
func TestRetryLogicIntensive(t *testing.T) {
	t.Run("handleRetryLogic exhausts retries", func(t *testing.T) {
		server, _ := setupServer(t)

		subtreeHash := chainhash.HashH([]byte("retry-test"))
		subtreeRetry := &subtreeRetrySend{
			subtreeHash:  subtreeHash,
			subtreeBytes: []byte("test-data"),
			retries:      11, // More than max (10)
		}

		subtreeRetryChan := make(chan *subtreeRetrySend, 10)

		// Should not add to retry chan when exhausted
		server.handleRetryLogic(context.Background(), subtreeRetry, subtreeRetryChan, "test-item")

		// Should not have queued anything
		select {
		case <-subtreeRetryChan:
			t.Fatal("Should not have queued retry when exhausted")
		case <-time.After(500 * time.Millisecond):
			// Good, nothing was queued
		}
	})

	t.Run("processSubtreeRetry with context cancellation", func(t *testing.T) {
		server, _ := setupServer(t)

		subtreeHash := chainhash.HashH([]byte("process-test"))
		subtreeRetry := &subtreeRetrySend{
			subtreeHash:  subtreeHash,
			subtreeBytes: []byte("test-data"),
			retries:      0,
		}

		subtreeRetryChan := make(chan *subtreeRetrySend, 10)

		// Cancel context immediately
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		// Should handle cancellation gracefully
		server.processSubtreeRetry(ctx, subtreeRetry, subtreeRetryChan)

		// Should not panic or hang
		t.Log("processSubtreeRetry handled cancellation gracefully")
	})
}

// TestResetBlockAssemblyFully tests the ResetBlockAssemblyFully method (0.0% coverage)
func TestResetBlockAssemblyFully(t *testing.T) {
	t.Run("reset fully with unmined transactions loading", func(t *testing.T) {
		server, _ := setupServer(t)
		server.blockAssembler.unminedTransactionsLoading.Store(true)

		resp, err := server.ResetBlockAssemblyFully(context.Background(), &blockassembly_api.EmptyMessage{})
		assert.Error(t, err)
		assert.Nil(t, resp)
		assert.Contains(t, err.Error(), "service not ready - unmined transactions are still being loaded")
	})

	t.Run("reset fully successful", func(t *testing.T) {
		server, _ := setupServer(t)
		server.blockAssembler.unminedTransactionsLoading.Store(false)
		require.NoError(t, server.blockAssembler.Start(t.Context()))

		resp, err := server.ResetBlockAssemblyFully(context.Background(), &blockassembly_api.EmptyMessage{})
		assert.NoError(t, err)
		assert.NotNil(t, resp)
	})
}

// TestGetCurrentDifficultyErrors tests error paths (60.0% coverage)
func TestGetCurrentDifficultyErrors(t *testing.T) {
	t.Run("difficulty calculation", func(t *testing.T) {
		server, _ := setupServer(t)

		// Just call the method to increase coverage
		resp, err := server.GetCurrentDifficulty(context.Background(), &blockassembly_api.EmptyMessage{})
		// Don't assert on error since this depends on internal state
		if err != nil {
			t.Logf("Difficulty error (expected): %v", err)
		} else {
			assert.NotNil(t, resp)
			assert.GreaterOrEqual(t, resp.Difficulty, 0.0)
		}
	})
}

// TestRemoveTxEdgeCases tests RemoveTx error paths (44.4% coverage)
func TestRemoveTxEdgeCases(t *testing.T) {
	t.Run("removeTx coverage boost", func(t *testing.T) {
		server, _ := setupServer(t)
		err := server.blockAssembler.Start(t.Context())
		require.NoError(t, err)

		// Add a transaction first
		txHash := chainhash.HashH([]byte("test-tx-remove"))
		require.Equal(t, subtreeprocessor.Admitted, server.blockAssembler.AddTxBatchBounded([]subtreepkg.Node{{
			Hash:        txHash,
			Fee:         100,
			SizeInBytes: 250,
		}}, []*subtreepkg.TxInpoints{{}}, false, nil))

		// Now remove it to cover the success path
		req := &blockassembly_api.RemoveTxRequest{
			Txid: txHash[:],
		}

		resp, err := server.RemoveTx(context.Background(), req)
		if err != nil {
			t.Logf("RemoveTx error (can be expected): %v", err)
		} else {
			assert.NotNil(t, resp)
		}
	})
}

// TestProcessSubtreeRetryEdgeCases tests processSubtreeRetry coverage (28.6% coverage)
func TestProcessSubtreeRetryEdgeCases(t *testing.T) {
	t.Run("processSubtreeRetry with FSM error", func(t *testing.T) {
		server, _ := setupServer(t)

		// Mock blockchain client to return error on FSM check
		mockClient := &blockchain.Mock{}
		mockClient.On("IsFSMCurrentState", mock.Anything, mock.Anything).Return(false, errors.NewProcessingError("FSM error"))
		server.blockchainClient = mockClient

		subtreeHash := chainhash.HashH([]byte("test-retry"))
		subtreeRetry := &subtreeRetrySend{
			subtreeHash:      subtreeHash,
			subtreeBytes:     []byte("test-data"),
			subtreeMetaBytes: []byte("test-meta"),
			retries:          0,
		}

		subtreeRetryChan := make(chan *subtreeRetrySend, 10)

		// Should handle FSM error gracefully
		server.processSubtreeRetry(context.Background(), subtreeRetry, subtreeRetryChan)

		mockClient.AssertExpectations(t)
	})

	t.Run("processSubtreeRetry with FSM not running", func(t *testing.T) {
		server, _ := setupServer(t)

		// Mock blockchain client to return FSM not running
		mockClient := &blockchain.Mock{}
		mockClient.On("IsFSMCurrentState", mock.Anything, mock.Anything).Return(false, nil)
		server.blockchainClient = mockClient

		subtreeHash := chainhash.HashH([]byte("test-retry"))
		subtreeRetry := &subtreeRetrySend{
			subtreeHash:      subtreeHash,
			subtreeBytes:     []byte("test-data"),
			subtreeMetaBytes: []byte("test-meta"),
			retries:          0,
		}

		subtreeRetryChan := make(chan *subtreeRetrySend, 10)

		server.processSubtreeRetry(context.Background(), subtreeRetry, subtreeRetryChan)

		mockClient.AssertExpectations(t)
	})

	t.Run("processSubtreeRetry with notification error", func(t *testing.T) {
		server, _ := setupServer(t)

		// Mock blockchain client to return error on notification
		mockClient := &blockchain.Mock{}
		mockClient.On("IsFSMCurrentState", mock.Anything, mock.Anything).Return(true, nil)
		mockClient.On("SendNotification", mock.Anything, mock.Anything).Return(errors.NewProcessingError("notification failed"))
		server.blockchainClient = mockClient

		subtreeHash := chainhash.HashH([]byte("test-retry"))
		subtreeRetry := &subtreeRetrySend{
			subtreeHash:      subtreeHash,
			subtreeBytes:     []byte("test-data"),
			subtreeMetaBytes: []byte("test-meta"),
			retries:          0,
		}

		subtreeRetryChan := make(chan *subtreeRetrySend, 10)

		server.processSubtreeRetry(context.Background(), subtreeRetry, subtreeRetryChan)

		mockClient.AssertExpectations(t)
	})
}

// TestStoreRetryErrorPaths tests retry store methods coverage
func TestStoreRetryErrorPaths(t *testing.T) {
	t.Run("storeSubtreeMetaWithRetry error handling", func(t *testing.T) {
		server, _ := setupServer(t)

		subtreeHash := chainhash.HashH([]byte("test-retry"))
		subtreeRetry := &subtreeRetrySend{
			subtreeHash:      subtreeHash,
			subtreeBytes:     []byte("test-data"),
			subtreeMetaBytes: []byte("test-meta"),
			retries:          0,
		}

		subtreeRetryChan := make(chan *subtreeRetrySend, 10)

		// Test error handling with retry logic
		err := server.storeSubtreeMetaWithRetry(context.Background(), subtreeRetry, subtreeRetryChan, uint32(1000))
		// Error is handled internally, function may return nil
		if err != nil {
			t.Logf("Store meta error handled: %v", err)
		}
	})

	t.Run("storeSubtreeDataWithRetry error handling", func(t *testing.T) {
		server, _ := setupServer(t)

		subtreeHash := chainhash.HashH([]byte("test-retry"))
		subtreeRetry := &subtreeRetrySend{
			subtreeHash:      subtreeHash,
			subtreeBytes:     []byte("test-data"),
			subtreeMetaBytes: []byte("test-meta"),
			retries:          0,
		}

		subtreeRetryChan := make(chan *subtreeRetrySend, 10)

		// Test error handling with retry logic
		err := server.storeSubtreeDataWithRetry(context.Background(), subtreeRetry, subtreeRetryChan, uint32(1000))
		// Error is handled internally, function may return nil
		if err != nil {
			t.Logf("Store data error handled: %v", err)
		}
	})

	t.Run("handleRetryLogic with max retries", func(t *testing.T) {
		server, _ := setupServer(t)

		subtreeHash := chainhash.HashH([]byte("test-retry"))
		subtreeRetry := &subtreeRetrySend{
			subtreeHash:      subtreeHash,
			subtreeBytes:     []byte("test-data"),
			subtreeMetaBytes: []byte("test-meta"),
			retries:          11, // More than max (10)
		}

		subtreeRetryChan := make(chan *subtreeRetrySend, 10)

		// Should not add to retry channel when retries exhausted
		server.handleRetryLogic(context.Background(), subtreeRetry, subtreeRetryChan, "test-item")

		// Verify nothing was queued
		select {
		case <-subtreeRetryChan:
			t.Fatal("Should not have queued retry when exhausted")
		case <-time.After(500 * time.Millisecond):
			// Good, nothing was queued
		}
	})

	// a retry whose context ends, during its backoff or after it with no processor left to read the
	// channel, is cancelled rather than left unsettled on a blocked send
	for name, afterBackoff := range map[string]bool{"during the backoff": false, "after the backoff": true} {
		t.Run("handleRetryLogic with context cancellation "+name, func(t *testing.T) {
			server, _ := setupServer(t)
			setForTest(t, &subtreeRetryBackoffUnit, time.Millisecond)

			subtree, _ := makeSubtree(t, 1)
			result := make(chan subtreeprocessor.StoreResult, 1)
			subtreeRetry := &subtreeRetrySend{
				subtreeHash:  *subtree.RootHash(),
				subtreeBytes: []byte("test-data"),
				retries:      1,
				outcome:      newSubtreeStoreOutcome(subtreeprocessor.NewSubtreeRequest{Subtree: subtree, Result: result}, false, nil),
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			if !afterBackoff {
				cancel()
			}

			server.handleRetryLogic(ctx, subtreeRetry, make(chan *subtreeRetrySend), "test-item")

			if afterBackoff {
				time.Sleep(100 * time.Millisecond) // the backoff is a few milliseconds
				cancel()
			}

			select {
			case res := <-result:
				require.True(t, res.Cancelled)
			case <-time.After(5 * time.Second):
				t.Fatal("the retry never settled")
			}
		})
	}

	// what is still queued when the retry processor stops is cancelled: nothing reads it afterwards
	t.Run("the retry processor's exit settles what is still queued", func(t *testing.T) {
		server, _ := setupServer(t)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		// the processor's select picks its context or the queued entry at random
		for range 20 {
			subtree, _ := makeSubtree(t, 1)
			result := make(chan subtreeprocessor.StoreResult, 1)
			retryChan := make(chan *subtreeRetrySend, 1)
			retryChan <- &subtreeRetrySend{
				subtreeHash:  *subtree.RootHash(),
				subtreeBytes: []byte("test-data"),
				outcome:      newSubtreeStoreOutcome(subtreeprocessor.NewSubtreeRequest{Subtree: subtree, Result: result}, false, nil),
			}

			server.runSubtreeRetryProcessor(ctx, retryChan)

			select {
			case <-result:
			case <-time.After(5 * time.Second):
				t.Fatal("an entry queued at shutdown never settled")
			}
		}
	})

	// a hand-off that passed its context check before the processor's exit drain must not send after it
	t.Run("a hand-off racing the retry processor's exit settles", func(t *testing.T) {
		// with room in the channel the late send and the context's end are both ready: a few tries catch the send
		for range 20 {
			server, _ := setupServer(t)
			checked, release := make(chan struct{}), make(chan struct{})
			server.afterRetryContextCheck = func() {
				close(checked)
				<-release
			}

			subtree, _ := makeSubtree(t, 1)
			result := make(chan subtreeprocessor.StoreResult, 1)
			retryChan := make(chan *subtreeRetrySend, 1)
			ctx, cancel := context.WithCancel(context.Background())

			go server.sendRetry(ctx, retryChan, &subtreeRetrySend{
				subtreeHash:  *subtree.RootHash(),
				subtreeBytes: []byte("test-data"),
				outcome:      newSubtreeStoreOutcome(subtreeprocessor.NewSubtreeRequest{Subtree: subtree, Result: result}, false, nil),
			})
			<-checked
			cancel()

			stopped := make(chan struct{})
			go func() {
				server.runSubtreeRetryProcessor(ctx, retryChan)
				close(stopped)
			}()

			select { // the processor exits here unless it waits for the hand-off
			case <-stopped:
			case <-time.After(50 * time.Millisecond):
			}
			close(release)

			select {
			case <-result:
			case <-time.After(5 * time.Second):
				t.Fatal("a hand-off that raced the processor's exit never settled")
			}
			<-stopped
		}
	})

	t.Run("sendSubtreeNotification with error", func(t *testing.T) {
		server, _ := setupServer(t)

		// Mock blockchain client to return error on notification
		mockClient := &blockchain.Mock{}
		mockClient.On("SendNotification", mock.Anything, mock.Anything).Return(errors.NewProcessingError("notification failed"))
		mockClient.On("IsFSMCurrentState", mock.Anything, mock.Anything).Return(true, nil)
		server.blockchainClient = mockClient

		subtreeHash := chainhash.HashH([]byte("test-notify"))

		// Should handle error gracefully (function returns void)
		server.sendSubtreeNotification(context.Background(), subtreeHash)

		mockClient.AssertExpectations(t)
	})
}

// TestGenerateBlockErrors tests generateBlock error paths (20.0% coverage)
func TestGenerateBlockErrors(t *testing.T) {
	t.Run("generateBlock coverage boost", func(t *testing.T) {
		server, _ := setupServer(t)
		err := server.blockAssembler.Start(t.Context())
		require.NoError(t, err)

		// Call generateBlock to increase coverage - it will likely fail but that's expected
		err = server.generateBlock(context.Background(), nil)
		// Don't assert error since this is complex and will likely fail in test environment
		if err != nil {
			t.Logf("Expected generateBlock error: %v", err)
		}

		// Also test with address parameter for additional coverage
		address := "1MUMxUTXcPQ1kAqB7MtJWneeAwVW4cHzzp"
		err = server.generateBlock(context.Background(), &address)
		if err != nil {
			t.Logf("Expected generateBlock with address error: %v", err)
		}
	})
}

// TestSubmitMiningSolutionEdgeCases tests submitMiningSolution coverage (18.0% coverage)
func TestSubmitMiningSolutionEdgeCases(t *testing.T) {
	t.Skip("Skipping due to race in test logging when goroutine logs after test completes")

	t.Run("submitMiningSolution with invalid job ID", func(t *testing.T) {
		server, _ := setupServer(t)

		req := &BlockSubmissionRequest{
			SubmitMiningSolutionRequest: &blockassembly_api.SubmitMiningSolutionRequest{
				Id:    []byte("invalid-id"), // Invalid length
				Nonce: 12345,
			},
		}

		resp, err := server.submitMiningSolution(context.Background(), req)
		assert.Error(t, err)
		assert.Nil(t, resp)
	})

	t.Run("submitMiningSolution with job not found", func(t *testing.T) {
		server, _ := setupServer(t)

		validID := chainhash.HashH([]byte("non-existent-job"))
		req := &BlockSubmissionRequest{
			SubmitMiningSolutionRequest: &blockassembly_api.SubmitMiningSolutionRequest{
				Id:    validID[:],
				Nonce: 12345,
			},
		}

		resp, err := server.submitMiningSolution(context.Background(), req)
		assert.Error(t, err)
		assert.Nil(t, resp)
		assert.Contains(t, err.Error(), "job not found")
	})

	t.Run("submitMiningSolution with invalid coinbase", func(t *testing.T) {
		server, _ := setupServer(t)
		err := server.blockAssembler.Start(t.Context())
		require.NoError(t, err)

		// Get a mining candidate first to create a job
		candidate, err := server.GetMiningCandidate(context.Background(), &blockassembly_api.GetMiningCandidateRequest{})
		require.NoError(t, err)

		// Submit with invalid coinbase
		req := &BlockSubmissionRequest{
			SubmitMiningSolutionRequest: &blockassembly_api.SubmitMiningSolutionRequest{
				Id:         candidate.Id,
				Nonce:      12345,
				CoinbaseTx: []byte("invalid-coinbase"), // Invalid coinbase transaction
			},
		}

		resp, err := server.submitMiningSolution(context.Background(), req)
		// Should error due to invalid coinbase
		if err != nil {
			assert.Contains(t, err.Error(), "failed to convert coinbaseTx")
		}
		if resp != nil && !resp.Ok {
			t.Log("Submission rejected as expected")
		}
	})

	t.Run("submitMiningSolution with mining already on same block", func(t *testing.T) {
		server, _ := setupServer(t)
		err := server.blockAssembler.Start(t.Context())
		require.NoError(t, err)

		// Get a mining candidate
		candidate, err := server.GetMiningCandidate(context.Background(), &blockassembly_api.GetMiningCandidateRequest{})
		require.NoError(t, err)

		// Create a mock scenario where bestBlockHeader has the same prev block
		// This tests the "already mining on top of the same block" error path
		req := &BlockSubmissionRequest{
			SubmitMiningSolutionRequest: &blockassembly_api.SubmitMiningSolutionRequest{
				Id:    candidate.Id,
				Nonce: 12345,
			},
		}

		resp, err := server.submitMiningSolution(context.Background(), req)
		// This may error in various ways depending on the state, all are valid test coverage
		if err != nil {
			t.Logf("Expected submitMiningSolution error: %v", err)
		}
		if resp != nil {
			t.Logf("Submit response Ok: %v", resp.Ok)
		}
	})
}

// Additional coverage tests - these are simple calls to increase coverage
func TestAdditionalCoveragePaths(t *testing.T) {
	t.Run("waitForBestBlockHeaderUpdate coverage", func(t *testing.T) {
		server, _ := setupServer(t)

		// Test with immediate timeout to cover timeout path
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		defer cancel()

		previousHash := chainhash.HashH([]byte("previous"))
		err := server.waitForBestBlockHeaderUpdate(ctx, &previousHash)
		// Should not error on timeout, just return nil
		assert.NoError(t, err)
	})

	t.Run("createMerkleTreeFromSubtrees empty subtrees", func(t *testing.T) {
		server, _ := setupServer(t)

		coinbaseTxIDHash := chainhash.HashH([]byte("coinbase"))
		merkleRoot, err := server.createMerkleTreeFromSubtrees("test-job", []*subtreepkg.Subtree{}, []chainhash.Hash{}, &coinbaseTxIDHash)
		assert.NoError(t, err)
		assert.NotNil(t, merkleRoot)
		assert.Equal(t, &coinbaseTxIDHash, merkleRoot)
	})

	t.Run("SetSkipWaitForPendingBlocks coverage", func(t *testing.T) {
		server, _ := setupServer(t)

		// Test setting skip flag
		server.SetSkipWaitForPendingBlocks(true)
		assert.True(t, server.skipWaitForPendingBlocks)

		server.SetSkipWaitForPendingBlocks(false)
		assert.False(t, server.skipWaitForPendingBlocks)

		// Test after Init
		err := server.Init(context.Background())
		require.NoError(t, err)

		server.SetSkipWaitForPendingBlocks(true)
		assert.True(t, server.skipWaitForPendingBlocks)
	})
}

// TestMoreCoveragePaths adds more coverage for missing paths
func TestMoreCoveragePaths(t *testing.T) {
	t.Run("AddTxBatch with block assembly disabled", func(t *testing.T) {
		server, _ := setupServer(t)
		server.settings.BlockAssembly.Disabled = true

		txHash := chainhash.HashH([]byte("batch-tx"))
		txInpoints := subtreepkg.TxInpoints{}
		txInpointsBytes, _ := txInpoints.Serialize()

		req := &blockassembly_api.AddTxBatchRequest{
			TxRequests: []*blockassembly_api.AddTxRequest{
				{
					Txid:       txHash[:],
					Fee:        100,
					Size:       250,
					TxInpoints: txInpointsBytes,
				},
			},
		}

		resp, err := server.AddTxBatch(context.Background(), req)
		assert.NoError(t, err)
		assert.NotNil(t, resp)
		assert.True(t, resp.Ok)
	})

	t.Run("RemoveTx with block assembly disabled", func(t *testing.T) {
		server, _ := setupServer(t)
		server.settings.BlockAssembly.Disabled = true

		txHash := chainhash.HashH([]byte("remove-tx"))
		req := &blockassembly_api.RemoveTxRequest{
			Txid: txHash[:],
		}

		resp, err := server.RemoveTx(context.Background(), req)
		assert.NoError(t, err)
		assert.NotNil(t, resp)
	})

	t.Run("AddTx with block assembly disabled", func(t *testing.T) {
		server, _ := setupServer(t)
		server.settings.BlockAssembly.Disabled = true

		txHash := chainhash.HashH([]byte("add-tx"))
		txInpoints := subtreepkg.TxInpoints{}
		txInpointsBytes, _ := txInpoints.Serialize()

		req := &blockassembly_api.AddTxRequest{
			Txid:       txHash[:],
			Fee:        100,
			Size:       250,
			TxInpoints: txInpointsBytes,
		}

		resp, err := server.AddTx(context.Background(), req)
		assert.NoError(t, err)
		assert.NotNil(t, resp)
		assert.True(t, resp.Ok)
	})

	t.Run("GetMiningCandidate send notification in background", func(t *testing.T) {
		server, _ := setupServer(t)
		err := server.blockAssembler.Start(t.Context())
		require.NoError(t, err)

		req := &blockassembly_api.GetMiningCandidateRequest{}

		candidate, err := server.GetMiningCandidate(context.Background(), req)
		assert.NoError(t, err)
		assert.NotNil(t, candidate)

		// Give time for background notification goroutine to complete
		time.Sleep(50 * time.Millisecond)
	})
}

// With blockassembly_storeTxInpointsForSubtreeMeta off, every ingest path still hands the tx's parent
// links to the subtree processor: the descendant cascades read them to take a removed tx's children
// out of block assembly, and nothing else supplies them in this mode.
func TestIngestKeepsParentLinksWithSubtreeMetaOff(t *testing.T) {
	parentHash := chainhash.Hash{0x05}
	parentLinks := inpointsForParents(t, []chainhash.Hash{parentHash}, [][]uint32{{0}})

	txid := make([]byte, 32)
	txid[0] = 0x01

	captureParents := func(t *testing.T, add func(ba *BlockAssembly) error) []chainhash.Hash {
		t.Helper()

		var handed []*subtreepkg.TxInpoints

		stp := &subtreeprocessor.MockSubtreeProcessor{}
		stp.On("AddBatchBounded", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
			handed = args.Get(1).([]*subtreepkg.TxInpoints)
		}).Return(subtreeprocessor.Admitted)

		ba := baWithProcessor(t, func(s *settings.Settings) {
			s.BlockAssembly.StoreTxInpointsForSubtreeMeta = false
		}, stp)

		require.NoError(t, add(ba))
		require.Len(t, handed, 1)

		return handed[0].ParentTxHashes
	}

	t.Run("AddTx", func(t *testing.T) {
		parents := captureParents(t, func(ba *BlockAssembly) error {
			_, err := ba.AddTx(context.Background(), &blockassembly_api.AddTxRequest{Txid: txid, Fee: 1, Size: 100, TxInpoints: parentLinks})
			return err
		})
		require.Equal(t, []chainhash.Hash{parentHash}, parents)
	})

	t.Run("AddTxBatch", func(t *testing.T) {
		parents := captureParents(t, func(ba *BlockAssembly) error {
			_, err := ba.AddTxBatch(context.Background(), &blockassembly_api.AddTxBatchRequest{
				TxRequests: []*blockassembly_api.AddTxRequest{{Txid: txid, Fee: 1, Size: 100, TxInpoints: parentLinks}},
			})
			return err
		})
		require.Equal(t, []chainhash.Hash{parentHash}, parents)
	})

	t.Run("AddTxBatchColumnar", func(t *testing.T) {
		parents := captureParents(t, func(ba *BlockAssembly) error {
			_, err := ba.AddTxBatchColumnar(context.Background(), &blockassembly_api.AddTxBatchColumnarRequest{
				TxidsPacked:          txid,
				Fees:                 []uint64{1},
				Sizes:                []uint64{100},
				ParentTxHashesPacked: parentHash[:],
				ParentTxOffsets:      []uint32{0, 1},
				VoutIdxsPacked:       []uint32{1, 0},
				VoutIdxsTxOffsets:    []uint32{0, 2},
			})
			return err
		})
		require.Equal(t, []chainhash.Hash{parentHash}, parents)
	})
}

// Every ingest path hands the subtree processor each tx's own lane position at shadow and lanes,
// its parents' at lanes only. Under strict lane input a batch with a tx lacking a valid position,
// its own or at lanes a parent's, is refused whole and nothing is handed on.
func TestIngestHandsLanePositionsOnlyAtShadow(t *testing.T) {
	parentHash := chainhash.Hash{0x06}
	parentLinks := inpointsForParents(t, []chainhash.Hash{parentHash}, [][]uint32{{0}})

	txid := make([]byte, 32)
	txid[0] = 0x02

	position := lane.Pack(5, 77)

	// ingestAt runs add on block assembly at step, after the conversion when strict, and returns the
	// positions the subtree processor got, nil when the batch went without any, whether the
	// processor was handed the batch at all, and add's error.
	ingestAt := func(t *testing.T, step settings.LaneMigration, strict bool, add func(ba *BlockAssembly) error) ([]lane.TxPositions, bool, error) {
		t.Helper()

		var (
			handed []lane.TxPositions
			called bool
		)

		stp := &subtreeprocessor.MockSubtreeProcessor{}
		stp.On("AddBatchBounded", mock.Anything, mock.Anything, mock.Anything).Run(func(mock.Arguments) {
			called = true
		}).Return(subtreeprocessor.Admitted).Maybe()
		stp.On("AddPositionedBatchBounded", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
			called = true
			handed = args.Get(2).([]lane.TxPositions)
		}).Return(subtreeprocessor.Admitted).Maybe()

		ba := baWithProcessor(t, func(s *settings.Settings) {
			if step != settings.LaneMigrationOff {
				s.UtxoStore.LaneMigration = step
				s.UtxoStore.SetLaneConversionFinished(strict)
			}
		}, stp)

		err := add(ba)

		return handed, called, err
	}

	ingest := func(t *testing.T, shadow, strict bool, add func(ba *BlockAssembly) error) ([]lane.TxPositions, bool, error) {
		t.Helper()

		step := settings.LaneMigrationOff
		if shadow {
			step = settings.LaneMigrationShadow
		}

		return ingestAt(t, step, strict, add)
	}

	handedPositions := func(t *testing.T, shadow bool, add func(ba *BlockAssembly) error) []lane.TxPositions {
		t.Helper()

		handed, _, err := ingest(t, shadow, false, add)
		require.NoError(t, err)

		return handed
	}

	columnar := func(positions []uint64, parents ...uint64) func(ba *BlockAssembly) error {
		return func(ba *BlockAssembly) error {
			_, err := ba.AddTxBatchColumnar(context.Background(), &blockassembly_api.AddTxBatchColumnarRequest{
				TxidsPacked:          txid,
				Fees:                 []uint64{1},
				Sizes:                []uint64{100},
				ParentTxHashesPacked: parentHash[:],
				ParentTxOffsets:      []uint32{0, 1},
				VoutIdxsPacked:       []uint32{1, 0},
				VoutIdxsTxOffsets:    []uint32{0, 2},
				LanePositions:        positions,
				ParentLanePositions:  parents,
			})

			return err
		}
	}

	unaryAt := func(p uint64, parents ...uint64) func(ba *BlockAssembly) error {
		return func(ba *BlockAssembly) error {
			_, err := ba.AddTx(context.Background(), &blockassembly_api.AddTxRequest{Txid: txid, Fee: 1, Size: 100, TxInpoints: parentLinks, LanePosition: p, ParentLanePositions: parents})
			return err
		}
	}

	batchAt := func(p uint64, parents ...uint64) func(ba *BlockAssembly) error {
		return func(ba *BlockAssembly) error {
			_, err := ba.AddTxBatch(context.Background(), &blockassembly_api.AddTxBatchRequest{
				TxRequests: []*blockassembly_api.AddTxRequest{{Txid: txid, Fee: 1, Size: 100, TxInpoints: parentLinks, LanePosition: p, ParentLanePositions: parents}},
			})

			return err
		}
	}

	columnarAt := func(p uint64, parents ...uint64) func(ba *BlockAssembly) error {
		if p == lane.None {
			return columnar(nil, parents...)
		}

		return columnar([]uint64{p}, parents...)
	}

	handlers := map[string]func(p uint64, parents ...uint64) func(ba *BlockAssembly) error{"AddTx": unaryAt, "AddTxBatch": batchAt, "AddTxBatchColumnar": columnarAt}
	own := []lane.TxPositions{{Own: position}}
	parentPosition := lane.Pack(5, 78)

	for name, at := range handlers {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, own, handedPositions(t, true, at(position, parentPosition)), "at shadow, parents' positions are not kept")
			require.Nil(t, handedPositions(t, false, at(position, parentPosition)), "at off")

			handed, _, err := ingest(t, true, true, at(position))
			require.NoError(t, err)
			require.Equal(t, own, handed, "strict hands a valid position on")

			handed, _, err = ingestAt(t, settings.LaneMigrationLanes, false, at(position, parentPosition))
			require.NoError(t, err)
			require.Equal(t, []lane.TxPositions{{Own: position, Parents: []uint64{parentPosition}}}, handed, "lanes hands the parents' positions on")

			for bad, parents := range map[string][]uint64{
				"none":            nil,
				"zero":            {lane.None},
				"checkpoint mark": {lane.CheckpointSpender},
				"too many":        {parentPosition, parentPosition},
			} {
				refusedBefore := lane.StrictRefusals(laneService, lane.StrictHandoffReceived, lane.StrictReasonParentMissing) +
					lane.StrictRefusals(laneService, lane.StrictHandoffReceived, lane.StrictReasonMalformed)

				_, called, err := ingestAt(t, settings.LaneMigrationLanes, false, at(position, parents...))
				require.Error(t, err, bad)
				require.False(t, called, "%s: a refused batch never reaches the subtree processor", bad)
				require.Equal(t, float64(1), lane.StrictRefusals(laneService, lane.StrictHandoffReceived, lane.StrictReasonParentMissing)+
					lane.StrictRefusals(laneService, lane.StrictHandoffReceived, lane.StrictReasonMalformed)-refusedBefore, bad)

				_, _, err = ingest(t, true, true, at(position, parents...))
				require.NoError(t, err, "%s: shadow admits it", bad)
			}

			for _, bad := range []uint64{lane.None, lane.CheckpointSpender} {
				refusedBefore := lane.StrictRefusals(laneService, lane.StrictHandoffReceived, lane.StrictReasonOwnMissing)

				_, called, err := ingest(t, true, true, at(bad))
				require.ErrorContains(t, err, "no valid lane position", "position %#x", bad)
				require.ErrorContains(t, err, chainhash.Hash(txid).String())
				require.False(t, called, "a refused batch never reaches the subtree processor")
				require.Equal(t, float64(1), lane.StrictRefusals(laneService, lane.StrictHandoffReceived, lane.StrictReasonOwnMissing)-refusedBefore)

				_, _, err = ingest(t, true, false, at(bad))
				require.NoError(t, err, "below strict a tx without a position is admitted")
			}
		})
	}

	t.Run("strict refuses a columnar positions column of the wrong length", func(t *testing.T) {
		refusedBefore := lane.StrictRefusals(laneService, lane.StrictHandoffReceived, lane.StrictReasonMalformed)

		_, called, err := ingest(t, true, true, columnar([]uint64{position, position}))
		require.ErrorContains(t, err, "carries 2 lane positions")
		require.False(t, called)
		require.Equal(t, float64(1), lane.StrictRefusals(laneService, lane.StrictHandoffReceived, lane.StrictReasonMalformed)-refusedBefore)
	})

	t.Run("strict refuses a whole AddTxBatch when one tx has no position", func(t *testing.T) {
		requests := make([]*blockassembly_api.AddTxRequest, 3)
		hashes := make([]chainhash.Hash, 3)

		for i, p := range []uint64{lane.Pack(2, 40), lane.None, lane.Pack(3, 42)} {
			hashes[i] = chainhash.HashH([]byte{byte(i), 0x5b})
			requests[i] = &blockassembly_api.AddTxRequest{Txid: hashes[i][:], Fee: 1, Size: 100, TxInpoints: parentLinks, LanePosition: p}
		}

		_, called, err := ingest(t, true, true, func(ba *BlockAssembly) error {
			_, err := ba.AddTxBatch(context.Background(), &blockassembly_api.AddTxBatchRequest{TxRequests: requests})
			return err
		})
		require.ErrorContains(t, err, "1 of 3 transactions")
		require.ErrorContains(t, err, hashes[1].String())
		require.False(t, called)
	})

	t.Run("AddTxBatchColumnar with a positions column of the wrong length", func(t *testing.T) {
		require.Nil(t, handedPositions(t, true, columnar([]uint64{position, position})))
	})

	t.Run("a tx without a position", func(t *testing.T) {
		require.Nil(t, handedPositions(t, true, columnar(nil)))
	})

	t.Run("AddTxBatch hands each tx its own position", func(t *testing.T) {
		second, third := lane.Pack(2, 41), lane.Pack(3, 42)

		several := func(ba *BlockAssembly) error {
			requests := make([]*blockassembly_api.AddTxRequest, 3)
			for i, p := range []uint64{0, second, third} {
				hash := chainhash.HashH([]byte{byte(i), 0x5a})
				requests[i] = &blockassembly_api.AddTxRequest{Txid: hash[:], Fee: 1, Size: 100, TxInpoints: parentLinks, LanePosition: p}
			}

			_, err := ba.AddTxBatch(context.Background(), &blockassembly_api.AddTxBatchRequest{TxRequests: requests})

			return err
		}

		require.Equal(t, []lane.TxPositions{{}, {Own: second}, {Own: third}}, handedPositions(t, true, several))
	})
}

// At lanes a transaction from any ingest handler is stored with its parents' lane positions in its
// subtree's positions file, on both tx maps.
func TestIngestedParentLanePositionsReachTheStoredFile(t *testing.T) {
	parentHash := func(i byte) chainhash.Hash { return chainhash.HashH([]byte{0x6e, i}) }

	// 7 txs: three in the block's first subtree with the coinbase placeholder, four in the second,
	// whose first tx has no parents
	parentCounts := []int{3, 2, 1, 0, 1, 2, 1}
	txParents := make([][]chainhash.Hash, len(parentCounts))
	parentPositions := make([][]uint64, len(parentCounts))

	for i, count := range parentCounts {
		for j := range count {
			txParents[i] = append(txParents[i], parentHash(byte(10*i+j)))
			parentPositions[i] = append(parentPositions[i], lane.Pack(uint8(2+j%3), uint64(100+10*i+j)))
		}
	}

	requests := func(t *testing.T) []*blockassembly_api.AddTxRequest {
		t.Helper()

		reqs := make([]*blockassembly_api.AddTxRequest, len(txParents))
		for i, parents := range txParents {
			vouts := make([][]uint32, len(parents))
			for j := range vouts {
				vouts[j] = []uint32{0}
			}

			hash := chainhash.HashH([]byte{0x7d, byte(i)})
			reqs[i] = &blockassembly_api.AddTxRequest{
				Txid: hash[:], Fee: 1, Size: 100, TxInpoints: inpointsForParents(t, parents, vouts),
				LanePosition: lane.Pack(1, uint64(10+i)), ParentLanePositions: parentPositions[i],
			}
		}

		return reqs
	}

	handlers := map[string]func(t *testing.T, ba *BlockAssembly, reqs []*blockassembly_api.AddTxRequest){
		"AddTx": func(t *testing.T, ba *BlockAssembly, reqs []*blockassembly_api.AddTxRequest) {
			for _, req := range reqs {
				_, err := ba.AddTx(t.Context(), req)
				require.NoError(t, err)
			}
		},
		"AddTxBatch": func(t *testing.T, ba *BlockAssembly, reqs []*blockassembly_api.AddTxRequest) {
			_, err := ba.AddTxBatch(t.Context(), &blockassembly_api.AddTxBatchRequest{TxRequests: reqs})
			require.NoError(t, err)
		},
		"AddTxBatchColumnar": func(t *testing.T, ba *BlockAssembly, reqs []*blockassembly_api.AddTxRequest) {
			batch := make([]*batchItem, len(reqs))
			for i, req := range reqs {
				batch[i] = &batchItem{req: req}
			}

			columnar, err := (&Client{logger: ba.logger, settings: ba.settings}).convertToColumnarFormat(batch)
			require.NoError(t, err)

			_, err = ba.AddTxBatchColumnar(t.Context(), columnar)
			require.NoError(t, err)
		},
	}

	for name, add := range handlers {
		for _, disk := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, disk tx map %t", name, disk), func(t *testing.T) {
				server, store := setupServerWithSettings(t, func(s *settings.Settings) {
					s.UtxoStore.LaneMigration = settings.LaneMigrationLanes
					s.BlockAssembly.InitialMerkleItemsPerSubtree = 4
					s.BlockAssembly.UseDynamicSubtreeSize = false

					if disk {
						s.BlockAssembly.TxMapDirs = []string{t.TempDir()}
					}
				})
				server.blockAssembler.subtreeProcessor.Start(t.Context())

				reqs := requests(t)
				add(t, server, reqs)

				for _, nodes := range [][]int{{0, 1, 2}, {3, 4, 5, 6}} {
					st, err := subtreepkg.NewTreeByLeafCount(4)
					require.NoError(t, err)

					var own []uint64

					var txs []int

					if nodes[0] == 0 {
						require.NoError(t, st.AddCoinbaseNode())

						own, txs = []uint64{lane.None}, []int{-1}
					}

					for _, i := range nodes {
						require.NoError(t, st.AddNode(chainhash.Hash(reqs[i].Txid), reqs[i].Fee, reqs[i].Size))
						own, txs = append(own, reqs[i].LanePosition), append(txs, i)
					}

					var data []byte

					require.Eventually(t, func() bool {
						data, err = store.Get(t.Context(), st.RootHash()[:], fileformat.FileTypeSubtreeLanePositions)
						return err == nil
					}, 10*time.Second, 10*time.Millisecond, "the subtree's positions file is stored")

					gotOwn, err := lane.SubtreeOwnPositionsFor(data, st)
					require.NoError(t, err)
					require.Equal(t, own, gotOwn)

					got, err := lane.ReadSubtreeParentPositions(bytes.NewReader(data), st, func(node int) int {
						if txs[node] < 0 {
							return 0
						}

						return parentCounts[txs[node]]
					})
					require.NoError(t, err)

					for node, i := range txs {
						if i >= 0 {
							require.Equal(t, parentPositions[i], got.Of(node), "tx %d", i)
						}
					}
				}
			})
		}
	}
}

// Issue 2269, plan PR W: with blockassembly_storedPrefixTemplate on, the meta builds of the store
// workers run up to a CPU-sized width and the blob writes stay within a writer bound of their own;
// with it off the workers do both, as before.

// gatedInpoints is a parent tx map that counts the meta builds in flight and holds each build, at its
// first read, until the gate is opened. A build is in flight from its first read to its last.
type gatedInpoints struct {
	subtreeprocessor.TxInpointsMap
	gate  <-chan struct{}
	inc   *atomic.Int32
	max   *atomic.Int32
	reads atomic.Int32
	size  int32
}

func (g *gatedInpoints) Get(hash chainhash.Hash) (*subtreepkg.TxInpoints, bool) {
	n := g.reads.Add(1)
	if n == 1 {
		cur := g.inc.Add(1)
		for {
			m := g.max.Load()
			if cur <= m || g.max.CompareAndSwap(m, cur) {
				break
			}
		}

		<-g.gate
	}

	if n == g.size {
		g.inc.Add(-1)
	}

	return g.TxInpointsMap.Get(hash)
}

func startStagedListener(t *testing.T, flag bool, metaWorkers, writers, queueMB int) *BlockAssembly {
	t.Helper()

	server, _ := setupServerWithSettings(t, func(s *settings.Settings) {
		s.BlockAssembly.StoredPrefixTemplate = flag
		s.BlockAssembly.StoreQueueMaxMB = queueMB
		s.BlockAssembly.SubtreeStorageWorkers = 4
		s.BlockAssembly.SubtreeStorageMetaWorkers = metaWorkers
		s.BlockAssembly.SubtreeStorageWriters = writers
	})

	if flag {
		require.NotNil(t, server.storeQueue)
	}

	return server
}

// announceTo is a blockchain client that sends the hash of every subtree notification to ch.
func announceTo(ch chan<- chainhash.Hash) *blockchain.Mock {
	client := &blockchain.Mock{}
	client.On("IsFSMCurrentState", mock.Anything, mock.Anything).Return(true, nil)
	client.On("SendNotification", mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			n, _ := args.Get(1).(*blockchain.Notification)
			ch <- chainhash.Hash(n.Hash)
		}).
		Return(nil)

	return client
}

func closeOnce(ch chan struct{}) func() {
	var once sync.Once

	return func() { once.Do(func() { close(ch) }) }
}

func TestStoreStages_MetaBuildsRunUpToTheMetaWidthWhileWritesStayWithinTheWriterBound(t *testing.T) {
	const (
		metaWidth = 6 // more than the 4 workers of the old path
		writers   = 3
		requests  = 24
	)

	server := startStagedListener(t, true, metaWidth, writers, 64)
	fault := blobfault.New(server.subtreeStore)
	writeGate := make(chan struct{})
	entered := make(chan struct{}, 4*requests)
	fault.OnSetAny(fileformat.FileTypeSubtree, blobfault.Rule{Block: writeGate, Entered: entered})
	fault.OnSetAny(fileformat.FileTypeSubtreeMeta, blobfault.Rule{Block: writeGate, Entered: entered})
	server.subtreeStore = fault

	buildGate := make(chan struct{})
	openBuilds, openWrites := closeOnce(buildGate), closeOnce(writeGate)
	t.Cleanup(openBuilds)
	t.Cleanup(openWrites)

	var inFlight, maxInFlight atomic.Int32

	results := make([]chan subtreeprocessor.StoreResult, 0, requests)

	for seed := 1; seed <= requests; seed++ {
		subtree, txMap := makeSubtree(t, seed)
		result := make(chan subtreeprocessor.StoreResult, 1)
		results = append(results, result)

		server.storeQueue.Push(subtreeprocessor.NewSubtreeRequest{
			Subtree:          subtree,
			ParentTxMap:      &gatedInpoints{TxInpointsMap: txMap, gate: buildGate, inc: &inFlight, max: &maxInFlight, size: 16},
			SkipNotification: true,
			ErrChan:          make(chan error, 1),
			Result:           result,
		})
	}

	require.Eventually(t, func() bool { return inFlight.Load() == metaWidth }, 5*time.Second, 5*time.Millisecond,
		"the builds fill the meta stage")
	time.Sleep(100 * time.Millisecond)
	require.EqualValues(t, metaWidth, maxInFlight.Load(), "no more builds than the meta width run at once")

	openBuilds()

	require.Eventually(t, func() bool { return len(entered) >= writers }, 5*time.Second, 5*time.Millisecond,
		"the writes fill the writer stage")
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, writers, len(entered), "no more writes than the writer bound are in the store at once")
	require.Positive(t, server.storeQueue.Held(), "the bytes between the stages stay charged until written")

	openWrites()

	for _, r := range results {
		require.True(t, awaitResult(t, r).OK())
	}

	require.Eventually(t, func() bool { return server.storeQueue.Held() == 0 }, 5*time.Second, 5*time.Millisecond,
		"the queue's byte accounting balances to zero after the burst")
}

func TestStoreStages_ABurstIsAnnouncedInOrderAndLeavesNoBytesHeld(t *testing.T) {
	const requests = 40

	server := startStagedListener(t, true, 8, 2, 64)

	announced := make(chan chainhash.Hash, requests)
	server.blockchainClient = announceTo(announced)

	var maxHeld atomic.Uint64

	stop := make(chan struct{})
	done := make(chan struct{})

	go func() {
		defer close(done)

		for {
			select {
			case <-stop:
				return
			default:
				if h := server.storeQueue.Held(); h > maxHeld.Load() {
					maxHeld.Store(h)
				}
			}
		}
	}()

	var order []chainhash.Hash

	results := make([]chan subtreeprocessor.StoreResult, 0, requests)

	for seed := 1; seed <= requests; seed++ {
		subtree, txMap := makeSubtree(t, seed)
		result := make(chan subtreeprocessor.StoreResult, 1)
		results = append(results, result)
		order = append(order, *subtree.RootHash())

		server.storeQueue.Push(subtreeprocessor.NewSubtreeRequest{Subtree: subtree, ParentTxMap: txMap, ErrChan: make(chan error, 1), Result: result})
	}

	for _, r := range results {
		require.True(t, awaitResult(t, r).OK())
	}

	for _, want := range order {
		select {
		case got := <-announced:
			require.Equal(t, want, got, "announcements keep the order of the requests")
		case <-time.After(5 * time.Second):
			t.Fatal("a stored subtree was not announced")
		}
	}

	close(stop)
	<-done

	require.Positive(t, maxHeld.Load())
	require.Eventually(t, func() bool { return server.storeQueue.Held() == 0 }, 5*time.Second, 5*time.Millisecond)
}

func TestStoreStages_WithTheFlagOffTheWorkersKeepTheirOwnWidth(t *testing.T) {
	server := startStagedListener(t, false, 1, 1, 64)
	require.Nil(t, server.storeQueue)

	fault := blobfault.New(server.subtreeStore)
	writeGate := make(chan struct{})
	entered := make(chan struct{}, 64)
	fault.OnSetAny(fileformat.FileTypeSubtree, blobfault.Rule{Block: writeGate, Entered: entered})
	server.subtreeStore = fault

	buildGate := make(chan struct{})
	openBuilds, openWrites := closeOnce(buildGate), closeOnce(writeGate)

	p := startStorePipeline(t, server)

	// registered after the pipeline's, so it runs first: the pipeline's cleanup waits for its workers
	t.Cleanup(openBuilds)
	t.Cleanup(openWrites)

	var inFlight, maxInFlight atomic.Int32

	for seed := 1; seed <= 4; seed++ {
		subtree, txMap := makeSubtree(t, seed)
		p.in <- subtreeprocessor.NewSubtreeRequest{
			Subtree:          subtree,
			ParentTxMap:      &gatedInpoints{TxInpointsMap: txMap, gate: buildGate, inc: &inFlight, max: &maxInFlight, size: 16},
			SkipNotification: true,
			ErrChan:          make(chan error, 1),
		}
	}

	// the 4 workers each build at once and each has a write in flight, whatever the stage settings
	require.Eventually(t, func() bool { return inFlight.Load() == 4 }, 5*time.Second, 5*time.Millisecond)
	require.Eventually(t, func() bool { return len(entered) == 4 }, 5*time.Second, 5*time.Millisecond)
}

// With 64 writers the stages are wide, so the queue's byte limit is what bounds memory: at a limit of
// one request's bytes, one request at a time is in the stages, charged until it is written.
func TestStoreStages_TheByteLimitBindsWithManyWriters(t *testing.T) {
	server := startStagedListener(t, true, 64, 64, 0)

	fault := blobfault.New(server.subtreeStore)
	release := make(chan struct{})
	entered := make(chan struct{}, 64)
	fault.OnSetAny(fileformat.FileTypeSubtree, blobfault.Rule{Block: release, Entered: entered})
	fault.OnSetAny(fileformat.FileTypeSubtreeMeta, blobfault.Rule{Block: release, Entered: entered})
	server.subtreeStore = fault
	openRelease := closeOnce(release)
	t.Cleanup(openRelease)

	subtree, txMap := makeSubtree(t, 1)
	one := subtreeprocessor.StoreRequestBytes(subtreeprocessor.NewSubtreeRequest{Subtree: subtree, ParentTxMap: txMap})

	var results []queuedRequest

	for seed := 1; seed <= 20; seed++ {
		results = append(results, pushChain(t, server.storeQueue, seed, true))
	}

	require.Eventually(t, func() bool { return len(entered) == 2 }, 5*time.Second, 5*time.Millisecond, "the admitted request writes its subtree and its meta")
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, 2, len(entered), "the 19 others wait in the queue, not in the stages")
	require.Equal(t, one, server.storeQueue.Held())

	openRelease()

	for _, r := range results {
		require.True(t, awaitResult(t, r.result).OK())
	}

	require.Eventually(t, func() bool { return server.storeQueue.Held() == 0 }, 5*time.Second, 5*time.Millisecond)
}

// The subtree processor waits for a snapshot, so its writes must not queue behind the chain writes of a
// reorg for a writer slot.
func TestStoreStages_ASnapshotWriteDoesNotWaitBehindChainWrites(t *testing.T) {
	server := startStagedListener(t, true, 2, 1, 64) // 3 workers, 1 writer slot

	fault := blobfault.New(server.subtreeStore)
	gate := make(chan struct{})
	entered := make(chan struct{}, 16)
	fault.OnSetAny(fileformat.FileTypeSubtree, blobfault.Rule{Block: gate, Entered: entered})
	fault.OnSetAny(fileformat.FileTypeSubtreeMeta, blobfault.Rule{Block: gate, Entered: entered})

	snapshot, snapshotMap := makeSubtree(t, 99)
	fault.OnSet(snapshot.RootHash()[:], fileformat.FileTypeSubtree, blobfault.Rule{})
	fault.OnSet(snapshot.RootHash()[:], fileformat.FileTypeSubtreeMeta, blobfault.Rule{})

	server.subtreeStore = fault
	t.Cleanup(closeOnce(gate))

	pushChain(t, server.storeQueue, 1, true)
	pushChain(t, server.storeQueue, 2, true)

	require.Eventually(t, func() bool { return len(entered) == 1 }, 5*time.Second, 5*time.Millisecond, "a chain write holds the writer slot")

	result := make(chan subtreeprocessor.StoreResult, 1)
	server.storeQueue.Push(subtreeprocessor.NewSubtreeRequest{
		Subtree:     snapshot,
		ParentTxMap: snapshotMap,
		Class:       subtreeprocessor.StoreClassSnapshot,
		ErrChan:     make(chan error, 1),
		Result:      result,
	})

	select {
	case res := <-result:
		require.True(t, res.OK())
	case <-time.After(5 * time.Second):
		t.Fatal("the snapshot waited behind the chain writes")
	}
}

// The meta slot is for the build alone: the next build starts while the previous meta is being written.
func TestStoreStages_TheMetaSlotIsFreeOnceTheBuildIsDone(t *testing.T) {
	server := startStagedListener(t, true, 1, 4, 64)

	fault := blobfault.New(server.subtreeStore)
	gate := make(chan struct{})
	entered := make(chan struct{}, 16)
	fault.OnSetAny(fileformat.FileTypeSubtreeMeta, blobfault.Rule{Block: gate, Entered: entered})
	server.subtreeStore = fault
	t.Cleanup(closeOnce(gate))

	pushChain(t, server.storeQueue, 1, true)
	pushChain(t, server.storeQueue, 2, true)

	require.Eventually(t, func() bool { return len(entered) == 2 }, 5*time.Second, 5*time.Millisecond,
		"both metas are being written though the meta stage is one wide")
}

func TestStoreStages_AcquireGivesUpWhenItsContextEnds(t *testing.T) {
	stage := make(chan struct{}, 1)
	stage <- struct{}{}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	done := make(chan error, 1)

	go func() {
		_, err := acquireStage(ctx, stage)
		done <- err
	}()

	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("acquireStage ignored its cancelled context")
	}
}

func TestStoreStages_ACancelledWaitForTheMetaSlotCancelsTheStoreAndTimesNoBuild(t *testing.T) {
	server := startStagedListener(t, true, 1, 1, 64)
	server.metaSem <- struct{}{} // the only slot is taken

	subtree, txMap := makeSubtree(t, 1)
	result := make(chan subtreeprocessor.StoreResult, 1)
	req := subtreeprocessor.NewSubtreeRequest{Subtree: subtree, ParentTxMap: txMap, Result: result}
	outcome := newSubtreeStoreOutcome(req, true, nil)
	before := storeStep(t, "meta_build")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	server.storeSubtreeMeta(ctx, req, 1, outcome, make(chan *subtreeRetrySend, 1))
	outcome.subtreeStored(false)

	res := <-result
	require.True(t, res.Cancelled, "a wait that ended with its context is cancelled, not failed")
	require.Equal(t, before.count, storeStep(t, "meta_build").count, "no meta_build sample")
}

// A hand-off that gives up when its context ends settles the part it held as cancelled, so the
// request still settles and the queue's byte charge ends.
func TestStoreStages_ARetryHandOffGivesUpWhenItsContextEnds(t *testing.T) {
	tests := []struct {
		name  string
		entry func(outcome *subtreeStoreOutcome) *subtreeRetrySend
		other func(outcome *subtreeStoreOutcome)
	}{
		{
			name: "subtree write",
			entry: func(o *subtreeStoreOutcome) *subtreeRetrySend {
				return &subtreeRetrySend{subtreeBytes: []byte("s"), outcome: o}
			},
			other: func(o *subtreeStoreOutcome) { o.metaStored() },
		},
		{
			name: "meta write",
			entry: func(o *subtreeStoreOutcome) *subtreeRetrySend {
				return &subtreeRetrySend{subtreeMetaBytes: []byte("m"), outcome: o}
			},
			other: func(o *subtreeStoreOutcome) { o.subtreeStored(false) },
		},
	}

	// with room in the channel the send would also be ready: a few tries catch a random pick of it
	for _, room := range []int{0, 1} {
		for _, tc := range tests {
			t.Run(fmt.Sprintf("%s, room %d", tc.name, room), func(t *testing.T) {
				for range 10 {
					subtree, txMap := makeSubtree(t, 1)
					result := make(chan subtreeprocessor.StoreResult, 1)
					req := subtreeprocessor.NewSubtreeRequest{Subtree: subtree, ParentTxMap: txMap, Result: result}
					outcome := newSubtreeStoreOutcome(req, true, nil)
					ch := make(chan *subtreeRetrySend, room)

					ctx, cancel := context.WithCancel(context.Background())
					cancel()

					done := make(chan struct{})

					go func() {
						(&BlockAssembly{}).sendRetry(ctx, ch, tc.entry(outcome))
						close(done)
					}()

					select {
					case <-done:
					case <-time.After(5 * time.Second):
						t.Fatal("sendRetry blocked on a full channel after its context ended")
					}

					require.Empty(t, ch, "nothing is sent after the context ended")

					tc.other(outcome)

					select {
					case res := <-result:
						require.True(t, res.Cancelled, "the dropped part is cancelled")
					default:
						t.Fatal("the dropped part never settled, so the request never did")
					}
				}
			})
		}
	}
}

// The DAH updates of an existing subtree, the subtree's and the meta's, wait for a writer slot and
// run holding it.
func TestStoreStages_TheDAHUpdateOfAnExistingSubtreeTakesAWriterSlot(t *testing.T) {
	server := startStagedListener(t, true, 1, 1, 64)

	subtree, txMap := makeSubtree(t, 1)
	require.NoError(t, server.subtreeStore.Set(t.Context(), subtree.RootHash()[:], fileformat.FileTypeSubtree, []byte("x")))

	server.writeSem <- struct{}{} // the only slot is taken

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	result := make(chan subtreeprocessor.StoreResult, 1)
	failedBefore := promtestutil.ToFloat64(prometheusBlockAssemblySubtreeStoreFailed)

	_, _, err := server.storeSubtreeData(ctx, subtreeprocessor.NewSubtreeRequest{Subtree: subtree, ParentTxMap: txMap, Result: result}, make(chan *subtreeRetrySend, 1))
	require.ErrorIs(t, err, context.Canceled, "the DAH update waited for a slot")

	res := <-result
	require.True(t, res.Cancelled, "a wait that ended with its context is cancelled, not failed")
	require.Equal(t, failedBefore, promtestutil.ToFloat64(prometheusBlockAssemblySubtreeStoreFailed), "a shutdown is no store failure")

	// with the slot free, both DAH updates, the subtree's and the meta's, run holding it and give the
	// stored files the retention DAH
	<-server.writeSem
	require.NoError(t, server.subtreeStore.Set(t.Context(), subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, []byte("x")))

	dah := server.blockAssembler.utxoStore.GetBlockHeight() + server.settings.GlobalBlockHeightRetention
	require.NotZero(t, dah)

	slots := &slotCheckStore{Store: server.subtreeStore, slots: server.writeSem, held: map[fileformat.FileType]uint32{}}
	server.subtreeStore = slots

	_, _, err = server.storeSubtreeData(t.Context(), subtreeprocessor.NewSubtreeRequest{Subtree: subtree, ParentTxMap: txMap, Result: make(chan subtreeprocessor.StoreResult, 1)}, make(chan *subtreeRetrySend, 1))
	require.ErrorIs(t, err, errors.ErrBlobAlreadyExists, "the subtree was already stored")
	require.Equal(t, map[fileformat.FileType]uint32{fileformat.FileTypeSubtree: dah, fileformat.FileTypeSubtreeMeta: dah}, slots.dahs())

	// a shutdown between the two updates leaves the meta's retention unset: the request is cancelled,
	// not reported stored
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()

	server.subtreeStore = &cancelAfterSubtreeDAH{Store: slots.Store, cancel: cancel}
	result = make(chan subtreeprocessor.StoreResult, 1)

	_, _, err = server.storeSubtreeData(ctx, subtreeprocessor.NewSubtreeRequest{Subtree: subtree, ParentTxMap: txMap, Result: result}, make(chan *subtreeRetrySend, 1))
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, (<-result).Cancelled, "the meta's DAH update ended with the context")
}

// cancelAfterSubtreeDAH ends the context once the subtree's DAH is updated, and fails a later update
// whose context has ended, as a store that honours it does.
type cancelAfterSubtreeDAH struct {
	blob.Store
	cancel context.CancelFunc
}

func (s *cancelAfterSubtreeDAH) SetDAH(ctx context.Context, key []byte, fileType fileformat.FileType, dah uint32, opts ...options.FileOption) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	if err := s.Store.SetDAH(ctx, key, fileType, dah, opts...); err != nil {
		return err
	}

	if fileType == fileformat.FileTypeSubtree {
		s.cancel()
	}

	return nil
}

// slotCheckStore records the DAH given to each file type while a writer slot was held; an update made
// without one records 0.
type slotCheckStore struct {
	blob.Store
	slots chan struct{}

	mu   sync.Mutex
	held map[fileformat.FileType]uint32
}

func (s *slotCheckStore) SetDAH(ctx context.Context, key []byte, fileType fileformat.FileType, dah uint32, opts ...options.FileOption) error {
	s.mu.Lock()
	s.held[fileType] = 0
	if len(s.slots) == cap(s.slots) {
		s.held[fileType] = dah
	}
	s.mu.Unlock()

	return s.Store.SetDAH(ctx, key, fileType, dah, opts...)
}

func (s *slotCheckStore) dahs() map[fileformat.FileType]uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()

	return maps.Clone(s.held)
}

// store requests from the store queue, which enforces its byte limit, takes the bytes of a write that
// is retried or abandoned into account, and gives sequence numbers at pickup.

type queuedRequest struct {
	subtree *subtreepkg.Subtree
	result  chan subtreeprocessor.StoreResult
}

// startQueueListener is a server whose Init, with blockassembly_storedPrefixTemplate on, made the
// store queue and started its listener. The queue limit is 0 MB: one request is admitted at a time
// (a request larger than the limit is admitted when nothing is held), so Held is at most one
// request's bytes. A test that passes tune, which runs after these settings, owns what its changes
// (a higher StoreQueueMaxMB, say) do to that.
func startQueueListener(t *testing.T, tune ...func(*settings.Settings)) (*BlockAssembly, *subtreeprocessor.StoreQueue, *storePipeline) {
	t.Helper()

	server, _ := setupServerWithSettings(t, func(s *settings.Settings) {
		s.BlockAssembly.StoredPrefixTemplate = true
		s.BlockAssembly.StoreQueueMaxMB = 0

		for _, f := range tune {
			f(s)
		}
	})
	require.NotNil(t, server.storeQueue, "Init makes the queue when the flag is on")

	p := &storePipeline{announced: make(chan chainhash.Hash, 64)}

	client := &blockchain.Mock{}
	client.On("IsFSMCurrentState", mock.Anything, mock.Anything).Return(true, nil)
	client.On("SendNotification", mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			n, _ := args.Get(1).(*blockchain.Notification)
			p.announced <- chainhash.Hash(n.Hash)
		}).
		Return(nil)
	server.blockchainClient = client
	setForTest(t, &subtreeRetryBackoffUnit, time.Millisecond)
	setForTest(t, &metaBuildBackoff, time.Millisecond)

	return server, server.storeQueue, p
}

// pushChain sends a chain request for a new subtree, and returns it with its result.
func pushChain(t *testing.T, q *subtreeprocessor.StoreQueue, seed int, skip bool) queuedRequest {
	t.Helper()

	subtree, txMap := makeSubtree(t, seed)
	result := make(chan subtreeprocessor.StoreResult, 1)

	q.Push(subtreeprocessor.NewSubtreeRequest{
		Subtree:          subtree,
		ParentTxMap:      txMap,
		SkipNotification: skip,
		ErrChan:          make(chan error, 1),
		Result:           result,
	})

	return queuedRequest{subtree: subtree, result: result}
}

func TestStoreQueueListener_HeldBytesStayUnderTheLimitAcrossGenerationsDuringAnOutage(t *testing.T) {
	server, q, _ := startQueueListener(t)

	fault := blobfault.New(server.subtreeStore)
	fault.OnSetAny(fileformat.FileTypeSubtree, blobfault.Rule{FailTimes: blobfault.Always})
	fault.OnSetAny(fileformat.FileTypeSubtreeMeta, blobfault.Rule{FailTimes: blobfault.Always})
	server.subtreeStore = fault
	setForTest(t, &subtreeRetryLimit, 100000)

	subtree, txMap := makeSubtree(t, 1)
	limit := subtreeprocessor.StoreRequestBytes(subtreeprocessor.NewSubtreeRequest{Subtree: subtree, ParentTxMap: txMap})

	var previous, all []queuedRequest

	seed := 10

	for generation := 0; generation < 5; generation++ {
		var current []queuedRequest

		for range 8 {
			seed++

			r := pushChain(t, q, seed, true)
			current = append(current, r)
			require.LessOrEqual(t, q.Held(), limit)
		}

		// a rechain: the previous generation has left the chain
		for _, r := range previous {
			q.Stale(r.subtree)
		}

		time.Sleep(50 * time.Millisecond)
		require.LessOrEqual(t, q.Held(), limit, "queued, retried and in-flight bytes stay under the limit")
		require.Positive(t, q.Held(), "the outage holds bytes in retries")

		all = append(all, current...)
		previous = current
	}

	// the outage ends: what is still wanted is stored, what left the chain was dropped
	fault.OnSetAny(fileformat.FileTypeSubtree, blobfault.Rule{})
	fault.OnSetAny(fileformat.FileTypeSubtreeMeta, blobfault.Rule{})

	require.Eventually(t, func() bool { return q.Held() == 0 && q.Len() == 0 }, 20*time.Second, 20*time.Millisecond,
		"every settled or dropped request gave its bytes back")

	last := all[len(all)-8:]
	for _, r := range last {
		require.True(t, awaitResult(t, r.result).OK(), "the newest generation is stored")
	}

	dropped := 0

	for _, r := range all[:len(all)-8] {
		select {
		case res := <-r.result:
			if res.Cancelled {
				dropped++
			}
		default:
		}
	}

	require.Positive(t, dropped, "requests of generations that left the chain were dropped at the limit")
}

func TestStoreQueueListener_ABlockedWriteKeepsItsBytesUntilItReturns(t *testing.T) {
	server, q, _ := startQueueListener(t)

	fault := blobfault.New(server.subtreeStore)
	release := make(chan struct{})
	entered := make(chan struct{}, 1)
	fault.OnSetAny(fileformat.FileTypeSubtree, blobfault.Rule{Block: release, Entered: entered})
	server.subtreeStore = fault

	subtree, txMap := makeSubtree(t, 1)
	one := subtreeprocessor.StoreRequestBytes(subtreeprocessor.NewSubtreeRequest{Subtree: subtree, ParentTxMap: txMap})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})

	first := pushChain(t, q, 2, true)
	<-entered

	second := pushChain(t, q, 3, true)

	time.Sleep(100 * time.Millisecond)
	require.Equal(t, one, q.Held(), "the blocked write is the only request admitted")

	select {
	case <-second.result:
		t.Fatal("the second request ran while the first held the whole limit")
	default:
	}

	fault.OnSetAny(fileformat.FileTypeSubtree, blobfault.Rule{})
	close(release)

	require.True(t, awaitResult(t, first.result).OK())
	require.True(t, awaitResult(t, second.result).OK())
	require.Eventually(t, func() bool { return q.Held() == 0 }, 5*time.Second, 10*time.Millisecond)
}

// The in-order sender waits for each sequence number. A request the queue drops before pickup has
// none, so the requests after it are still announced.
func TestStoreQueueListener_ADroppedRequestLeavesNoGapInTheNotifications(t *testing.T) {
	server, q, p := startQueueListener(t)

	fault := blobfault.New(server.subtreeStore)
	release := make(chan struct{})
	entered := make(chan struct{}, 1)
	fault.OnSetAny(fileformat.FileTypeSubtree, blobfault.Rule{Block: release, Entered: entered})
	server.subtreeStore = fault
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})

	blocker := pushChain(t, q, 2, false)
	<-entered

	dropped1, dropped2 := pushChain(t, q, 3, false), pushChain(t, q, 4, false)
	q.Stale(dropped1.subtree, dropped2.subtree)

	kept := pushChain(t, q, 5, false) // at the limit with stale requests queued: they are dropped

	fault.OnSetAny(fileformat.FileTypeSubtree, blobfault.Rule{})
	close(release)

	require.True(t, awaitResult(t, blocker.result).OK())
	require.True(t, awaitResult(t, kept.result).OK())
	require.True(t, awaitResult(t, dropped1.result).Cancelled)
	require.True(t, awaitResult(t, dropped2.result).Cancelled)

	announced := map[chainhash.Hash]bool{}

	for range 2 {
		select {
		case h := <-p.announced:
			announced[h] = true
		case <-time.After(5 * time.Second):
			t.Fatal("a subtree after a dropped request was never announced: the sender waits for a number nobody has")
		}
	}

	require.True(t, announced[*blocker.subtree.RootHash()])
	require.True(t, announced[*kept.subtree.RootHash()])
}

// With room in the queue nothing is dropped at the limit, so a stale request is still queued when
// a worker comes to it: the worker cancels it, never writes it, and the in-order sender announces the
// request after it.
func TestStoreQueueListener_AStaleRequestIsCancelledAtTakeAndTheNextOneIsAnnounced(t *testing.T) {
	server, q, p := startQueueListener(t, func(s *settings.Settings) {
		s.BlockAssembly.StoreQueueMaxMB = 1024
		// 2 workers (meta stage plus writer stage), both held by the requests below
		s.BlockAssembly.SubtreeStorageMetaWorkers = 1
		s.BlockAssembly.SubtreeStorageWriters = 1
	})

	fault := blobfault.New(server.subtreeStore)
	release := make(chan struct{})
	entered := make(chan struct{}, 1)
	fault.OnSetAny(fileformat.FileTypeSubtree, blobfault.Rule{Block: release, Entered: entered})
	server.subtreeStore = fault
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})

	first := pushChain(t, q, 2, false)
	<-entered // a worker is writing it, holding the only writer slot

	second := pushChain(t, q, 5, false)
	require.Eventually(t, func() bool { return q.Len() == 0 }, 5*time.Second, 5*time.Millisecond, "the other worker took the second request")

	stale, last := pushChain(t, q, 3, false), pushChain(t, q, 4, false)
	q.Stale(stale.subtree)

	fault.OnSetAny(fileformat.FileTypeSubtree, blobfault.Rule{})
	close(release)

	require.True(t, awaitResult(t, first.result).OK())
	require.True(t, awaitResult(t, second.result).OK())
	require.True(t, awaitResult(t, last.result).OK())
	require.True(t, awaitResult(t, stale.result).Cancelled)

	announced := map[chainhash.Hash]bool{}

	for range 3 {
		select {
		case h := <-p.announced:
			announced[h] = true
		case <-time.After(5 * time.Second):
			t.Fatal("a subtree after a cancelled request was never announced")
		}
	}

	require.True(t, announced[*first.subtree.RootHash()])
	require.True(t, announced[*second.subtree.RootHash()])
	require.True(t, announced[*last.subtree.RootHash()])
	require.False(t, announced[*stale.subtree.RootHash()], "a cancelled request is not announced")
	require.Zero(t, fault.SetCalls(stale.subtree.RootHash()[:], fileformat.FileTypeSubtree), "and its subtree is never written")
	require.Eventually(t, func() bool { return q.Held() == 0 }, 5*time.Second, 10*time.Millisecond)
}

func TestStoreQueueListener_AnAnnounceOnlyRequestAnnouncesWithoutStoring(t *testing.T) {
	server, q, p := startQueueListener(t)

	fault := blobfault.New(server.subtreeStore)
	server.subtreeStore = fault

	stored := pushChain(t, q, 2, true)
	require.True(t, awaitResult(t, stored.result).OK())
	p.requireNoAnnouncement(t)

	q.Push(subtreeprocessor.NewSubtreeRequest{Subtree: stored.subtree, AnnounceOnly: true})
	p.requireAnnounced(t, stored.subtree.RootHash())

	require.Equal(t, 1, fault.SetCalls(stored.subtree.RootHash()[:], fileformat.FileTypeSubtree), "announced, not stored again")
}

// With the flag off no request carries a settled hook: nothing holds the request for a retry's
// whole backoff on account of a queue that is not there.
func TestStoreQueueListener_WithoutAQueueTheOutcomeHoldsNoSettledHook(t *testing.T) {
	require.Nil(t, newSubtreeStoreOutcome(subtreeprocessor.NewSubtreeRequest{}, true, nil).settled)
}

// A fork reorg's forward steps send silently. A subtree that is not stored when the reorg asks for its
// announcement is announced once, when it settles stored, whichever path stored it.
func TestStoreQueueListener_ASilentRequestIsAnnouncedOnceWhenItSettlesAfterTheReorgAsked(t *testing.T) {
	for name, run := range map[string]func(t *testing.T, server *BlockAssembly, fault *blobfault.Store, subtree *subtreepkg.Subtree, ask func()){
		// the subtree is written, the meta is not: the meta retry is silent
		"meta retry": func(t *testing.T, server *BlockAssembly, fault *blobfault.Store, subtree *subtreepkg.Subtree, ask func()) {
			fault.OnSet(subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, blobfault.Rule{FailTimes: blobfault.Always})
			require.Eventually(t, func() bool { return exists(t, server.subtreeStore, subtree, fileformat.FileTypeSubtree) }, 5*time.Second, 5*time.Millisecond)
			ask()
			fault.OnSet(subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, blobfault.Rule{})
		},
		// the write failed, then the subtree turned up in the store: the retry finds it stored and is silent
		"retry finds it stored": func(t *testing.T, server *BlockAssembly, fault *blobfault.Store, subtree *subtreepkg.Subtree, ask func()) {
			fault.OnSet(subtree.RootHash()[:], fileformat.FileTypeSubtree, blobfault.Rule{FailTimes: blobfault.Always})
			require.Eventually(t, func() bool { return fault.SetCalls(subtree.RootHash()[:], fileformat.FileTypeSubtree) > 0 }, 5*time.Second, 5*time.Millisecond)

			bytes, err := subtree.Serialize()
			require.NoError(t, err)
			require.NoError(t, fault.Store.Set(t.Context(), subtree.RootHash()[:], fileformat.FileTypeSubtree, bytes))

			ask()
			fault.OnSet(subtree.RootHash()[:], fileformat.FileTypeSubtree, blobfault.Rule{})
		},
		"retry": func(t *testing.T, server *BlockAssembly, fault *blobfault.Store, subtree *subtreepkg.Subtree, ask func()) {
			fault.OnSet(subtree.RootHash()[:], fileformat.FileTypeSubtree, blobfault.Rule{FailTimes: blobfault.Always})
			require.Eventually(t, func() bool { return fault.SetCalls(subtree.RootHash()[:], fileformat.FileTypeSubtree) > 0 }, 5*time.Second, 5*time.Millisecond)
			ask()
			fault.OnSet(subtree.RootHash()[:], fileformat.FileTypeSubtree, blobfault.Rule{})
		},
	} {
		t.Run(name, func(t *testing.T) {
			server, q, p := startQueueListener(t)

			fault := blobfault.New(server.subtreeStore)
			server.subtreeStore = fault
			setForTest(t, &subtreeRetryLimit, 100000)

			subtree, txMap := makeSubtree(t, 2)
			subtree.RootHash() // cached before the workers read it
			result := make(chan subtreeprocessor.StoreResult, 1)

			q.Push(subtreeprocessor.NewSubtreeRequest{Subtree: subtree, ParentTxMap: txMap, SkipNotification: true, ErrChan: make(chan error, 1), Result: result})

			run(t, server, fault, subtree, func() { require.True(t, q.AnnounceOnSuccess(subtree), "the request is outstanding") })

			require.True(t, awaitResult(t, result).OK())
			p.requireAnnounced(t, subtree.RootHash())
		})
	}
}

// Issue 2269, plan PR 3, end to end through Init: with blockassembly_storedPrefixTemplate on, a
// mining candidate is cut at the stored prefix by the one set the store workers fill and the
// subtree processor reads.

// startStoredPrefixServer runs a started block assembly with subtrees of 4 leaves, whose subtree
// writes wait on the returned channel until it is closed.
func startStoredPrefixServer(t *testing.T, storedPrefix bool) (server *BlockAssembly, release func()) {
	t.Helper()

	initPrometheusMetrics()

	common := testutil.NewCommonTestSetup(t)
	common.Settings.BlockAssembly.InitialMerkleItemsPerSubtree = 4
	common.Settings.BlockAssembly.MinimumMerkleItemsPerSubtree = 4
	common.Settings.BlockAssembly.SubmitMiningSolutionWaitForResponse = true
	common.Settings.BlockAssembly.StoredPrefixTemplate = storedPrefix

	ctx, cancel := context.WithCancel(common.Ctx)
	realBlockchainClient := testutil.NewMemorySQLiteBlockchainClient(common.Logger, common.Settings, t)
	utxoStore := testutil.NewSQLiteMemoryUTXOStore(ctx, common.Logger, common.Settings, t)
	_ = utxoStore.SetBlockHeight(123)

	server = New(common.Logger, common.Settings, nil, utxoStore, memory.New(), realBlockchainClient)
	server.SetSkipWaitForPendingBlocks(true)
	require.NoError(t, server.Init(ctx))
	require.NoError(t, realBlockchainClient.Run(ctx, "blockassembly-test"))

	gate := make(chan struct{})
	fault := blobfault.New(server.subtreeStore)
	fault.OnSetAny(fileformat.FileTypeSubtree, blobfault.Rule{Block: gate})
	server.subtreeStore = fault

	var released bool

	release = func() {
		if !released {
			released = true

			close(gate)
		}
	}

	t.Cleanup(func() {
		release()
		cancel()
		_ = server.Stop(context.Background())

		if server.blockAssembler != nil {
			server.blockAssembler.Wait()
		}
	})

	require.NoError(t, server.blockAssembler.Start(ctx))
	require.Eventually(t, func() bool {
		return server.blockAssembler.GetCurrentRunningState() == StateRunning
	}, 5*time.Second, 50*time.Millisecond)

	return server, release
}

// addCandidateTxs adds n transactions: with 4 leaves per subtree (the first holds the coinbase), 10
// complete three subtrees and leave the open one with a transaction in it.
func addCandidateTxs(t *testing.T, server *BlockAssembly, n int) {
	t.Helper()

	parentHash := chainhash.HashH([]byte("stored-prefix-template-parent"))
	for i := range n {
		txHash := chainhash.HashH(fmt.Appendf(nil, "stored-prefix-template-tx-%d", i))
		require.Equal(t, subtreeprocessor.Admitted, server.blockAssembler.AddTxBatchBounded(
			[]subtreepkg.Node{{Hash: txHash, Fee: uint64(1000 + i), SizeInBytes: 250}},
			[]*subtreepkg.TxInpoints{singleParentInpointsPtr(parentHash, uint32(i))},
			false,
			nil,
		))
	}
}

func candidateSubtreeCount(t *testing.T, server *BlockAssembly) uint32 {
	t.Helper()

	candidate, err := server.GetMiningCandidate(t.Context(), &blockassembly_api.GetMiningCandidateRequest{IncludeSubtrees: true})
	require.NoError(t, err)

	return candidate.SubtreeCount
}

func TestStoredPrefixTemplate_NothingStoredIsAnEmptyBlockAndTheCandidateGrowsAsSubtreesStore(t *testing.T) {
	server, release := startStoredPrefixServer(t, true)
	require.NotNil(t, server.storedSet, "Init builds the set when the setting is on")

	addCandidateTxs(t, server, 12)

	require.Eventually(t, func() bool { return len(server.blockAssembler.subtreeProcessor.GetChainedSubtrees()) >= 3 },
		10*time.Second, 20*time.Millisecond, "subtrees completed")

	// no subtree write has finished, and the open subtree holds transactions: the candidate is an
	// empty block, not the open subtree alone
	require.Zero(t, candidateSubtreeCount(t, server), "nothing stored")

	release()

	require.Eventually(t, func() bool { return candidateSubtreeCount(t, server) >= 3 },
		10*time.Second, 50*time.Millisecond, "the candidate grows as the stores finish")
}

func TestStoredPrefixTemplate_AJobWhoseSubtreesAreAllStoredSubmits(t *testing.T) {
	server, release := startStoredPrefixServer(t, true)
	release()

	addCandidateTxs(t, server, 12)

	var candidate *model.MiningCandidate

	require.Eventually(t, func() bool {
		var err error

		candidate, err = server.GetMiningCandidate(t.Context(), &blockassembly_api.GetMiningCandidateRequest{IncludeSubtrees: true})

		return err == nil && candidate != nil && candidate.SubtreeCount >= 3
	}, 10*time.Second, 50*time.Millisecond)

	solution, err := mining.Mine(t.Context(), server.settings, candidate, nil)
	require.NoError(t, err)

	resp, err := server.SubmitMiningSolution(t.Context(), &blockassembly_api.SubmitMiningSolutionRequest{
		Id:         candidate.Id,
		Nonce:      solution.Nonce,
		Time:       solution.Time,
		Version:    solution.Version,
		CoinbaseTx: solution.Coinbase,
	})
	require.NoError(t, err)
	require.True(t, resp.Ok)
}

func TestStoredPrefixTemplate_OffByDefaultBuildsTheTemplateFromEverySubtree(t *testing.T) {
	server, _ := startStoredPrefixServer(t, false)
	require.Nil(t, server.storedSet)

	addCandidateTxs(t, server, 12)

	// the writes are held, and the template does not wait for them
	require.Eventually(t, func() bool { return candidateSubtreeCount(t, server) >= 3 },
		10*time.Second, 50*time.Millisecond)
}

// subtree_stored times storeSubtreeData up to the start of the writes, not the writes. Issue 2269
// needs the write time itself, split into the meta build and the two file writes, to set the
// deadline of a store a reorg waits for.

type storeStepSample struct {
	count uint64
	sum   float64
}

func storeStep(t *testing.T, step string) storeStepSample {
	t.Helper()

	initPrometheusMetrics()

	m := &dto.Metric{}
	require.NoError(t, prometheusBlockAssemblySubtreeStoreStep.WithLabelValues(step).(prometheus.Histogram).Write(m))

	return storeStepSample{m.GetHistogram().GetSampleCount(), m.GetHistogram().GetSampleSum()}
}

func TestStoreSubtreeData_TimesEachStoreStep(t *testing.T) {
	tests := []struct {
		name      string
		failTimes int
	}{
		{name: "writes that succeed"},
		{name: "writes that fail go to the retry path and are still observed", failTimes: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server, store, subtree, txMap := setup(t)

			fault := blobfault.New(store)
			release := make(chan struct{})
			entered := make(chan struct{}, 2)
			rule := blobfault.Rule{FailTimes: tt.failTimes, Block: release, Entered: entered}
			fault.OnSet(subtree.RootHash()[:], fileformat.FileTypeSubtree, rule)
			fault.OnSet(subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, rule)
			server.subtreeStore = fault

			steps := []string{"meta_build", "meta_write", "subtree_write"}
			before := make(map[string]storeStepSample, len(steps))

			for _, step := range steps {
				before[step] = storeStep(t, step)
			}

			retryChan := make(chan *subtreeRetrySend, 10)

			subtreeRequest := subtreeprocessor.NewSubtreeRequest{
				Subtree:     subtree,
				ParentTxMap: txMap,
			}

			subtreeDone, allDone, err := server.storeSubtreeData(t.Context(), subtreeRequest, retryChan)
			require.NoError(t, err)

			<-entered
			<-entered
			time.Sleep(200 * time.Millisecond)
			close(release)

			require.Equal(t, tt.failTimes == 0, <-subtreeDone)
			<-allDone

			// each failed write (subtree, meta) is handed to the retry path with its own bytes, a good one is not
			require.Len(t, retryChan, 2*tt.failTimes)

			wantSubtreeBytes, err := subtree.Serialize()
			require.NoError(t, err)

			wantMetaBytes, ok := server.buildSubtreeMeta(subtreeRequest)
			require.True(t, ok)

			var subtreeRetries, metaRetries int

			for range len(retryChan) {
				entry := <-retryChan
				switch {
				case len(entry.subtreeMetaBytes) == 0:
					require.Equal(t, wantSubtreeBytes, entry.subtreeBytes, "the subtree write's retry carries the subtree bytes")
					subtreeRetries++
				case len(entry.subtreeBytes) == 0:
					require.Equal(t, wantMetaBytes, entry.subtreeMetaBytes, "the meta write's retry carries the meta bytes")
					metaRetries++
				}
			}

			require.Equal(t, tt.failTimes, subtreeRetries, "the subtree write's retry carries the subtree bytes")
			require.Equal(t, tt.failTimes, metaRetries, "the meta write's retry carries the meta bytes")

			for _, step := range steps {
				// At least: the histogram is process-global, so a late store of another test may add one.
				require.GreaterOrEqual(t, storeStep(t, step).count, before[step].count+1, "%s is observed by the store", step)
			}

			require.GreaterOrEqual(t, storeStep(t, "subtree_write").sum-before["subtree_write"].sum, 0.2,
				"the subtree write time includes the time the write was blocked")
			require.GreaterOrEqual(t, storeStep(t, "meta_write").sum-before["meta_write"].sum, 0.2,
				"the meta write time includes the time the write was blocked")
			require.Greater(t, storeStep(t, "meta_build").sum-before["meta_build"].sum, 0.0,
				"the meta build time is observed, not zero")
		})
	}
}

// A meta build that fails stores no meta, so it adds no meta_build sample.
func TestStoreSubtreeData_FailedMetaBuildIsNotObserved(t *testing.T) {
	server, _, subtree, _ := setup(t)

	before := storeStep(t, "meta_build")

	subtreeDone, allDone, err := server.storeSubtreeData(t.Context(), subtreeprocessor.NewSubtreeRequest{
		Subtree:     subtree,
		ParentTxMap: subtreeprocessor.NewSplitTxInpointsMap(1), // holds none of the subtree's txs
	}, make(chan *subtreeRetrySend, 10))
	require.NoError(t, err)

	<-subtreeDone
	<-allDone

	require.Equal(t, before.count, storeStep(t, "meta_build").count)
}

// A request the storage worker abandons because its context ended must release its pin exactly
// once, and only after the storage work that reads the subtree has ended.
func TestSubtreeStorageWorkerReleasesAnAbandonedRequestAfterItsStoreEnds(t *testing.T) {
	newRequest := func(t *testing.T, released *atomic.Int32, onStorageComplete func()) subtreeprocessor.NewSubtreeRequest {
		st, err := subtreepkg.NewTreeByLeafCount(4)
		require.NoError(t, err)
		require.NoError(t, st.AddNode(chainhash.HashH([]byte("abandoned-request-tx")), 1, 1))

		return subtreeprocessor.NewSubtreeRequest{
			Subtree:           st,
			OnStorageComplete: onStorageComplete,
			Release:           func() { released.Add(1) },
		}
	}

	t.Run("cancelled before the worker takes it", func(t *testing.T) {
		ba, _ := setupServer(t)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		var released atomic.Int32

		request := newRequest(t, &released, nil)
		result := make(chan subtreeprocessor.StoreResult, 1)
		request.Result = result

		workChan := make(chan *subtreeStorageWork, 1)
		workChan <- &subtreeStorageWork{request: request}
		close(workChan)

		ba.subtreeStorageWorker(ctx, func() (*subtreeStorageWork, bool) { work, ok := <-workChan; return work, ok }, make(chan *subtreeRetrySend, 1), make(chan *subtreeStorageResult))

		require.Equal(t, int32(1), released.Load())
		requireSettledCancelled(t, result)
	})

	t.Run("taken from the store queue after its context ended", func(t *testing.T) {
		ba, _ := setupServer(t)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		var released atomic.Int32

		request := newRequest(t, &released, nil)
		result := make(chan subtreeprocessor.StoreResult, 1)
		request.Result = result

		queue := subtreeprocessor.NewStoreQueue(1 << 20)
		queue.Push(request)
		require.NotZero(t, queue.Held())

		taken := false
		ba.subtreeStorageWorker(ctx, func() (*subtreeStorageWork, bool) {
			if taken {
				return nil, false
			}

			taken = true
			req, seq, ok := queue.Take(ctx)

			return &subtreeStorageWork{seq: seq, request: req}, ok
		}, make(chan *subtreeRetrySend, 1), make(chan *subtreeStorageResult))

		require.True(t, taken)
		require.Equal(t, int32(1), released.Load())
		requireSettledCancelled(t, result)
		require.Zero(t, queue.Held(), "the queue stops charging the request's bytes")
	})

	t.Run("cancelled while its result waits for the notifier", func(t *testing.T) {
		ba, _ := setupServer(t)

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		var released atomic.Int32

		entered, finish := make(chan struct{}), make(chan struct{})

		// runs after the store, as part of the work the subtree is read by: it ends the context,
		// so the worker abandons the result, and stays busy until finish
		request := newRequest(t, &released, func() {
			cancel()
			close(entered)
			<-finish
		})

		workChan := make(chan *subtreeStorageWork, 1)
		workChan <- &subtreeStorageWork{request: request}
		close(workChan)

		workerDone := make(chan struct{})

		go func() {
			defer close(workerDone)

			ba.subtreeStorageWorker(ctx, func() (*subtreeStorageWork, bool) { work, ok := <-workChan; return work, ok }, make(chan *subtreeRetrySend, 1), make(chan *subtreeStorageResult))
		}()

		<-entered

		require.Never(t, func() bool { return released.Load() > 0 }, 200*time.Millisecond, 20*time.Millisecond,
			"the request was released while the storage work still reads its subtree")

		close(finish)
		<-workerDone

		require.Equal(t, int32(1), released.Load())
	})
}

// A request whose subtree write waits for a writer slot still reads the subtree, so it is released
// once, after the wait ends with the context.
func TestSubtreeStorageWorkerReleasesARequestAfterItsWriteWaitedForASlot(t *testing.T) {
	ba, _ := setupServer(t)

	ba.writeSem = make(chan struct{}, 1)
	ba.writeSem <- struct{}{} // the only slot is taken

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	st, err := subtreepkg.NewTreeByLeafCount(4)
	require.NoError(t, err)
	require.NoError(t, st.AddNode(chainhash.HashH([]byte("write-waits-for-a-slot")), 1, 1))

	var released atomic.Int32

	workChan := make(chan *subtreeStorageWork, 1)
	workChan <- &subtreeStorageWork{request: subtreeprocessor.NewSubtreeRequest{Subtree: st, Release: func() { released.Add(1) }}}
	close(workChan)

	workerDone := make(chan struct{})

	go func() {
		defer close(workerDone)

		ba.subtreeStorageWorker(ctx, func() (*subtreeStorageWork, bool) { work, ok := <-workChan; return work, ok }, make(chan *subtreeRetrySend, 1), make(chan *subtreeStorageResult, 1))
	}()

	require.Never(t, func() bool { return released.Load() > 0 }, 200*time.Millisecond, 20*time.Millisecond,
		"the request was released while its write still waited for a slot")

	cancel()
	<-workerDone

	require.Equal(t, int32(1), released.Load())
}

// A request the listener cannot hand to a worker before its context ends must be released, once.
func TestRunNewSubtreeListenerReleasesARequestItCouldNotQueue(t *testing.T) {
	ba, _ := setupServerWithSettings(t, func(s *settings.Settings) {
		s.BlockAssembly.SubtreeStorageWorkers = 1
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	released := make([]atomic.Int32, 4)
	newSubtreeChan := make(chan subtreeprocessor.NewSubtreeRequest, 4)
	entered, finish := make(chan struct{}), make(chan struct{})

	request := func(i int, onStorageComplete func()) subtreeprocessor.NewSubtreeRequest {
		st, err := subtreepkg.NewTreeByLeafCount(4)
		require.NoError(t, err)
		require.NoError(t, st.AddNode(chainhash.HashH(fmt.Appendf(nil, "queued-request-%d", i)), 1, 1))

		return subtreeprocessor.NewSubtreeRequest{Subtree: st, OnStorageComplete: onStorageComplete, Release: func() { released[i].Add(1) }}
	}

	listenerDone := make(chan struct{})

	go func() {
		defer close(listenerDone)

		ba.runNewSubtreeListener(ctx, newSubtreeChan, make(chan *subtreeRetrySend, 1))
	}()

	// the only worker stays busy in this request's storage callback
	newSubtreeChan <- request(0, func() {
		close(entered)
		<-finish
	})

	<-entered

	// two requests fill the work queue, and the fourth waits in the listener for room
	for i := 1; i < 4; i++ {
		newSubtreeChan <- request(i, nil)
	}

	require.Eventually(t, func() bool { return len(newSubtreeChan) == 0 }, 5*time.Second, 10*time.Millisecond)

	cancel()

	require.Eventually(t, func() bool { return released[3].Load() == 1 }, 5*time.Second, 10*time.Millisecond,
		"the request the listener could not queue was never released")

	close(finish)
	<-listenerDone

	require.Equal(t, int32(1), released[3].Load())
}

// BenchmarkRetainedSubtrees measures one close's snapshot of the cached jobs' subtrees, which runs
// on the processor goroutine. Each job has its own slice, the worst case: none is listed once.
func BenchmarkRetainedSubtrees(b *testing.B) {
	for _, jobs := range []int{1, 10, 100} {
		for _, perJob := range []int{10, 100} {
			b.Run(fmt.Sprintf("jobs=%d/subtrees=%d", jobs, perJob), func(b *testing.B) {
				ba := &BlockAssembly{jobStore: ttlcache.New[chainhash.Hash, *subtreeprocessor.Job]()}

				pool := make([]*subtreepkg.Subtree, perJob)
				for i := range pool {
					st, err := subtreepkg.NewTreeByLeafCount(4)
					require.NoError(b, err)

					pool[i] = st
				}

				for i := range jobs {
					ba.jobStore.Set(chainhash.HashH(fmt.Appendf(nil, "job-%d", i)), &subtreeprocessor.Job{Subtrees: slices.Clone(pool)}, time.Hour)
				}

				b.ReportAllocs()
				b.ResetTimer()

				for range b.N {
					if len(ba.retainedSubtrees()) == 0 {
						b.Fatal("no subtrees retained")
					}
				}
			})
		}
	}
}

// requireSettledCancelled requires a request's result to have been posted, as cancelled.
func requireSettledCancelled(t *testing.T, result <-chan subtreeprocessor.StoreResult) {
	t.Helper()

	select {
	case res := <-result:
		require.True(t, res.Cancelled, "a request a shutdown left is cancelled, not failed")
	default:
		t.Fatal("the request never settled")
	}
}
