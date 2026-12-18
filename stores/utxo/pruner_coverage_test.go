package utxo

import (
	"context"
	"fmt"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// Simple tests focused on achieving code coverage

func TestPreserveParentsOfOldUnminedTransactions_Coverage(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.UnminedTxRetention = 5

	t.Run("early return when block height too low", func(t *testing.T) {
		mockStore := new(MockUtxostore)
		count, err := PreserveParentsOfOldUnminedTransactions(ctx, mockStore, 3, "<test-hash>", tSettings, logger)
		assert.NoError(t, err)
		assert.Equal(t, 0, count)
		// Should not call any store methods
		mockStore.AssertNotCalled(t, "GetPrunableUnminedTxIterator")
	})

	t.Run("handles iterator error", func(t *testing.T) {
		mockStore := new(MockUtxostore)
		// cutoff = blockHeight(10) - retention(5) = 5
		mockStore.On("GetPrunableUnminedTxIterator", uint32(5)).
			Return((*MockUnminedTxIterator)(nil), errors.NewStorageError("iterator failed"))

		count, err := PreserveParentsOfOldUnminedTransactions(ctx, mockStore, 10, "<test-hash>", tSettings, logger)
		assert.Error(t, err)
		assert.Equal(t, 0, count)
		assert.Contains(t, err.Error(), "failed to get unmined tx iterator")
		mockStore.AssertExpectations(t)
	})

	t.Run("preserves parents successfully", func(t *testing.T) {
		mockStore := new(MockUtxostore)
		hash1 := chainhash.HashH([]byte("test1"))
		// Use a transaction with inputs to trigger PreserveTransactions
		tx, _ := bt.NewTxFromString("010000000000000000ef0152a9231baa4e4b05dc30c8fbb7787bab5f460d4d33b039c39dd8cc006f3363e4020000006b483045022100ce3605307dd1633d3c14de4a0cf0df1439f392994e561b648897c4e540baa9ad02207af74878a7575a95c9599e9cdc7e6d73308608ee59abcd90af3ea1a5c0cca41541210275f8390df62d1e951920b623b8ef9c2a67c4d2574d408e422fb334dd1f3ee5b6ffffffff706b9600000000001976a914a32f7eaae3afd5f73a2d6009b93f91aa11d16eef88ac05404b4c00000000001976a914aabb8c2f08567e2d29e3a64f1f833eee85aaf74d88ac80841e00000000001976a914a4aff400bef2fa074169453e703c611c6b9df51588ac204e0000000000001976a9144669d92d46393c38594b2f07587f01b3e5289f6088ac204e0000000000001976a914a461497034343a91683e86b568c8945fb73aca0288ac99fe2a00000000001976a914de7850e419719258077abd37d4fcccdb0a659b9388ac00000000")

		// Create TxInpoints from the transaction
		txInpoints, _ := subtree.NewTxInpointsFromTx(tx)

		// Create mock iterator
		mockIter := new(MockUnminedTxIterator)
		mockIter.On("Next", mock.Anything).Return([]*UnminedTransaction{
			{
				Node:         &subtree.Node{Hash: hash1},
				TxInpoints:   &txInpoints,
				UnminedSince: 4, // Old enough (cutoff is 5)
			},
		}, nil).Once()
		mockIter.On("Next", mock.Anything).Return(([]*UnminedTransaction)(nil), nil).Once() // End iteration
		mockIter.On("Close").Return(nil)

		// cutoff = blockHeight(10) - retention(5) = 5
		mockStore.On("GetPrunableUnminedTxIterator", uint32(5)).Return(mockIter, nil)
		mockStore.On("PreserveTransactions", mock.Anything, mock.Anything, mock.Anything).
			Return(nil)

		count, err := PreserveParentsOfOldUnminedTransactions(ctx, mockStore, 10, "<test-hash>", tSettings, logger)

		assert.NoError(t, err)
		assert.Equal(t, 1, count)
		mockStore.AssertExpectations(t)
		mockIter.AssertExpectations(t)
	})

	// The parents go to the store in calls of at most pruner_utxoChunkSize, each parent exactly once,
	// so no store is handed every parent of every old unmined transaction in one call.
	t.Run("hands parents to the store in bounded chunks", func(t *testing.T) {
		parent := func(i int) chainhash.Hash { return chainhash.HashH([]byte{byte(i)}) }
		unmined := func(parents ...int) *UnminedTransaction {
			hashes := make([]chainhash.Hash, 0, len(parents))
			for _, p := range parents {
				hashes = append(hashes, parent(p))
			}

			return &UnminedTransaction{
				Node:         &subtree.Node{Hash: chainhash.HashH(append([]byte("child"), byte(parents[0])))},
				TxInpoints:   &subtree.TxInpoints{ParentTxHashes: hashes},
				UnminedSince: 4,
			}
		}

		cases := []struct {
			name       string
			chunkSize  int // 0 means 2
			failCall   int // 1-based PreserveTransactions call that fails; 0 for none
			cancelCall int // 1-based PreserveTransactions call after which the context is cancelled; 0 for none
			wantSizes  []int
			wantErr    bool
		}{
			{name: "every chunk succeeds", wantSizes: []int{2, 2, 1}},
			{name: "parents that fill the last chunk send no empty call", chunkSize: 5, wantSizes: []int{5}},
			{name: "a failed chunk stops the rest", failCall: 2, wantSizes: []int{2, 2}, wantErr: true},
			{name: "a failed last partial chunk is returned", failCall: 3, wantSizes: []int{2, 2, 1}, wantErr: true},
			{name: "a cancelled context stops the rest", cancelCall: 1, wantSizes: []int{2}, wantErr: true},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				chunkSettings := test.CreateBaseTestSettings(t)
				chunkSettings.UtxoStore.UnminedTxRetention = 5
				chunkSettings.Pruner.UTXOChunkSize = 2
				if tc.chunkSize > 0 {
					chunkSettings.Pruner.UTXOChunkSize = tc.chunkSize
				}

				mockIter := new(MockUnminedTxIterator)
				// five unique parents, parent 2 shared by two children
				mockIter.On("Next", mock.Anything).Return([]*UnminedTransaction{unmined(1, 2), unmined(2, 3, 4)}, nil).Once()
				mockIter.On("Next", mock.Anything).Return([]*UnminedTransaction{unmined(5)}, nil).Once()
				mockIter.On("Next", mock.Anything).Return(([]*UnminedTransaction)(nil), nil).Once()
				mockIter.On("Close").Return(nil)

				mockStore := new(MockUtxostore)
				mockStore.On("GetPrunableUnminedTxIterator", uint32(5)).Return(mockIter, nil)

				var (
					sizes []int
					seen  = map[chainhash.Hash]int{}
				)

				callCtx, cancel := context.WithCancel(ctx)
				defer cancel()

				capture := func(args mock.Arguments) {
					txIDs := args.Get(1).([]chainhash.Hash)
					sizes = append(sizes, len(txIDs))

					if len(sizes) == tc.cancelCall {
						cancel()
					}

					for _, h := range txIDs {
						seen[h]++
					}
				}

				preserveUntil := uint32(10) + chunkSettings.UtxoStore.ParentPreservationBlocks

				switch {
				case tc.failCall > 0:
					mockStore.On("PreserveTransactions", mock.Anything, mock.Anything, preserveUntil).Run(capture).Return(nil).Times(tc.failCall - 1)
					mockStore.On("PreserveTransactions", mock.Anything, mock.Anything, preserveUntil).Run(capture).Return(errors.NewStorageError("chunk failed")).Once()
				case tc.cancelCall > 0:
					mockStore.On("PreserveTransactions", mock.Anything, mock.Anything, preserveUntil).Run(capture).Return(nil).Times(tc.cancelCall)
				default:
					mockStore.On("PreserveTransactions", mock.Anything, mock.Anything, preserveUntil).Run(capture).Return(nil)
				}

				count, err := PreserveParentsOfOldUnminedTransactions(callCtx, mockStore, 10, "<test-hash>", chunkSettings, logger)

				require.Equal(t, tc.wantSizes, sizes)

				if tc.wantErr {
					require.Error(t, err)

					if tc.failCall > 0 {
						preservedBefore := 0
						for _, size := range tc.wantSizes[:tc.failCall-1] {
							preservedBefore += size
						}

						require.ErrorContains(t, err, fmt.Sprintf("(%d of 5 preserved before the failure)", preservedBefore))
					}

					return
				}

				require.NoError(t, err)
				require.Equal(t, 3, count)
				require.Len(t, seen, 5)

				for i := 1; i <= 5; i++ {
					require.Equal(t, 1, seen[parent(i)], "parent %d", i)
				}

				mockStore.AssertExpectations(t)
				mockIter.AssertExpectations(t)
			})
		}
	})
}

// NOTE: TestPreserveSingleUnminedTransactionParents_Coverage removed after refactoring
// to use iterator-based approach. The main functionality is tested by
// TestStoreAgnosticPreserveParentsOfOldUnminedTransactions which tests the public API.

func TestPreserveSingleUnminedTransactionParents_Coverage_Removed(t *testing.T) {
	// This test was removed because preserveSingleUnminedTransactionParents() helper
	// was replaced with iterator-based implementation in PreserveParentsOfOldUnminedTransactions()
	t.Skip("Test removed - function refactored to use iterator")

	/*
		ctx := context.Background()
		logger := ulogger.TestLogger{}

		t.Run("handles Get failure", func(t *testing.T) {
			mockStore := new(MockUtxostore)
			txHash := chainhash.HashH([]byte("test"))

			mockStore.On("Get", mock.Anything, &txHash, mock.Anything).
				Return(nil, errors.NewProcessingError("not found"))

			err := preserveSingleUnminedTransactionParents(ctx, mockStore, &txHash, 1000, &settings.Settings{}, logger)

			assert.Error(t, err)
			assert.Contains(t, err.Error(), "failed to get transaction")
			mockStore.AssertExpectations(t)
		})

		t.Run("handles nil transaction", func(t *testing.T) {
			mockStore := new(MockUtxostore)
			txHash := chainhash.HashH([]byte("test"))

			// Return empty TxInpoints (no parent hashes)
			mockStore.On("Get", mock.Anything, &txHash, mock.Anything).
				Return(&meta.Data{TxInpoints: subtree.NewTxInpoints()}, nil)

			err := preserveSingleUnminedTransactionParents(ctx, mockStore, &txHash, 1000, &settings.Settings{}, logger)

			assert.Error(t, err)
			assert.Contains(t, err.Error(), "has no inpoints")
			mockStore.AssertExpectations(t)
		})

		t.Run("continues when preserve fails", func(t *testing.T) {
			mockStore := new(MockUtxostore)
			txHash := chainhash.HashH([]byte("test"))

			// Use a transaction with inputs to trigger PreserveTransactions
			tx, _ := bt.NewTxFromString("010000000000000000ef0152a9231baa4e4b05dc30c8fbb7787bab5f460d4d33b039c39dd8cc006f3363e4020000006b483045022100ce3605307dd1633d3c14de4a0cf0df1439f392994e561b648897c4e540baa9ad02207af74878a7575a95c9599e9cdc7e6d73308608ee59abcd90af3ea1a5c0cca41541210275f8390df62d1e951920b623b8ef9c2a67c4d2574d408e422fb334dd1f3ee5b6ffffffff706b9600000000001976a914a32f7eaae3afd5f73a2d6009b93f91aa11d16eef88ac05404b4c00000000001976a914aabb8c2f08567e2d29e3a64f1f833eee85aaf74d88ac80841e00000000001976a914a4aff400bef2fa074169453e703c611c6b9df51588ac204e0000000000001976a9144669d92d46393c38594b2f07587f01b3e5289f6088ac204e0000000000001976a914a461497034343a91683e86b568c8945fb73aca0288ac99fe2a00000000001976a914de7850e419719258077abd37d4fcccdb0a659b9388ac00000000")

			// Create TxInpoints from the transaction
			txInpoints, _ := subtree.NewTxInpointsFromTx(tx)

			mockStore.On("Get", mock.Anything, &txHash, mock.Anything).
				Return(&meta.Data{TxInpoints: txInpoints}, nil)

			mockStore.On("PreserveTransactions", mock.Anything, mock.Anything, mock.Anything).
				Return(errors.NewProcessingError("preserve failed"))

			cleanupErr := preserveSingleUnminedTransactionParents(ctx, mockStore, &txHash, 1000, &settings.Settings{}, logger)

			assert.Error(t, cleanupErr) // Should return error when preserve fails
			mockStore.AssertExpectations(t)
		})

		t.Run("handles transaction with no inputs", func(t *testing.T) {
			mockStore := new(MockUtxostore)
			txHash := chainhash.HashH([]byte("test"))

			tx := bt.NewTx()
			tx.Version = 1
			// No inputs - should skip PreserveTransactions

			// Create empty TxInpoints (no parent hashes)
			txInpoints := subtree.NewTxInpoints()

			mockStore.On("Get", mock.Anything, &txHash, mock.Anything).
				Return(&meta.Data{TxInpoints: txInpoints}, nil)

			cleanupErr := preserveSingleUnminedTransactionParents(ctx, mockStore, &txHash, 1000, &settings.Settings{}, logger)

			assert.Error(t, cleanupErr)
			assert.Contains(t, cleanupErr.Error(), "has no inpoints")
			mockStore.AssertExpectations(t)
			// Should not call PreserveTransactions for transaction with no inputs
			mockStore.AssertNotCalled(t, "PreserveTransactions")
		})
	*/
}

// A chunk size below 1 must still bound the batch, and no setting may lift it past the cap the
// Aerospike request limit allows.
func TestPreserveChunkSize(t *testing.T) {
	for _, tc := range []struct{ setting, want int }{
		{setting: 0, want: 1024},
		{setting: -5, want: 1024},
		{setting: 3, want: 3},
		{setting: 100_000, want: 100_000},
		{setting: 100_001, want: 100_000},
	} {
		tSettings := test.CreateBaseTestSettings(t)
		tSettings.Pruner.UTXOChunkSize = tc.setting
		require.Equal(t, tc.want, PreserveChunkSize(tSettings), "pruner_utxoChunkSize=%d", tc.setting)
	}
}

// BackdatedUnminedSince must hand a mined->unmined transaction straight to the phase-1
// preservation scan: the value has to satisfy the scan's server-side range filter
// [1, blockHeight - unminedTxRetention] at the very next pruner cycle.
func TestBackdatedUnminedSince(t *testing.T) {
	const retention = uint32(144)

	assert.Equal(t, uint32(856), BackdatedUnminedSince(1000, retention))
	assert.Equal(t, uint32(1), BackdatedUnminedSince(145, retention), "exactly one block past retention lands on the floor")
	assert.Equal(t, uint32(1), BackdatedUnminedSince(144, retention), "height equal to retention floors at 1, never 0")
	assert.Equal(t, uint32(1), BackdatedUnminedSince(10, retention), "height below retention floors at 1")
	assert.Equal(t, uint32(1000), BackdatedUnminedSince(1000, 0), "zero retention stamps the current height")

	// The stamped value must be <= the cutoff PreserveParentsOfOldUnminedTransactions uses at
	// the same height, so the transaction is picked up on the next cycle.
	for _, h := range []uint32{145, 200, 1000, 967060} {
		cutoff := h - retention
		assert.LessOrEqual(t, BackdatedUnminedSince(h, retention), cutoff, "height %d", h)
	}
}

// UnminedValidatedHeight is the height an unmined transaction with no block was validated at: its
// unminedSince while that is a real height inside the retention of the tip, and 0 (unknown)
// otherwise. A backdated unminedSince (BackdatedUnminedSince) is the tip less the retention, which
// is outside the window, so a transaction a reorg moved back reads as unknown.
func TestUnminedValidatedHeight(t *testing.T) {
	const retention = uint32(144)

	require.Equal(t, uint32(490), UnminedValidatedHeight(490, 500, retention), "inside the retention")
	require.Equal(t, uint32(357), UnminedValidatedHeight(357, 500, retention), "one block inside the retention")
	require.Equal(t, uint32(0), UnminedValidatedHeight(356, 500, retention), "exactly the tip less the retention is outside")
	require.Equal(t, uint32(0), UnminedValidatedHeight(BackdatedUnminedSince(500, retention), 500, retention), "a backdated value is unknown")
	require.Equal(t, uint32(0), UnminedValidatedHeight(0, 500, retention), "not stamped")
	require.Equal(t, uint32(0), UnminedValidatedHeight(1, 500, retention), "1 is the floor of a backdated value")
	require.Equal(t, uint32(2), UnminedValidatedHeight(2, 100, retention), "a tip within the retention of genesis keeps every real height")
	require.Equal(t, uint32(0), UnminedValidatedHeight(1, 100, retention), "1 is never a real height")
}
