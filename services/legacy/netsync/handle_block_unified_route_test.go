package netsync

import (
	"bytes"
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/go-wire"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/services/blockassembly/blockassembly_api"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/stores/utxo/nullstore"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// TestHandleConvertedBlock_ABlockAssemblyGateFailureIsALocalFault proves that legacy sync's own
// block-assembly wait, ended by a deadline or given up after its tries, reaches the park as
// retry-later on every route. The bare give-up would make the park delete its only copy.
func TestHandleConvertedBlock_ABlockAssemblyGateFailureIsALocalFault(t *testing.T) {
	initPrometheusMetrics()

	const checkpointHeight = int32(1000)
	const parentHeight = uint32(499)
	const blockHeight = parentHeight + 1 // 500, below checkpointHeight

	for _, tc := range []struct {
		name            string
		quickValidate   bool
		aboveCheckpoint bool
		// deadline ends the wait on a context deadline, which the park reads as retry-later
		// even unwrapped. Without it the wait runs out of retries on fake time and gives up.
		deadline bool
	}{
		{name: "unified route, deadline", quickValidate: true, deadline: true},
		{name: "unified route, gives up", quickValidate: true},
		{name: "below the checkpoint with quick validation off, gives up"},
		{name: "above the checkpoint, gives up", quickValidate: true, aboveCheckpoint: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tSettings, params := newOutpointOnlySettings(t, true, true, checkpointHeight)
				tSettings.BlockValidation.QuickValidateBelowCheckpoint = tc.quickValidate

				blockchainClient := &blockchain.Mock{}
				blockchainClient.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil)
				blockchainClient.On("GetBlockHeader", mock.Anything, mock.Anything).Return(&model.BlockHeader{}, &model.BlockHeaderMeta{Height: parentHeight}, nil)

				// Block assembly reports a height far behind the block under test, so the
				// gate never opens.
				blockAssembly := blockassembly.NewMock()
				blockAssembly.On("GetBlockAssemblyState", mock.Anything).Return(&blockassembly_api.StateMessage{CurrentHeight: 0}, nil)

				sm := &SyncManager{
					settings:         tSettings,
					logger:           ulogger.TestLogger{},
					chainParams:      params,
					blockchainClient: blockchainClient,
					blockAssembly:    blockAssembly,
					utxoStore:        &outpointOnlySpyStore{NullStore: &nullstore.NullStore{}},
				}

				wireHeader := wire.BlockHeader{PrevBlock: chainhash.Hash{0x02}, MerkleRoot: chainhash.Hash{0x03}}

				var headerBytes bytes.Buffer
				require.NoError(t, wireHeader.Serialize(&headerBytes))

				header, err := model.NewBlockHeaderFromBytes(headerBytes.Bytes())
				require.NoError(t, err)

				hash := *header.Hash()
				if tc.aboveCheckpoint {
					params.Checkpoints = []chaincfg.Checkpoint{{Height: int32(parentHeight), Hash: &wireHeader.PrevBlock}}
					sm.headerCache = newHeaderCache().WithCheckpoints(params.Checkpoints)
				} else {
					// Proven, so the record passes the unproven-record refusal, which is also a
					// ServiceError, and reaches the gate.
					params.Checkpoints = []chaincfg.Checkpoint{{Height: int32(blockHeight), Hash: &hash}}
					sm.headerCache = newHeaderCache().WithCheckpoints(params.Checkpoints)
					require.True(t, sm.headerCache.Fill(wireHeader.PrevBlock, int32(blockHeight), []*wire.BlockHeader{&wireHeader}))
					require.True(t, sm.blockOrigin(hash).headerProven, "precondition: the block must be proven")
				}

				require.Equal(t, tc.quickValidate && !tc.aboveCheckpoint, sm.unifiedRoute(blockHeight), "precondition: the route")

				blk, err := model.NewBlock(header, coinbaseTx(t), nil, 1, 0, 0, 0)
				require.NoError(t, err)

				ctx := context.Background()
				if tc.deadline {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, 150*time.Millisecond)
					defer cancel()
				}

				err = sm.HandleConvertedBlock(ctx, nil, hash, blk)
				require.Error(t, err)

				if !tc.deadline {
					require.False(t, errors.IsContextError(err), "precondition: the wait gave up, no deadline ended it: %v", err)
					require.Contains(t, err.Error(), "block assembly is behind")
				}

				require.Equal(t, parkDispositionRetryLater.name, parkCommitFailure(err).name, "a block assembly that is behind says nothing about the block: %v", err)
				require.Equal(t, parkDispositionRetryLater, parkCommitFailure(err))
				require.Contains(t, err.Error(), "block assembly not ready")
				blockAssembly.AssertCalled(t, "GetBlockAssemblyState", mock.Anything)
			})
		})
	}
}
