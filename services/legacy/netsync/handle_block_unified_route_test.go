package netsync

import (
	"bytes"
	"context"
	"testing"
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

// TestHandleConvertedBlock_GateFailureOnUnifiedRouteIsALocalFault proves that a parked
// block-assembly gate on the unified route comes back as a ServiceError, which the park
// reads as retry-later; the gate's bare error would make it delete its only copy.
func TestHandleConvertedBlock_GateFailureOnUnifiedRouteIsALocalFault(t *testing.T) {
	initPrometheusMetrics()

	const checkpointHeight = int32(1000)
	const parentHeight = uint32(499)
	const blockHeight = parentHeight + 1 // 500, below checkpointHeight

	tSettings, params := newOutpointOnlySettings(t, true, true, checkpointHeight)
	tSettings.BlockValidation.QuickValidateBelowCheckpoint = true

	blockchainClient := &blockchain.Mock{}
	blockchainClient.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil)
	blockchainClient.On("GetBlockHeader", mock.Anything, mock.Anything).Return(&model.BlockHeader{}, &model.BlockHeaderMeta{Height: parentHeight}, nil)

	// Block assembly reports a height far behind the block under test, so the
	// gate never opens. The bound on how long the test waits for that to give
	// up comes from the short context below, not from these mocked calls —
	// WaitForBlockAssemblyReady retries up to 100 times on a linear backoff.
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

	// Proven, so the record passes the unproven-record refusal, which is also a ServiceError,
	// and reaches the gate.
	hash := *header.Hash()
	params.Checkpoints = []chaincfg.Checkpoint{{Height: int32(blockHeight), Hash: &hash}}
	sm.headerCache = newHeaderCache().WithCheckpoints(params.Checkpoints)
	require.True(t, sm.headerCache.Fill(wireHeader.PrevBlock, int32(blockHeight), []*wire.BlockHeader{&wireHeader}))
	require.True(t, sm.blockOrigin(hash).headerProven, "precondition: the block must be proven")
	require.True(t, sm.unifiedRoute(blockHeight), "precondition: this block must take the unified route")

	blk, err := model.NewBlock(header, coinbaseTx(t), nil, 1, 0, 0, 0)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()

	err = sm.HandleConvertedBlock(ctx, nil, hash, blk)
	require.Error(t, err)
	require.True(t, errors.IsTransientLocalError(err), "a parked gate on the unified route must be a local fault, got: %v", err)
	require.Contains(t, err.Error(), "block assembly not ready")
	blockAssembly.AssertCalled(t, "GetBlockAssemblyState", mock.Anything)
}
