//go:build bvgaps

package blockvalidation

import (
	"testing"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockvalidation/blockvalidation_api"
	"github.com/stretchr/testify/require"
)

// GAP-BV-066 (BV-REVALIDATE-001 to 003): a RevalidateBlock right after ProcessBlock must validate
// again, not replay ProcessBlock's result from the grace window. Today an invalidated block stays
// invalid behind a success, and a valid one is not refused.
func TestKnownDefect_RevalidateBlockSoonAfterValidationValidatesAfresh(t *testing.T) {
	for _, invalidate := range []bool{true, false} {
		name := "stored valid"
		if invalidate {
			name = "invalidated"
		}

		t.Run(name, func(t *testing.T) {
			fx := newStateMatrixFixture(t, blockchain.FSMStateRUNNING)
			ctx := fx.stack.Ctx

			block := ancestorVerdictCoinbaseOnlyBlock(t, fx.stack.Settings.ChainCfgParams.GenesisHash, 1)
			blockBytes, err := block.Bytes()
			require.NoError(t, err)

			_, err = fx.server.ProcessBlock(ctx, &blockvalidation_api.ProcessBlockRequest{Block: blockBytes, Height: 1})
			require.NoError(t, err)

			if invalidate {
				_, err = fx.stack.InnerBlockchain.InvalidateBlock(ctx, block.Hash())
				require.NoError(t, err)
			}

			_, err = fx.server.RevalidateBlock(ctx, &blockvalidation_api.RevalidateBlockRequest{Hash: block.Hash()[:]})

			_, meta, metaErr := fx.stack.InnerBlockchain.GetBlockHeader(ctx, block.Hash())
			require.NoError(t, metaErr)
			require.False(t, meta.Invalid, "the block is stored valid afterwards")

			if invalidate {
				require.NoError(t, err)
				return
			}

			require.Error(t, err, "a block that is not invalid is refused (BV-REVALIDATE-002)")
			require.True(t, errors.Is(err, errors.ErrProcessing), "got %v", err)
		})
	}
}
