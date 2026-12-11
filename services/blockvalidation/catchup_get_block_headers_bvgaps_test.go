//go:build bvgaps

package blockvalidation

import (
	"testing"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockvalidation/catchup"
	"github.com/bsv-blockchain/teranode/services/blockvalidation/testhelpers"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test/fault"
	"github.com/stretchr/testify/require"
)

// TestKnownDefect_LocalFaultsDuringHeaderFetchDoNotChargeThePeer fails this node's own blockchain
// reads during catch-up's header fetch as many times as opens a breaker. The peer's breaker must
// stay closed and the peer uncharged (backlog 51; BV-CATCHUP-026, BV-PEER-006; GAP-BV-023).
func TestKnownDefect_LocalFaultsDuringHeaderFetchDoNotChargeThePeer(t *testing.T) {
	for _, method := range []string{"GetBlockExists", "GetBestBlockHeader", "GetBlockLocator"} {
		t.Run(method, func(t *testing.T) {
			const peerID = "honest-peer"

			plan := fault.NewPlan()
			plan.On(method).In(fault.StoreBlockchain).Fail(errors.NewServiceError("injected local %s failure", method))

			stack := testhelpers.NewStack(t, testhelpers.WithFaults(plan))
			p2pClient := &failureCountingP2PClient{}

			server := New(ulogger.TestLogger{}, stack.Settings, stack.SubtreeStore, stack.TxStore, stack.UTXOStore,
				nil, stack.Blockchain, nil, nil, p2pClient)
			server.blockValidation = NewBlockValidation(stack.Ctx, ulogger.TestLogger{}, stack.Settings, stack.Blockchain,
				stack.SubtreeStore, stack.TxStore, stack.UTXOStore, nil, nil)

			t.Cleanup(server.blockValidation.StopCaches)

			failures := stack.Settings.BlockValidation.CircuitBreakerFailureThreshold
			genesis := stack.Settings.ChainCfgParams.GenesisHash

			// Each announcement is a different block, so the per-block attempt cap never stops one.
			for i := range failures {
				header := &model.BlockHeader{Version: 1, HashPrevBlock: genesis, HashMerkleRoot: genesis, Timestamp: uint32(1700000000 + i), Bits: model.NBit{0xff, 0xff, 0x7f, 0x20}} //nolint:gosec
				server.processCatchupChItem(stack.Ctx, processBlockCatchup{block: &model.Block{Header: header, Height: 1}, peerID: peerID, baseURL: "http://honest-peer"})
			}

			require.Positive(t, plan.Count(method), "precondition: the header fetch reached %s", method)

			state, recorded, _, _ := server.peerCircuitBreakers.GetBreaker(peerID).GetStats()
			require.Zero(t, recorded, "local %s failures were recorded against the peer's breaker", method)
			require.Equal(t, catchup.StateClosed, state)
			require.Zero(t, p2pClient.failures, "the peer's reputation was charged")
			require.Zero(t, plan.Count("ReportPeerFailure"), "the peer was reported for rotation")
		})
	}
}
