//go:build bvgaps

package blockvalidation

import (
	"fmt"
	"net/http"
	"net/url"
	"testing"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockvalidation/catchup"
	"github.com/bsv-blockchain/teranode/services/blockvalidation/testhelpers"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// newProducerlessFixture configures the invalid-blocks topic with a partitions value outside
// int32, so creating the producer fails without exiting the process (AC-BV-STARTUP-006.1).
func newProducerlessFixture(t *testing.T) *stateMatrixFixture {
	t.Helper()

	fx := newStateMatrixFixture(t, blockchain.FSMStateRUNNING, testhelpers.WithSettings(func(s *settings.Settings) {
		s.Kafka.InvalidBlocks = "invalid_blocks"
		s.Kafka.InvalidBlocksConfig = &url.URL{Scheme: "memory", Host: "localhost", Path: "/invalid_blocks", RawQuery: "partitions=4294967296"}
	}))
	fx.server.settings.BlockValidation.GRPCListenAddress = ""

	require.Nil(t, fx.server.blockValidation.invalidBlockKafkaProducer, "the producer was created; the setup no longer reaches the failure")

	return fx
}

// GAP-BV-034, BV-STARTUP-006: readiness fails when the invalid-block producer could not be created.
func TestKnownDefect_ReadinessFailsWithoutTheInvalidBlockProducer(t *testing.T) {
	fx := newProducerlessFixture(t)

	require.Equal(t, http.StatusServiceUnavailable, readiness(t, fx.server).status, "readiness passed without the invalid-block producer")
}

// GAP-BV-034: the failed producer is kept as a typed nil, so its nil checks pass and Publish
// panics. markBlockAsInvalid publishes first, so a block found invalid stays stored valid.
func TestKnownDefect_InvalidVerdictLandsWithoutTheInvalidBlockProducer(t *testing.T) {
	fx := newProducerlessFixture(t)

	block := ancestorVerdictCoinbaseOnlyBlock(t, fx.stack.Settings.ChainCfgParams.GenesisHash, 1)
	require.NoError(t, fx.stack.InnerBlockchain.AddBlock(fx.stack.Ctx, block, ""))

	err := func() (err error) {
		defer func() {
			if r := recover(); r != nil {
				err = errors.NewProcessingError("panicked: %s", fmt.Sprint(r))
			}
		}()

		return fx.server.blockValidation.markBlockAsInvalid(fx.stack.Ctx, block, "test verdict", "", "")
	}()
	require.NoError(t, err)

	_, meta, err := fx.stack.InnerBlockchain.GetBlockHeader(fx.stack.Ctx, block.Hash())
	require.NoError(t, err)
	require.True(t, meta.Invalid, "a block found invalid is still stored valid")
}

// TestKnownDefect_ServerPeerBreaker_ClosesAfterTheSuccessThreshold drives the breaker the server
// itself builds, so its configuration admits the probes its success threshold needs (backlog 44,
// BV-CATCHUP-025). It fails until GAP-BV-022 is fixed: New hard-codes one half-open slot.
func TestKnownDefect_ServerPeerBreaker_ClosesAfterTheSuccessThreshold(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockValidation.CircuitBreakerTimeoutSeconds = 0 // probe at once instead of after the open timeout

	server := New(ulogger.TestLogger{}, tSettings, nil, nil, nil, nil, nil, nil, nil, nil)
	breaker := server.peerCircuitBreakers.GetBreaker("recovering-peer")

	defaults := settings.NewSettings().BlockValidation
	require.Equal(t, defaults.CircuitBreakerSuccessThreshold, tSettings.BlockValidation.CircuitBreakerSuccessThreshold, "the production success threshold")

	for range tSettings.BlockValidation.CircuitBreakerFailureThreshold {
		require.True(t, breaker.CanCall())
		breaker.RecordFailure()
	}

	require.Equal(t, catchup.StateOpen, breaker.GetState())

	for probe := 1; probe <= tSettings.BlockValidation.CircuitBreakerSuccessThreshold; probe++ {
		require.Truef(t, breaker.CanCall(), "probe %d of %d was refused", probe, tSettings.BlockValidation.CircuitBreakerSuccessThreshold)
		breaker.RecordSuccess()
	}

	require.Equal(t, catchup.StateClosed, breaker.GetState())
}
