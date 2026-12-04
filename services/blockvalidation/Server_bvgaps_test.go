//go:build bvgaps

package blockvalidation

import (
	"testing"

	"github.com/bsv-blockchain/teranode/services/blockvalidation/catchup"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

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
