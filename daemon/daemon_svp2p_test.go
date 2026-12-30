package daemon

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/stretchr/testify/require"
)

// The legacy and svp2p services bridge the same P2P network with the same
// legacy_* settings and ports; running both in one daemon must be refused.
func TestValidateServiceExclusions(t *testing.T) {
	require.NoError(t, validateServiceExclusions(false, false))
	require.NoError(t, validateServiceExclusions(true, false))
	require.NoError(t, validateServiceExclusions(false, true))

	err := validateServiceExclusions(true, true)
	require.Error(t, err)
	require.Contains(t, err.Error(), "cannot run together")

	// startServices must apply the rule. With -help=1 it starts nothing, so
	// without the check this call returns nil.
	d := &Daemon{daemonStores: &Stores{}, loggerFactory: func(string) ulogger.Logger { return ulogger.TestLogger{} }}
	args := []string{"-all=0", "-help=1", "-legacy=1", "-svp2p=1"}

	err = d.startServices(context.Background(), ulogger.TestLogger{}, settings.NewSettings(), nil, args, nil)
	require.ErrorContains(t, err, "cannot run together")
}
