package daemon

import (
	"context"
	"net/url"
	"strings"
	"testing"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// Subtree validation, block validation, the validator, block assembly and the pruner each start the
// lane index on their own. A service that hands its transactions to a validator (propagation, legacy, RPC)
// starts it only when that validator runs in-process; a process running none of these does not.
func TestNeedsLaneReader(t *testing.T) {
	require.False(t, needsLaneReader(false, false, false, false, false, false, false), "none of them")
	require.False(t, needsLaneReader(false, false, false, false, false, true, false), "a local validator setting alone")
	require.False(t, needsLaneReader(false, false, false, false, true, false, false), "a validator client with a remote validator")
	require.True(t, needsLaneReader(false, false, false, false, true, true, false), "a validator client with a local validator")

	for i, name := range []string{"subtree validation", "block validation", "validator", "block assembly", "pruner"} {
		flags := make([]bool, 5)
		flags[i] = true

		require.True(t, needsLaneReader(flags[0], flags[1], flags[2], flags[3], false, false, flags[4]), name)
	}
}

// Start decides from the services the command line switches on. Each service that checks parents, and
// the pruner, keeps a lane index; each that creates records takes a lane lease. A service that hands
// its transactions to a validator (propagation, legacy, RPC) does either only when that validator runs in-process.
func TestLaneServicesWanted(t *testing.T) {
	services := []string{serviceSubtreeValidationFormal, serviceBlockValidationFormal, serviceValidatorFormal,
		serviceBlockAssemblyFormal, servicePropagationFormal, serviceLegacyFormal, serviceRPCFormal, servicePrunerFormal,
		serviceAssetFormal, serviceAlertFormal, serviceBlockPersisterFormal, serviceUtxoPersisterFormal, serviceNameP2PFormal, serviceBlockchainFormal}

	only := func(on string) []string {
		args := make([]string, 0, len(services))

		for _, s := range services {
			flag := "0"
			if s == on {
				flag = "1"
			}

			args = append(args, "-"+strings.ToLower(s)+"="+flag)
		}

		return args
	}

	for _, c := range []struct {
		service                           string
		local                             bool
		wantReader, wantLease, wantStrict bool
	}{
		{"", true, false, false, false},
		{serviceSubtreeValidationFormal, false, true, true, true},
		{serviceBlockValidationFormal, false, true, true, true},
		{serviceValidatorFormal, false, true, true, true},
		{serviceBlockAssemblyFormal, false, true, true, true},
		{servicePrunerFormal, true, true, false, false},
		{servicePropagationFormal, true, true, true, true},
		{servicePropagationFormal, false, false, false, false},
		{serviceLegacyFormal, true, true, true, true},
		{serviceLegacyFormal, false, false, false, true},
		{serviceRPCFormal, true, true, true, true},
		{serviceRPCFormal, false, false, false, false},
		{serviceAssetFormal, true, false, false, false},
		{serviceAlertFormal, true, false, false, false},
		{serviceBlockPersisterFormal, true, false, false, false},
		{serviceUtxoPersisterFormal, true, false, false, false},
		{serviceNameP2PFormal, true, false, false, false},
		{serviceBlockchainFormal, true, false, false, false},
	} {
		require.Equal(t, c.wantReader, laneReaderWanted(only(c.service), c.local), "lane index: %q, local validator %t", c.service, c.local)
		require.Equal(t, c.wantLease, laneLeaseWanted(only(c.service), c.local), "lane lease: %q, local validator %t", c.service, c.local)
		require.Equal(t, c.wantStrict, laneStrictWanted(only(c.service), c.local), "strict decision: %q, local validator %t", c.service, c.local)
	}
}

// startServices sets whether the process's UTXO store takes a lane lease before it starts anything:
// a validator process takes one, legacy only with a local validator, and asset or the pruner none.
func TestStartServicesDecidesTheLaneLease(t *testing.T) {
	for _, c := range []struct {
		service    string
		local      bool
		wantLease  bool
		wantStrict bool
	}{
		{serviceValidatorFormal, false, true, true},
		{serviceAssetFormal, true, false, false},
		{servicePrunerFormal, true, false, false},
		{serviceLegacyFormal, true, true, true},
		{serviceLegacyFormal, false, false, true},
	} {
		d := &Daemon{daemonStores: &Stores{skipLaneLease: c.wantLease, skipLaneStrict: c.wantStrict}, loggerFactory: func(string) ulogger.Logger { return ulogger.TestLogger{} }}

		appSettings := settings.NewSettings()
		appSettings.Validator.UseLocalValidator = c.local

		args := []string{"-all=0", "-help=1", "-" + strings.ToLower(c.service) + "=1"}
		require.NoError(t, d.startServices(context.Background(), ulogger.TestLogger{}, appSettings, nil, args, nil))
		require.Equal(t, !c.wantLease, d.daemonStores.skipLaneLease, "%s, local validator %t", c.service, c.local)
		require.Equal(t, !c.wantStrict, d.daemonStores.skipLaneStrict, "%s, local validator %t decides strict lane input", c.service, c.local)
	}
}

// At lanes a process running both the blockchain service and block validation must run the pruner,
// the only writer of the era floors, and startServices refuses it before it starts anything.
func TestCheckLanePruner(t *testing.T) {
	const both = "-blockchain=1 -blockvalidation=1"

	withEras := func(step settings.LaneMigration, eras bool) *settings.Settings {
		tSettings := settings.NewSettings()
		tSettings.UtxoStore.LaneMigration = step

		params := *tSettings.ChainCfgParams
		params.GenesisActivationHeight, params.ChronicleActivationHeight = 0, 0

		if eras {
			params.GenesisActivationHeight, params.ChronicleActivationHeight = 3, 8
		}

		tSettings.ChainCfgParams = &params

		return tSettings
	}

	args := func(services string) []string {
		return append([]string{"-all=0"}, strings.Fields(services)...)
	}

	for _, c := range []struct {
		name     string
		step     settings.LaneMigration
		eras     bool
		services string
		refused  bool
	}{
		{"lanes without the pruner", settings.LaneMigrationLanes, true, both, true},
		{"lanes with the pruner", settings.LaneMigrationLanes, true, both + " -pruner=1", false},
		{"lanes, blockchain only", settings.LaneMigrationLanes, true, "-blockchain=1", false},
		{"lanes, block validation only", settings.LaneMigrationLanes, true, "-blockvalidation=1", false},
		{"shadow without the pruner", settings.LaneMigrationShadow, true, both, false},
		{"off without the pruner", settings.LaneMigrationOff, true, both, false},
		{"lanes on a chain with no era heights", settings.LaneMigrationLanes, false, both, false},
	} {
		err := checkLanePruner(withEras(c.step, c.eras), args(c.services))
		if c.refused {
			require.ErrorIs(t, err, errors.ErrConfiguration, c.name)
		} else {
			require.NoError(t, err, c.name)
		}
	}

	d := &Daemon{daemonStores: &Stores{}, loggerFactory: func(string) ulogger.Logger { return ulogger.TestLogger{} }}

	err := d.startServices(t.Context(), ulogger.TestLogger{}, withEras(settings.LaneMigrationLanes, true), nil, args(both), nil)
	require.ErrorIs(t, err, errors.ErrConfiguration)
	require.ErrorContains(t, err, "needs the pruner service")
}

// At off, starting the lane reader starts nothing and clears a reader left from before.
func TestStartLaneReaderAtOffStartsNothing(t *testing.T) {
	u, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	shadow := test.CreateBaseTestSettings(t)
	shadow.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	store, err := blockchainsql.New(ulogger.TestLogger{}, u, shadow)
	require.NoError(t, err)

	t.Cleanup(func() { _ = store.Close(context.Background()) })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	require.NotNil(t, lanereader.Start(ctx, ulogger.TestLogger{}, shadow, store))
	require.NotNil(t, lanereader.Current())

	d := &Daemon{}
	d.startLaneReader(ctx, test.CreateBaseTestSettings(t), func(string) ulogger.Logger { return ulogger.TestLogger{} })

	require.Nil(t, lanereader.Current())
}
