package teranodecli

import (
	"bytes"
	"context"
	"net/url"
	"testing"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo/nullstore"
	utxosql "github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// The command installs what is missing: a lane column dropped from a SQL store comes back.
func TestPrepareLaneSchemaOnASQLStore(t *testing.T) {
	u, err := url.Parse("sqlitememory:///lane_schema_cli")
	require.NoError(t, err)

	store, err := utxosql.New(context.Background(), ulogger.TestLogger{}, test.CreateBaseTestSettings(t), u)
	require.NoError(t, err)

	_, err = store.RawDB().Exec(`ALTER TABLE outputs DROP COLUMN spending_lane_position`)
	require.NoError(t, err)
	require.Zero(t, outputsColumnCount(t, store, "spending_lane_position"))

	var out bytes.Buffer
	require.NoError(t, prepareLaneSchema(context.Background(), store, &out))
	require.Contains(t, out.String(), "Lane schema installed")
	require.Equal(t, 1, outputsColumnCount(t, store, "spending_lane_position"))
}

// The command opens the store at off whatever the node's step, so it runs on a node set to lanes: a
// SQL store, which the factory refuses to open at lanes, is opened and prepared.
func TestPrepareLaneSchemaOpensTheStoreAtOff(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	u, err := url.Parse("sqlitememory:///lane_schema_cli_at_lanes")
	require.NoError(t, err)

	tSettings.UtxoStore.UtxoStore = u
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationLanes

	var out bytes.Buffer
	require.NoError(t, laneSchemaExecute(ulogger.TestLogger{}, tSettings, &out)(nil))
	require.Contains(t, out.String(), "Lane schema installed")
	require.Equal(t, settings.LaneMigrationOff, laneSchemaSettings(tSettings).UtxoStore.LaneMigration, "not shadow, which refuses a store without lane positions")
	require.Equal(t, settings.LaneMigrationLanes, tSettings.UtxoStore.LaneMigration, "the node's settings are left as they were")
}

func outputsColumnCount(t *testing.T, store *utxosql.Store, column string) int {
	t.Helper()

	var n int
	require.NoError(t, store.RawDB().QueryRow(`SELECT count(*) FROM pragma_table_info('outputs') WHERE name = $1`, column).Scan(&n))

	return n
}

// failingPreparer is a real SQL store whose lane schema install fails, as it does for a role that
// does not own the tables.
type failingPreparer struct {
	*utxosql.Store
}

func (failingPreparer) PrepareLaneSchema(context.Context) error {
	return errors.NewStorageError("permission denied for table outputs")
}

func TestPrepareLaneSchemaReportsAFailedInstall(t *testing.T) {
	u, err := url.Parse("sqlitememory:///lane_schema_cli_fail")
	require.NoError(t, err)

	store, err := utxosql.New(context.Background(), ulogger.TestLogger{}, test.CreateBaseTestSettings(t), u)
	require.NoError(t, err)

	var out bytes.Buffer
	err = prepareLaneSchema(context.Background(), failingPreparer{store}, &out)
	require.Error(t, err)
	require.Contains(t, err.Error(), "permission denied")
	require.NotContains(t, out.String(), "installed")
}

// checkedPreparer is a real SQL store whose install returns success, with a lane column check that
// gives the answer and error set here.
type checkedPreparer struct {
	*utxosql.Store
	installed bool
	err       error
}

func (checkedPreparer) PrepareLaneSchema(context.Context) error { return nil }

func (c checkedPreparer) LaneSchemaInstalled(context.Context) (bool, error) {
	return c.installed, c.err
}

// Where the store can check its lane columns, the command checks them after the install and
// reports success only when all are there.
func TestPrepareLaneSchemaChecksTheColumnsAfterTheInstall(t *testing.T) {
	u, err := url.Parse("sqlitememory:///lane_schema_cli_check")
	require.NoError(t, err)

	store, err := utxosql.New(context.Background(), ulogger.TestLogger{}, test.CreateBaseTestSettings(t), u)
	require.NoError(t, err)

	var out bytes.Buffer
	require.NoError(t, prepareLaneSchema(context.Background(), checkedPreparer{Store: store, installed: true}, &out))
	require.Contains(t, out.String(), "Lane schema installed")

	out.Reset()
	err = prepareLaneSchema(context.Background(), checkedPreparer{Store: store}, &out)
	require.ErrorContains(t, err, "still missing")
	require.NotContains(t, out.String(), "installed")

	out.Reset()
	err = prepareLaneSchema(context.Background(), checkedPreparer{Store: store, err: errors.NewStorageError("connection reset")}, &out)
	require.ErrorContains(t, err, "connection reset")
	require.NotContains(t, out.String(), "installed")
}

// teranode-cli dispatches prepare-lane-schema to this command: its --help prints the command's
// long help and exits 0, where an unknown command exits 1. Start exits the process, so it runs in
// a child copy of this test binary.
func TestPrepareLaneSchemaIsDispatched(t *testing.T) {
	if startCLIChild() {
		return
	}

	out, err := runCLIChild("TestPrepareLaneSchemaIsDispatched", "prepare-lane-schema", "--help")
	require.NoError(t, err, out)
	require.Contains(t, out, "Usage of prepare-lane-schema")
	require.Contains(t, out, "Installs the lane columns")
}

func TestPrepareLaneSchemaOnAStoreWithoutOne(t *testing.T) {
	store, err := nullstore.NewNullStore()
	require.NoError(t, err)

	var out bytes.Buffer
	require.NoError(t, prepareLaneSchema(context.Background(), store, &out))
	require.Contains(t, out.String(), "no lane schema")
}

func TestPrepareLaneSchemaRefusesArguments(t *testing.T) {
	require.Error(t, laneSchemaExecute(ulogger.TestLogger{}, test.CreateBaseTestSettings(t), &bytes.Buffer{})([]string{"x"}))
}
