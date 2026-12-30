package teranodecli

import (
	"context"
	"fmt"
	"io"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	utxofactory "github.com/bsv-blockchain/teranode/stores/utxo/factory"
	"github.com/bsv-blockchain/teranode/ulogger"
)

const laneSchemaLongHelp = `Installs the lane columns of the configured UTXO store: nullable, empty columns for the
lane positions that the lane migration later fills. Run it before the historical conversion, with
every teranode process of the node stopped, as a database role that owns the tables. It opens the
store at off whatever utxostore_laneMigration says, so it also installs the columns a utxoset store at
lanes refuses to open without. On a new database, opening the store can create its base schema and its
metadata rows. The command takes no arguments and is safe to run again. The lane columns it adds are
empty: it fills no existing row. Start the node's processes afterwards so each sees the same schema.
The blockchain store's lane tables are not this command's: every start of the blockchain service creates them when its database role may CREATE. A role without CREATE needs
the database owner to create the lane tables and the lane_map_lane_last and lane_floor_anchor indexes first, then grant
SELECT and INSERT on lane_gap and the three lane_conversion tables, SELECT, INSERT and DELETE on
lane_map, whose rows for a block convert-lane-history rewrites when it adds a missing coinbase row
(on either store) and when it writes positions on utxoset,
SELECT, INSERT and DELETE on lane_floor, which the floor writer and a late
map-row insert delete from, SELECT, INSERT and UPDATE on lane_lease, SELECT and INSERT on
lane_close, and SELECT, INSERT and DELETE on lane_handout, which lease open, renewal, release and the
stale-lease sweep write. Without DELETE on lane_handout a lease open cannot continue a lane its
previous lease released, so each restart starts the lane above its newest grant and leaves a gap.`

// laneSchemaSettings returns a copy of tSettings at lane migration step off, whatever the node's step: a
// utxoset store refuses to open at lanes until the columns exist, and this command installs them.
func laneSchemaSettings(tSettings *settings.Settings) *settings.Settings {
	atOff := *tSettings
	atOff.UtxoStore.LaneMigration = settings.LaneMigrationOff

	return &atOff
}

// laneSchemaExecute opens the configured UTXO store and installs its lane columns.
func laneSchemaExecute(logger ulogger.Logger, tSettings *settings.Settings, out io.Writer) func(args []string) error {
	return func(args []string) error {
		if len(args) != 0 {
			return errors.NewInvalidArgumentError("prepare-lane-schema takes no arguments")
		}

		ctx := context.Background()

		store, err := utxofactory.NewStore(ctx, logger, laneSchemaSettings(tSettings), "prepare-lane-schema", false)
		if err != nil {
			return errors.NewStorageError("failed to open the UTXO store", err)
		}

		defer func() { _ = store.Close(ctx) }()

		return prepareLaneSchema(ctx, store, out)
	}
}

// prepareLaneSchema installs store's lane columns, or reports that it has none to install.
func prepareLaneSchema(ctx context.Context, store utxostore.Store, out io.Writer) error {
	preparer, ok := utxostore.As[utxostore.LaneSchemaPreparer](store)
	if !ok {
		_, _ = fmt.Fprintln(out, "This UTXO store has no lane schema to install.")
		return nil
	}

	if err := preparer.PrepareLaneSchema(ctx); err != nil {
		return errors.NewStorageError("failed to install the lane schema", err)
	}

	// Where the store can list its lane columns, confirm every one is there before saying so.
	if checker, ok := utxostore.As[utxostore.LaneSchemaChecker](store); ok {
		installed, err := checker.LaneSchemaInstalled(ctx)
		if err != nil {
			return errors.NewStorageError("failed to check the lane schema", err)
		}

		if !installed {
			return errors.NewStorageError("the lane schema install returned without error but a lane column is still missing")
		}
	}

	_, _ = fmt.Fprintln(out, "Lane schema installed. Start every teranode process of the node again so each sees it.")

	return nil
}
