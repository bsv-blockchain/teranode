package aerospike_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob/memory"
	teranode_aerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

func TestSpendAndCreateMulti(t *testing.T) {
	t.Parallel()

	// Both write paths above the checkpoint: one dependency level at a time, and netted
	// (utxostore_nettedListWrite). Within each, every case runs in parallel with a store of its own.
	for _, netted := range []bool{false, true} {
		t.Run(fmt.Sprintf("netted %v", netted), func(t *testing.T) {
			t.Parallel()

			newStore := func(t *testing.T) *teranode_aerospike.Store {
				t.Parallel()

				return newMultiStore(t, netted, settings.LaneMigrationOff)
			}

			t.Run("matches a loop of SpendAndCreate", func(t *testing.T) { tests.SpendAndCreateMultiMatchesLoop(t, newStore(t)) })
			t.Run("a spend fails partway", func(t *testing.T) { tests.SpendAndCreateMultiSpendFailsPartway(t, newStore(t)) })
			t.Run("a parent in the list exists", func(t *testing.T) { tests.SpendAndCreateMultiParentExists(t, newStore(t)) })
			t.Run("a refusal writes nothing", func(t *testing.T) { tests.SpendAndCreateMultiRefusalWritesNothing(t, newStore(t)) })
			t.Run("repeat at every cut point", func(t *testing.T) { tests.SpendAndCreateMultiRepeatAtCutPoints(t, newStore(t)) })
			t.Run("refusals write nothing", func(t *testing.T) { tests.SpendAndCreateMultiRefusals(t, newStore(t)) })
			t.Run("an empty list", func(t *testing.T) { tests.SpendAndCreateMultiEmptyList(t, newStore(t)) })
			t.Run("levels parallel and ordered", func(t *testing.T) { tests.SpendAndCreateMultiLevelsParallelAndOrdered(t, newStore(t)) })
			t.Run("concurrency bound", func(t *testing.T) { tests.SpendAndCreateMultiConcurrencyBound(t, newStore(t)) })
			t.Run("result mapping", func(t *testing.T) { tests.SpendAndCreateMultiResultMapping(t, newStore(t)) })
			t.Run("options pass through", func(t *testing.T) { tests.SpendAndCreateMultiOptionsPassThrough(t, newStore(t)) })
			t.Run("subtree indexes", func(t *testing.T) { tests.SpendAndCreateMultiSubtreeIdxs(t, newStore(t)) })
			t.Run("cancelled between levels", func(t *testing.T) { tests.SpendAndCreateMultiCancelledBetweenLevels(t, newStore(t)) })
			t.Run("parents deduplicated", func(t *testing.T) { tests.SpendAndCreateMultiParentsDeduplicated(t, newStore(t)) })
			t.Run("below checkpoint matches a loop", func(t *testing.T) { tests.SpendAndCreateMultiBelowCheckpointMatchesLoop(t, newStore(t)) })
			t.Run("below checkpoint two waves", func(t *testing.T) { tests.SpendAndCreateMultiBelowCheckpointTwoWaves(t, newStore(t)) })
			t.Run("below checkpoint create fails", func(t *testing.T) { tests.SpendAndCreateMultiBelowCheckpointCreateFails(t, newStore(t)) })
			t.Run("below checkpoint existing respent", func(t *testing.T) { tests.SpendAndCreateMultiBelowCheckpointExistingRespent(t, newStore(t)) })
			t.Run("below checkpoint missing parent", func(t *testing.T) { tests.SpendAndCreateMultiBelowCheckpointMissingParent(t, newStore(t)) })
			t.Run("below checkpoint existing parent pruned", func(t *testing.T) { tests.SpendAndCreateMultiBelowCheckpointExistingParentPruned(t, newStore(t)) })
			t.Run("below checkpoint second wave missing parent", func(t *testing.T) { tests.SpendAndCreateMultiBelowCheckpointSecondWaveMissingParent(t, newStore(t)) })
			t.Run("below checkpoint cancel mid-call", func(t *testing.T) { tests.SpendAndCreateMultiBelowCheckpointCancelMidCall(t, newStore(t)) })
			t.Run("below checkpoint rollback outlives deadline", func(t *testing.T) { tests.SpendAndCreateMultiBelowCheckpointRollbackOutlivesDeadline(t, newStore(t)) })
		})
	}

	// The netted write at lanes, where nothing marks a record mined: a list that stops leaves no record
	// it reports created still creating, and its repeat, as a block's retry makes, finishes every one.
	t.Run("netted at lanes", func(t *testing.T) {
		t.Parallel()

		newStore := func(t *testing.T) *teranode_aerospike.Store {
			t.Parallel()

			return newMultiStore(t, true, settings.LaneMigrationLanes)
		}

		t.Run("matches a loop of SpendAndCreate", func(t *testing.T) { tests.SpendAndCreateMultiMatchesLoop(t, newStore(t)) })
		t.Run("a spend fails partway", func(t *testing.T) { tests.SpendAndCreateMultiSpendFailsPartway(t, newStore(t)) })
		t.Run("a parent in the list exists", func(t *testing.T) { tests.SpendAndCreateMultiParentExists(t, newStore(t)) })
		t.Run("repeat at every cut point", func(t *testing.T) { tests.SpendAndCreateMultiRepeatAtCutPoints(t, newStore(t)) })
		t.Run("cancelled between levels", func(t *testing.T) { tests.SpendAndCreateMultiCancelledBetweenLevels(t, newStore(t)) })
	})
}

// newMultiStore is a store for one case: the netted cases write the same transactions, so they get a
// set of their own, and at lanes every create takes a lane position.
func newMultiStore(t *testing.T, netted bool, step settings.LaneMigration) *teranode_aerospike.Store {
	t.Helper()

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.NettedListWrite = netted
	tSettings.UtxoStore.LaneMigration = step
	logger := ulogger.NewErrorTestLogger(t)

	_, store, ctx, deferFn, aeroURL := initAerospikeWithURL(t, tSettings, logger, nil)
	t.Cleanup(deferFn)

	if !netted {
		return store
	}

	onSet := *aeroURL
	query := onSet.Query()
	query.Set("set", aerospikeSet+"_netted_"+string(step))
	onSet.RawQuery = query.Encode()

	netStore, err := teranode_aerospike.New(ctx, logger, tSettings, &onSet)
	require.NoError(t, err)
	netStore.SetExternalStore(memory.New())
	netStore.LeaveSharedClientOpenOnClose()
	t.Cleanup(netStore.StopConflictingIndexSelfTest)

	if step.Stamps() {
		netStore.SetLanePositionSource(&multiLanePositions{})
	}

	return netStore
}

// multiLanePositions hands out the positions of one lane in order, without end.
type multiLanePositions struct {
	next atomic.Uint64
}

func (p *multiLanePositions) Next(context.Context) (uint64, error) {
	return lane.Pack(9, p.next.Add(1)), nil
}
