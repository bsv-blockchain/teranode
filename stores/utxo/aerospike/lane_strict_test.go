package aerospike_test

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	teranodeaerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/stretchr/testify/require"
)

// Under strict lane input the store reads a spend's parents before it spends and refuses one that
// holds no lane position. An output on a page record that holds no copy of its master's position is
// answered from the master, so the child still gets its copy.
func TestLaneStrictRefusesAParentWithoutAPosition(t *testing.T) {
	ctx := context.Background()
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	client, store, _, deferFn := initAerospike(t, tSettings, ulogger.NewErrorTestLogger(t))
	t.Cleanup(deferFn)

	tests.LaneStrictRefusesAParentWithoutAPosition(t, store, tSettings.UtxoStore.SetLaneConversionFinished)

	t.Run("an output on a page record without the master's position", func(t *testing.T) {
		batch := tSettings.UtxoStore.UtxoBatchSize
		parent := laneParent(t, 31, batch+3)
		_, err := store.Create(ctx, parent, 100)
		require.NoError(t, err)

		// The master gains a position the page record never copied, as a conversion that stamps
		// only master records leaves it.
		position := lane.Pack(6, 7_100)
		key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(parent.TxIDChainHash(), 0))
		require.NoError(t, err)
		require.NoError(t, client.PutBins(nil, key, aerospike.NewBin(fields.LanePosition.String(), lane.ToSigned(position))))

		_, onPage := recordBin(t, client, store, parent, 1, fields.LanePosition)
		require.False(t, onPage, "the page record holds no position")

		tSettings.UtxoStore.SetLaneConversionFinished(true)
		t.Cleanup(func() { tSettings.UtxoStore.SetLaneConversionFinished(false) })

		child := laneChild(t, parent, uint32(batch+1)) //nolint:gosec // a small test batch size
		_, spends, err := store.SpendAndCreate(ctx, child, 101, utxo.WithLanePosition(lane.Pack(6, 7_101)))
		require.NoError(t, err)
		require.Len(t, spends, 1)
		require.Equal(t, position, spends[0].ParentLanePosition, "answered from the master record")

		copied, ok := recordBin(t, client, store, child, 0, fields.ParentLanePositions)
		require.True(t, ok, "the child holds its copy of the parent's position")
		require.Equal(t, []interface{}{int(lane.ToSigned(position))}, copied)

		// The same in a below-checkpoint list, which reads the parents once for every call: a child
		// of the list's parent and of the page record gets its copy from that read.
		listChild := laneChild(t, parent, uint32(batch)) //nolint:gosec // a small test batch size
		grandchild := laneChild(t, listChild, 0)
		grandchild.Inputs = append(grandchild.Inputs, laneChild(t, parent, uint32(batch+2)).Inputs[0]) //nolint:gosec // a small test batch size

		listPositions := []uint64{lane.Pack(6, 7_102), lane.Pack(6, 7_103)}
		store.SetLanePositionSource(tests.NewScriptedLanePositions(listPositions...))
		t.Cleanup(func() { store.SetLanePositionSource(nil) })

		results, err := store.SpendAndCreateMulti(ctx, []*bt.Tx{listChild, grandchild}, 101, utxo.WithBelowCheckpoint(), utxo.WithIgnoreLocked(true))
		require.NoError(t, err)

		for i, r := range results {
			require.NoError(t, r.Err, "transaction %d", i)
		}

		listCopy, ok := recordBin(t, client, store, listChild, 0, fields.ParentLanePositions)
		require.True(t, ok, "the list's child holds its copy")
		require.Equal(t, []interface{}{int(lane.ToSigned(position))}, listCopy)

		grandCopy, ok := recordBin(t, client, store, grandchild, 0, fields.ParentLanePositions)
		require.True(t, ok, "a child of the list's own transaction and of the page record holds its copy")
		require.Equal(t, []interface{}{int(lane.ToSigned(listPositions[0])), int(lane.ToSigned(position))}, grandCopy)
	})

	t.Run("a below-checkpoint list keeps a refused child's descendant's lane refusal", func(t *testing.T) {
		parent := laneParent(t, 33, 2)
		_, err := store.Create(ctx, parent, 100)
		require.NoError(t, err)

		store.SetLanePositionSource(tests.NewScriptedLanePositions(lane.Pack(6, 7_301), lane.Pack(6, 7_302)))
		t.Cleanup(func() { store.SetLanePositionSource(nil) })

		tSettings.UtxoStore.SetLaneConversionFinished(true)
		t.Cleanup(func() { tSettings.UtxoStore.SetLaneConversionFinished(false) })

		child := laneChild(t, parent, 0)
		grandchild := laneChild(t, child, 0)

		results, err := store.SpendAndCreateMulti(ctx, []*bt.Tx{child, grandchild}, 101, utxo.WithBelowCheckpoint(), utxo.WithIgnoreLocked(true))
		require.NoError(t, err)
		require.Equal(t, utxo.MultiTxFailed, results[0].Status)
		require.True(t, utxo.IsLaneParentMissing(results[0].Err), "%v", results[0].Err)
		require.Equal(t, utxo.MultiTxParentFailed, results[1].Status)
		require.True(t, utxo.IsLaneParentMissing(results[1].Err), "the descendant keeps the refusal: %v", results[1].Err)
	})

	t.Run("a retried list whose stored parent's page record lacks the master's position", func(t *testing.T) {
		batch := tSettings.UtxoStore.UtxoBatchSize

		// An earlier attempt of the list stored the parent; its master holds a position its page
		// record never copied.
		parent := laneParent(t, 32, batch+2)
		_, err := store.Create(ctx, parent, 100)
		require.NoError(t, err)

		position := lane.Pack(6, 7_200)
		key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(parent.TxIDChainHash(), 0))
		require.NoError(t, err)
		require.NoError(t, client.PutBins(nil, key, aerospike.NewBin(fields.LanePosition.String(), lane.ToSigned(position))))

		store.SetLanePositionSource(tests.NewScriptedLanePositions(lane.Pack(6, 7_201), lane.Pack(6, 7_202)))
		t.Cleanup(func() { store.SetLanePositionSource(nil) })

		tSettings.UtxoStore.SetLaneConversionFinished(true)
		t.Cleanup(func() { tSettings.UtxoStore.SetLaneConversionFinished(false) })

		child := laneChild(t, parent, uint32(batch+1)) //nolint:gosec // a small test batch size

		results, err := store.SpendAndCreateMulti(ctx, []*bt.Tx{parent, child}, 101, utxo.WithBelowCheckpoint(), utxo.WithIgnoreLocked(true))
		require.NoError(t, err)
		require.Equal(t, utxo.MultiTxExisted, results[0].Status)
		require.Equal(t, utxo.MultiTxCreated, results[1].Status, "%v", results[1].Err)

		copied, ok := recordBin(t, client, store, child, 0, fields.ParentLanePositions)
		require.True(t, ok, "the child holds a copy of the position the stored parent holds")
		require.Equal(t, []interface{}{int(lane.ToSigned(position))}, copied)
	})
}

// failingRepairStore fails the first repairs of a list's parent lane copies without sending them, as
// a timeout would, and counts every repair.
type failingRepairStore struct {
	*teranodeaerospike.Store
	failures int
	calls    int
}

func (s *failingRepairStore) RepairParentLanePositions(ctx context.Context, txids []chainhash.Hash, own []uint64, parents, held [][]uint64) error {
	s.calls++

	if s.failures > 0 {
		s.failures--
		return errors.NewStorageError("injected repair timeout")
	}

	return s.Store.RepairParentLanePositions(ctx, txids, own, parents, held)
}

// At lanes block validation's parent check reads a chained child's copy of its parents' positions, so
// a below-checkpoint list whose repair of the copy fails returns an error, and running it again writes
// the copy. At off nothing is repaired, and at shadow a failed repair is dropped as before.
func TestBelowCheckpointListFailsWhenItsCopyRepairFailsAtLanes(t *testing.T) {
	ctx := context.Background()
	tSettings := test.CreateBaseTestSettings(t)

	client, store, _, deferFn := initAerospike(t, tSettings, ulogger.NewErrorTestLogger(t))
	t.Cleanup(deferFn)

	for k, tc := range []struct {
		step    settings.LaneMigration
		wantErr bool
		calls   int
	}{
		{step: settings.LaneMigrationOff},
		{step: settings.LaneMigrationShadow, calls: 1},
		{step: settings.LaneMigrationLanes, wantErr: true, calls: 1},
	} {
		t.Run(string(tc.step), func(t *testing.T) {
			tSettings.UtxoStore.LaneMigration = tc.step
			t.Cleanup(func() { tSettings.UtxoStore.LaneMigration = settings.LaneMigrationOff })

			// At off the daemon wires no lane position source, so the store takes no positions.
			base := uint32(9_000 + 100*k) //nolint:gosec // a small test index
			if tc.step != settings.LaneMigrationOff {
				positions := make([]uint64, 8)
				for p := range positions {
					positions[p] = lane.Pack(203, uint64(base)+uint64(p)) //nolint:gosec // a small test index
				}

				store.SetLanePositionSource(tests.NewScriptedLanePositions(positions...))
				t.Cleanup(func() { store.SetLanePositionSource(nil) })
			}

			grandparent := laneParent(t, 80+uint32(k), 1) //nolint:gosec // a small test index
			_, _, err := store.SpendAndCreate(ctx, grandparent, 100, utxo.WithCreateOnly())
			require.NoError(t, err)

			parent := laneChild(t, grandparent, 0)
			require.NoError(t, parent.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 500))

			// An earlier attempt stored the parent with an older position, so the child's copy, built
			// from the position the list takes for the parent, is wrong until the repair writes it.
			older := lane.Pack(203, uint64(base+50))
			var createOpts []utxo.CreateOption
			if tc.step != settings.LaneMigrationOff {
				createOpts = append(createOpts, utxo.WithLanePosition(older))
			}

			_, err = store.Create(ctx, parent, 100, createOpts...)
			require.NoError(t, err)

			child := laneChild(t, parent, 1)
			failing := &failingRepairStore{Store: store, failures: 1}

			results, err := utxo.DefaultSpendAndCreateMulti(ctx, failing, utxo.UniformSpendAndCreateMultiWidths(2), []*bt.Tx{parent, child}, 101,
				utxo.WithBelowCheckpoint(), utxo.WithIgnoreLocked(true))
			require.Len(t, results, 2)
			require.Equal(t, utxo.MultiTxExisted, results[0].Status, "%v", results[0].Err)
			require.Equal(t, utxo.MultiTxCreated, results[1].Status, "%v", results[1].Err)
			require.Equal(t, tc.calls, failing.calls)

			if !tc.wantErr {
				require.NoError(t, err)
				return
			}

			require.ErrorIs(t, err, errors.ErrStorageError)

			copied, ok := recordBin(t, client, store, child, 0, fields.ParentLanePositions)
			require.True(t, ok)
			require.NotEqual(t, []interface{}{int(lane.ToSigned(older))}, copied, "the failed repair left the wrong copy")

			// The caller runs the list again: the child is stored, its spends answer the parent's
			// real position, and the copy is written.
			results, err = utxo.DefaultSpendAndCreateMulti(ctx, failing, utxo.UniformSpendAndCreateMultiWidths(2), []*bt.Tx{parent, child}, 101,
				utxo.WithBelowCheckpoint(), utxo.WithIgnoreLocked(true))
			require.NoError(t, err)
			require.Equal(t, utxo.MultiTxExisted, results[1].Status, "%v", results[1].Err)

			copied, ok = recordBin(t, client, store, child, 0, fields.ParentLanePositions)
			require.True(t, ok)
			require.Equal(t, []interface{}{int(lane.ToSigned(older))}, copied, "repaired to the parent's real position")

			// A copy that does not decode cannot be checked or fenced on, so the list fails again.
			key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(child.TxIDChainHash(), 0))
			require.NoError(t, err)
			require.NoError(t, client.PutBins(nil, key, aerospike.NewBin(fields.ParentLanePositions.String(), "not a list")))

			_, err = utxo.DefaultSpendAndCreateMulti(ctx, failing, utxo.UniformSpendAndCreateMultiWidths(2), []*bt.Tx{parent, child}, 101,
				utxo.WithBelowCheckpoint(), utxo.WithIgnoreLocked(true))
			require.ErrorIs(t, err, errors.ErrStorageError)
		})
	}
}
