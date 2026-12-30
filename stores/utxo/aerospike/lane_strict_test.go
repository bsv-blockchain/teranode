package aerospike_test

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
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

	t.Run("a below-checkpoint list's root reads its parents once, in both orders", func(t *testing.T) {
		batch := tSettings.UtxoStore.UtxoBatchSize

		for i, createFirst := range []bool{false, true} {
			t.Run(fmt.Sprintf("create-first %v", createFirst), func(t *testing.T) {
				tSettings.UtxoStore.UseCreateFirstOrder = createFirst
				t.Cleanup(func() { tSettings.UtxoStore.UseCreateFirstOrder = false })

				parent := laneParent(t, 34+uint32(i), batch+2) //nolint:gosec // two orders
				_, err := store.Create(ctx, parent, 100)
				require.NoError(t, err)

				position := lane.Pack(6, 7_400+uint64(i)) //nolint:gosec // two orders
				master, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(parent.TxIDChainHash(), 0))
				require.NoError(t, err)
				require.NoError(t, client.PutBins(nil, master, aerospike.NewBin(fields.LanePosition.String(), lane.ToSigned(position))))

				store.SetLanePositionSource(tests.NewScriptedLanePositions(lane.Pack(6, 7_410+uint64(i)*2), lane.Pack(6, 7_411+uint64(i)*2))) //nolint:gosec // two orders
				t.Cleanup(func() { store.SetLanePositionSource(nil) })

				tSettings.UtxoStore.SetLaneConversionFinished(true)
				t.Cleanup(func() { tSettings.UtxoStore.SetLaneConversionFinished(false) })

				// Two roots, each spending an output on the page record, which holds no position.
				roots := []*bt.Tx{
					laneChild(t, parent, uint32(batch)),   //nolint:gosec // a small test batch size
					laneChild(t, parent, uint32(batch+1)), //nolint:gosec // a small test batch size
				}

				var reads atomic.Int32

				store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
					for _, record := range records {
						read, ok := record.(*aerospike.BatchRead)
						if ok && bytes.Equal(read.Key.Digest(), master.Digest()) && slices.Contains(read.BinNames, fields.LanePosition.String()) {
							reads.Add(1)
						}
					}

					return client.BatchOperate(policy, records)
				})
				t.Cleanup(func() { store.SetBatchOperateFn(nil) })

				results, err := store.SpendAndCreateMulti(ctx, roots, 101, utxo.WithBelowCheckpoint(), utxo.WithIgnoreLocked(true))
				require.NoError(t, err)

				store.SetBatchOperateFn(nil)

				require.Equal(t, int32(1), reads.Load())

				for k, r := range results {
					require.NoError(t, r.Err, "transaction %d", k)

					copied, ok := recordBin(t, client, store, roots[k], 0, fields.ParentLanePositions)
					require.True(t, ok)
					require.Equal(t, []interface{}{int(lane.ToSigned(position))}, copied)
				}
			})
		}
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

// At lanes a spend-first create whose list of its parents' positions cannot be built writes no
// record and keeps its spends. A repeat completes it, and a failed repeat of the finished
// transaction leaves its inputs spent.
func TestLaneStrictSpendFirstWritesNoRecordWithoutAParentList(t *testing.T) {
	ctx := context.Background()
	store := newMultiStore(t, true, settings.LaneMigrationLanes)
	client := store.GetClient()

	stored := lane.Pack(2, 101)
	parent := storedParent(t, client, store, 0x7b00, stored, 130)
	// The output is on a page record that holds no position, so the parent is read for it.
	child := childSpending(t, 1, []*bt.Tx{parent}, []uint32{129})
	// As a list carries it: a position its parent does not hold.
	opts := []utxo.CreateOption{utxo.WithProposedLanePosition(lane.Pack(3, 1)), utxo.WithProposedParentLanePositions([]uint64{lane.Pack(3, 2)})}

	master := masterRecordKey(t, store, parent.TxIDChainHash())

	var failing atomic.Bool

	failing.Store(true)
	store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
		send := make([]aerospike.BatchRecordIfc, 0, len(records))

		for _, record := range records {
			read, ok := record.(*aerospike.BatchRead)
			if ok && failing.Load() && bytes.Equal(read.Key.Digest(), master.Digest()) && slices.Contains(read.BinNames, fields.LanePosition.String()) {
				read.Err = aerospike.ErrTimeout

				continue
			}

			send = append(send, record)
		}

		if len(send) == 0 {
			return nil
		}

		return client.BatchOperate(policy, send)
	})

	_, _, err := store.SpendAndCreate(ctx, child, 101, opts...)
	require.ErrorIs(t, err, errors.ErrStorageError)

	exists, existsErr := client.Exists(nil, masterRecordKey(t, store, child.TxIDChainHash()))
	require.NoError(t, existsErr)
	require.False(t, exists, "no record")

	hash, err := util.UTXOHashFromOutput(parent.TxIDChainHash(), parent.Outputs[129], 129)
	require.NoError(t, err)

	spent, err := store.GetSpend(ctx, &utxo.Spend{TxID: parent.TxIDChainHash(), Vout: 129, UTXOHash: hash})
	require.NoError(t, err)
	require.NotNil(t, spent.SpendingData, "the spend is kept for the repeat")

	failing.Store(false)

	_, _, err = store.SpendAndCreate(ctx, child, 101, opts...)
	require.NoError(t, err)
	require.Equal(t, signedPositions([]uint64{stored}), listCopy(t, client, store, child))

	failing.Store(true)

	_, _, err = store.SpendAndCreate(ctx, child, 101, opts...)
	require.ErrorIs(t, err, errors.ErrStorageError)

	spent, err = store.GetSpend(ctx, &utxo.Spend{TxID: parent.TxIDChainHash(), Vout: 129, UTXOHash: hash})
	require.NoError(t, err)
	require.NotNil(t, spent.SpendingData, "the finished transaction's spend is still in place")
}
