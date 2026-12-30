package aerospike_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	teranodeaerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	aeropruner "github.com/bsv-blockchain/teranode/stores/utxo/aerospike/pruner"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// TestLanePositionContract runs the shared lane position contract on a real
// Aerospike.
func TestLanePositionContract(t *testing.T) {
	// Not parallel: its burns and returns cases read the process-wide lane position counters,
	// which other tests' creates and spends add to.
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	client, store, _, deferFn := initAerospike(t, tSettings, logger)
	t.Cleanup(deferFn)

	tests.LanePositionContract(t, store)
	t.Run("parent positions", func(t *testing.T) { tests.ParentLanePositionsRead(t, store, nil) })
	t.Run("a reversed conflict", func(t *testing.T) {
		tests.LaneReverseConflictRecordsSpenderPosition(t, store, func(t *testing.T, parent *bt.Tx, vout uint32) uint64 {
			v, ok := recordBin(t, client, store, parent, 0, fields.SpendingLanePositions)
			require.True(t, ok)

			return slotLanes(t, v)[vout]
		})
	})
	t.Run("returned by spend and create", func(t *testing.T) { tests.LanePositionReturnedBySpendAndCreate(t, store) })
	t.Run("burns", func(t *testing.T) { tests.LanePositionBurns(t, store, "aerospike") })
	t.Run("returned by the mined write", func(t *testing.T) {
		if store.UsesNativeOps() {
			t.Skip("the native route answers lanePos once the fork server's C module ships it; TestAnswerMinedLanePosition covers its replies")
		}

		tests.LanePositionReturnedByMinedWrite(t, store, utxo.MinedLaneRouteLua)
	})

	// A KEY_EXISTS can be the create's own retried write, so no refusal goes back, and a refused
	// spend may have left its position in a parent's slot, so that one stays burned too.
	t.Run("returns", func(t *testing.T) { tests.LanePositionReturns(t, store, "aerospike", tests.LaneReturnRules{}, nil) })
}

// TestLanePositionInUnminedIterator: block assembly's reload reads each unmined transaction's own
// lane position from a real Aerospike at shadow, through the raw query, and none at off, where the
// query names the bins it always did.
func TestLanePositionInUnminedIterator(t *testing.T) {
	for _, tc := range []struct {
		name   string
		shadow bool
	}{{"shadow", true}, {"off", false}} {
		t.Run(tc.name, func(t *testing.T) {
			logger := ulogger.NewErrorTestLogger(t)
			tSettings := test.CreateBaseTestSettings(t)

			if tc.shadow {
				tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
			}

			// A server of its own: the unmined iterator scans the whole set, and both subtests
			// create the same transactions.
			_, store, _, deferFn := initAerospikeOwnServer(t, tSettings, logger)
			t.Cleanup(deferFn)

			tests.LanePositionInUnminedIterator(t, store, tc.shadow)
		})
	}
}

// TestLanePositionBin checks what the contract cannot see: the raw bin, on the
// master record only, for the paths that store a transaction outside the
// record.
func TestLanePositionBin(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	client, store, _, deferFn := initAerospike(t, tSettings, logger)
	t.Cleanup(deferFn)

	rawBin := func(t *testing.T, tx *bt.Tx, recordIdx uint32) (interface{}, bool) {
		t.Helper()

		keySource := uaerospike.CalculateKeySourceInternal(tx.TxIDChainHash(), recordIdx)
		key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), keySource)
		require.NoError(t, err)

		rec, err := client.Get(util.GetAerospikeReadPolicy(tSettings), key)
		require.NoError(t, err)
		require.NotNil(t, rec)

		v, ok := rec.Bins[fields.LanePosition.String()]

		return v, ok
	}

	// A lane 200 position is negative as an int64, so this also pins the
	// bit-for-bit encoding in the stored bin.
	position := lane.Pack(200, 12345)

	t.Run("a transaction over the in-record size limit goes external and keeps the bin", func(t *testing.T) {

		// The test batch size is small, so reach the size limit with a few large
		// scripts rather than many outputs.
		tx := createTransactionWithOutputs(1)
		for range 3 {
			tx.Outputs = append(tx.Outputs, &bt.Output{
				Satoshis:      0,
				LockingScript: bscript.NewFromBytes(append([]byte{0x00, 0x6a, 0x4d, 0x00, 0x30}, make([]byte, 0x3000)...)),
			})
		}

		require.Greater(t, len(tx.ExtendedBytes()), teranodeaerospike.MaxTxSizeInStoreInBytes, "pre-condition: the tx must be too big to store in the record")
		require.Less(t, len(tx.Outputs), tSettings.UtxoStore.UtxoBatchSize, "pre-condition: the tx must fit one record's outputs")

		_, err := store.Create(ctx, tx, 100, utxo.WithLanePosition(position))
		require.NoError(t, err)

		v, ok := rawBin(t, tx, 0)
		require.True(t, ok, "the master record must carry the lane position bin")
		require.Equal(t, int(lane.ToSigned(position)), v)

		got, err := store.Get(ctx, tx.TxIDChainHash(), fields.LanePosition)
		require.NoError(t, err)
		require.Equal(t, position, got.LanePosition)
	})

	t.Run("a transaction split across records writes the same position on every record", func(t *testing.T) {

		tx := createTransactionWithOutputs(tSettings.UtxoStore.UtxoBatchSize + 1)

		_, err := store.Create(ctx, tx, 100, utxo.WithLanePosition(position))
		require.NoError(t, err)

		v, ok := rawBin(t, tx, 0)
		require.True(t, ok, "the master record must carry the lane position bin")
		require.Equal(t, int(lane.ToSigned(position)), v)

		v, ok = rawBin(t, tx, 1)
		require.True(t, ok, "a page record carries its transaction's position, so a spend of its outputs can answer it")
		require.Equal(t, int(lane.ToSigned(position)), v)

		got, err := store.Get(ctx, tx.TxIDChainHash(), fields.LanePosition)
		require.NoError(t, err)
		require.Equal(t, position, got.LanePosition)
	})

	// A create that failed part way leaves its records for the next attempt, which takes a fresh
	// position. A page must never hold a position other than its master's.
	recordKey := func(t *testing.T, tx *bt.Tx, recordIdx uint32) *aerospike.Key {
		t.Helper()

		key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(tx.TxIDChainHash(), recordIdx))
		require.NoError(t, err)

		return key
	}

	retryPosition := lane.Pack(200, 54321)

	t.Run("a retry that finds the master stored gives the page it writes the master's position", func(t *testing.T) {
		tx := createTransactionWithOutputs(tSettings.UtxoStore.UtxoBatchSize + 1)

		_, err := store.Create(ctx, tx, 100, utxo.WithLanePosition(position))
		require.NoError(t, err)

		_, err = client.Delete(nil, recordKey(t, tx, 1))
		require.NoError(t, err)

		_, err = store.Create(ctx, tx, 100, utxo.WithLanePosition(retryPosition))
		require.ErrorIs(t, err, errors.ErrTxExists)

		v, ok := rawBin(t, tx, 0)
		require.True(t, ok)
		require.Equal(t, int(lane.ToSigned(position)), v, "the master keeps the first attempt's position")

		v, ok = rawBin(t, tx, 1)
		require.True(t, ok)
		require.Equal(t, int(lane.ToSigned(position)), v, "the page takes the position the master holds, not the retry's")
	})

	t.Run("a retry that writes the master gives a page an earlier attempt left its position", func(t *testing.T) {
		tx := createTransactionWithOutputs(tSettings.UtxoStore.UtxoBatchSize + 1)

		_, err := store.Create(ctx, tx, 100, utxo.WithLanePosition(position))
		require.NoError(t, err)

		// The earlier attempt wrote the page and failed on the master, so the page is still creating.
		_, err = client.Delete(nil, recordKey(t, tx, 0))
		require.NoError(t, err)
		require.NoError(t, client.PutBins(nil, recordKey(t, tx, 1), aerospike.NewBin(fields.Creating.String(), true)))

		_, err = store.Create(ctx, tx, 100, utxo.WithLanePosition(retryPosition))
		require.NoError(t, err)

		for _, recordIdx := range []uint32{0, 1} {
			v, ok := rawBin(t, tx, recordIdx)
			require.True(t, ok)
			require.Equal(t, int(lane.ToSigned(retryPosition)), v, "record %d holds the master's position", recordIdx)
		}
	})

	// The size limits above are the store's own. This is the server's: a record under them that
	// the namespace still refuses is rebuilt as external by a separate call, which must pass the
	// lane position again. No configuration in the repo makes the server refuse one, so the batch
	// answers RECORD_TOO_BIG once and the rebuild then runs against the real server.
	t.Run("a record the server refuses as too big keeps the bin when it is rebuilt", func(t *testing.T) {

		tx := createTransactionWithOutputs(3)

		var refused atomic.Bool

		store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			if !refused.Swap(true) {
				for _, record := range records {
					record.BatchRec().Err = &aerospike.AerospikeError{ResultCode: types.RECORD_TOO_BIG}
				}

				return nil
			}

			return client.BatchOperate(policy, records)
		})
		t.Cleanup(func() { store.SetBatchOperateFn(nil) })

		_, err := store.Create(ctx, tx, 100, utxo.WithLanePosition(position))
		require.NoError(t, err)
		require.True(t, refused.Load(), "the create went through the refusal")

		v, ok := rawBin(t, tx, 0)
		require.True(t, ok, "the rebuilt master record must carry the lane position bin")
		require.Equal(t, int(lane.ToSigned(position)), v)

		got, err := store.Get(ctx, tx.TxIDChainHash(), fields.LanePosition)
		require.NoError(t, err)
		require.Equal(t, position, got.LanePosition)
	})

	t.Run("a create without the option writes no bin", func(t *testing.T) {

		for name, tx := range map[string]*bt.Tx{
			"small":    createTransactionWithOutputs(3),
			"external": createTransactionWithOutputs(tSettings.UtxoStore.UtxoBatchSize + 1),
		} {
			_, err := store.Create(ctx, tx, 100)
			require.NoError(t, err, name)

			_, ok := rawBin(t, tx, 0)
			require.False(t, ok, "%s: no lane position must mean no bin at all", name)

			got, err := store.Get(ctx, tx.TxIDChainHash(), fields.LanePosition)
			require.NoError(t, err, name)
			require.Equal(t, lane.None, got.LanePosition, name)
		}
	})
}

// TestLanePositionCreateConflictingWithNoPositionLeavesParentsAlone pins that Create takes its
// position before it writes a conflicting transaction's note onto the parents. A conflicting create
// that cannot get a position must fail with the parents untouched, or they would name a child that
// was never written. SpendAndCreate takes its position before it calls Create, so only a direct
// Create reaches this order.
func TestLanePositionCreateConflictingWithNoPositionLeavesParentsAlone(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	_, store, _, deferFn := initAerospike(t, tSettings, logger)
	t.Cleanup(deferFn)

	parent := createTransactionWithOutputs(1)
	_, err := store.Create(ctx, parent, 1)
	require.NoError(t, err)

	child := &bt.Tx{}
	require.NoError(t, child.From(parent.TxID(), 0, parent.Outputs[0].LockingScript.String(), parent.Outputs[0].Satoshis))
	require.NoError(t, child.AddP2PKHOutputFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 500))

	source := tests.NewScriptedLanePositions()
	store.SetLanePositionSource(source)
	t.Cleanup(func() { store.SetLanePositionSource(nil) })

	_, err = store.Create(ctx, child, 2, utxo.WithConflicting(true))
	require.ErrorIs(t, err, errors.ErrServiceUnavailable)
	require.Equal(t, 1, source.Calls(), "the create asked for a position")

	got, err := store.Get(ctx, parent.TxIDChainHash(), fields.ConflictingChildren)
	require.NoError(t, err)
	require.Empty(t, got.ConflictingChildren, "a create with no position wrote a conflict note onto its parent")
}

// laneParent is a parent with n outputs, distinct by seed.
func laneParent(t *testing.T, seed uint32, n int) *bt.Tx {
	t.Helper()

	tx := uniqueTx(bt.NewTx())
	require.NoError(t, tx.From("00000000000000000000000000000000000000000000000000000000000000aa", seed,
		"76a914000000000000000000000000000000000000000088ac", 1_000_000))

	for range n {
		require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1_000))
	}

	return tx
}

// laneCoinbase is a coinbase, distinct from every other test transaction.
func laneCoinbase(t *testing.T) *bt.Tx {
	t.Helper()

	in := &bt.Input{PreviousTxOutIndex: 0xffffffff, SequenceNumber: 0xffffffff, UnlockingScript: bscript.NewFromBytes([]byte{0x04, 0xff, 0xff, 0x00, 0x1d})}
	require.NoError(t, in.PreviousTxIDAdd(&chainhash.Hash{}))

	tx := uniqueTx(bt.NewTx())
	tx.Inputs = []*bt.Input{in}
	require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 5_000))
	require.True(t, tx.IsCoinbase())

	return tx
}

// laneChild spends the named outputs of parent.
func laneChild(t *testing.T, parent *bt.Tx, vouts ...uint32) *bt.Tx {
	t.Helper()

	child := bt.NewTx()

	for _, vout := range vouts {
		require.NoError(t, child.FromUTXOs(&bt.UTXO{
			TxIDHash:      parent.TxIDChainHash(),
			Vout:          vout,
			LockingScript: parent.Outputs[vout].LockingScript,
			Satoshis:      parent.Outputs[vout].Satoshis,
		}))
	}

	require.NoError(t, child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 500))

	return child
}

// recordBin reads one bin of the record recordIdx of tx; ok is false when the bin is absent.
func recordBin(t *testing.T, client *uaerospike.Client, store *teranodeaerospike.Store, tx *bt.Tx, recordIdx uint32,
	bin fields.FieldName) (interface{}, bool) {
	t.Helper()

	keySource := uaerospike.CalculateKeySourceInternal(tx.TxIDChainHash(), recordIdx)
	key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), keySource)
	require.NoError(t, err)

	rec, err := client.Get(nil, key)
	require.NoError(t, err)

	v, ok := rec.Bins[bin.String()]

	return v, ok
}

// slotLanes decodes the slot bin's bytes into one position per output it covers.
func slotLanes(t *testing.T, v interface{}) []uint64 {
	t.Helper()

	b, ok := v.([]byte)
	require.True(t, ok, "the slot bin is bytes, got %T", v)
	require.Zero(t, len(b)%8)

	out := make([]uint64, len(b)/8)
	for i := range out {
		out[i] = binary.LittleEndian.Uint64(b[i*8:])
	}

	return out
}

// A spend that carries the spender's lane position records it in each parent output's slot, in the
// same write (teranode.lua). A repeat by the same spender writes nothing, even into an empty slot,
// Unspend clears the position, and a spend without one writes no slot bin at all.
func TestSpendRecordsTheSpenderLanePositionInTheSlot(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	client, store, _, deferFn := initAerospike(t, tSettings, logger)
	t.Cleanup(deferFn)

	// Lane 200 sets the top bit, so the bytes must carry every bit.
	position := lane.Pack(200, 41_000)

	t.Run("fresh spends, a repeat and an unspend", func(t *testing.T) {
		parent := laneParent(t, 1, 3)
		_, err := store.Create(ctx, parent, 100)
		require.NoError(t, err)

		child := laneChild(t, parent, 0, 2)

		spends, err := store.SpendWithLanePosition(ctx, child, 101, position, utxo.IgnoreFlags{})
		require.NoError(t, err)
		require.Len(t, spends, 2)

		v, ok := recordBin(t, client, store, parent, 0, fields.SpendingLanePositions)
		require.True(t, ok, "the spend wrote the slot bin")
		require.Equal(t, []uint64{position, 0, position}, slotLanes(t, v), "grown to cover output 2, output 1 unspent")

		// The pruner's lane rule counts spenders by spentUtxos beside the slots: a freeze touches neither.
		spent, _ := recordBin(t, client, store, parent, 0, fields.SpentUtxos)
		require.Equal(t, 2, spent, "one spent output per position")

		frozen, err := utxo.GetSpends(laneChild(t, parent, 1))
		require.NoError(t, err)
		require.NoError(t, store.FreezeUTXOs(ctx, frozen, tSettings))

		spent, _ = recordBin(t, client, store, parent, 0, fields.SpentUtxos)
		require.Equal(t, 2, spent, "a frozen output is not spent")

		// The same spender again, with another position: an idempotent spend writes nothing.
		_, err = store.SpendWithLanePosition(ctx, child, 101, lane.Pack(3, 3), utxo.IgnoreFlags{})
		require.NoError(t, err)

		v, _ = recordBin(t, client, store, parent, 0, fields.SpendingLanePositions)
		require.Equal(t, []uint64{position, 0, position}, slotLanes(t, v), "a stored position never changes")

		require.NoError(t, store.Unspend(ctx, spends))

		v, _ = recordBin(t, client, store, parent, 0, fields.SpendingLanePositions)
		require.Equal(t, []uint64{0, 0, 0}, slotLanes(t, v), "Unspend clears the positions")

		spent, _ = recordBin(t, client, store, parent, 0, fields.SpentUtxos)
		require.Equal(t, 0, spent, "and takes the spends back from the count in the same write")
	})

	// A repeat cannot tell the spender's own position from one taken afresh for a retried create, so
	// it leaves an empty slot empty rather than name a position the spender may never hold.
	t.Run("a repeat leaves a slot the first spend left empty", func(t *testing.T) {
		parent := laneParent(t, 5, 2)
		_, err := store.Create(ctx, parent, 100)
		require.NoError(t, err)

		child := laneChild(t, parent, 0, 1)

		_, err = store.Spend(ctx, child, 101)
		require.NoError(t, err)

		_, ok := recordBin(t, client, store, parent, 0, fields.SpendingLanePositions)
		require.False(t, ok, "spent without a position: no slot")

		_, err = store.SpendWithLanePosition(ctx, child, 101, position, utxo.IgnoreFlags{})
		require.NoError(t, err)

		_, ok = recordBin(t, client, store, parent, 0, fields.SpendingLanePositions)
		require.False(t, ok, "the repeat wrote no position")
	})

	t.Run("a spend without a position writes no slot bin", func(t *testing.T) {
		parent := laneParent(t, 2, 2)
		_, err := store.Create(ctx, parent, 100)
		require.NoError(t, err)

		spends, err := store.Spend(ctx, laneChild(t, parent, 1), 101)
		require.NoError(t, err)

		_, ok := recordBin(t, client, store, parent, 0, fields.SpendingLanePositions)
		require.False(t, ok, "lane positions off: the record is what it always was")

		spent, _ := recordBin(t, client, store, parent, 0, fields.SpentUtxos)
		require.Equal(t, 1, spent, "a spender with no position is counted all the same")

		require.NoError(t, store.Unspend(ctx, spends))

		_, ok = recordBin(t, client, store, parent, 0, fields.SpendingLanePositions)
		require.False(t, ok)
	})

	t.Run("an output on a page record gets its slot on that record", func(t *testing.T) {
		batch := tSettings.UtxoStore.UtxoBatchSize
		parent := laneParent(t, 3, batch+2)
		_, err := store.Create(ctx, parent, 100)
		require.NoError(t, err)

		vout := uint32(batch + 1) //nolint:gosec // a small test batch size
		_, err = store.SpendWithLanePosition(ctx, laneChild(t, parent, vout), 101, position, utxo.IgnoreFlags{})
		require.NoError(t, err)

		_, ok := recordBin(t, client, store, parent, 0, fields.SpendingLanePositions)
		require.False(t, ok, "the master holds none of the spent outputs")

		v, ok := recordBin(t, client, store, parent, 1, fields.SpendingLanePositions)
		require.True(t, ok)
		require.Equal(t, []uint64{0, position}, slotLanes(t, v), "the page's second output")

		spent, _ := recordBin(t, client, store, parent, 0, fields.SpentUtxos)
		require.Equal(t, 0, spent, "the master counts only its own outputs")

		spent, _ = recordBin(t, client, store, parent, 1, fields.SpentUtxos)
		require.Equal(t, 1, spent, "the page counts its own")
	})
}

// A create names its parents' positions on the master record, and the validator's parent read
// gives back the parent's own position, at shadow only.
// Not parallel: it reads the process-wide lane counters, which parallel tests' spends also move.
func TestParentLanePositionsOnAerospike(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	client, store, _, deferFn, aeroURL := initAerospikeWithURL(t, tSettings, logger, nil)
	t.Cleanup(deferFn)

	require.True(t, store.LaneSlotPositionsRecorded(), "the server, running this build's Lua, passes the slot probe")

	parentPosition, childPosition := lane.Pack(7, 100), lane.Pack(7, 101)

	parent := laneParent(t, 4, 1)
	_, err := store.Create(ctx, parent, 100, utxo.WithLanePosition(parentPosition))
	require.NoError(t, err)

	answers, err := store.ParentOutputsForValidation(ctx, []utxo.Outpoint{{TxID: *parent.TxIDChainHash(), Vout: 0}})
	require.NoError(t, err)
	require.NoError(t, answers[0].Err)
	require.Equal(t, parentPosition, answers[0].LanePosition, "the parent read gives the parent's position")
	require.False(t, answers[0].IsCoinbase)
	require.True(t, answers[0].Unmined)

	// It also says whether the parent is unmined on the longest chain: a fork block's mine leaves it
	// unmined, and the longest-chain mark ends that.
	forked := laneParent(t, 5, 1)
	_, err = store.Create(ctx, forked, 100, utxo.WithLanePosition(lane.Pack(7, 97)))
	require.NoError(t, err)

	forkedOp := []utxo.Outpoint{{TxID: *forked.TxIDChainHash(), Vout: 0}}

	_, err = store.SetMinedMulti(ctx, []*chainhash.Hash{forked.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 101, OnLongestChain: false})
	require.NoError(t, err)

	answers, err = store.ParentOutputsForValidation(ctx, forkedOp)
	require.NoError(t, err)
	require.True(t, answers[0].Unmined, "mined only on a fork")

	require.NoError(t, store.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*forked.TxIDChainHash()}, true))

	answers, err = store.ParentOutputsForValidation(ctx, forkedOp)
	require.NoError(t, err)
	require.False(t, answers[0].Unmined, "mined on the longest chain")

	// The same read says whether the parent is a coinbase, for the lanes shadow.
	coinbase := laneCoinbase(t)
	_, err = store.Create(ctx, coinbase, 100, utxo.WithLanePosition(lane.Pack(7, 99)))
	require.NoError(t, err)

	answers, err = store.ParentOutputsForValidation(ctx, []utxo.Outpoint{{TxID: *coinbase.TxIDChainHash(), Vout: 0}})
	require.NoError(t, err)
	require.NoError(t, answers[0].Err)
	require.True(t, answers[0].IsCoinbase, "the parent read says the parent is a coinbase")
	require.Equal(t, lane.Pack(7, 99), answers[0].LanePosition)

	// The block parent check's Get and a BatchDecorate read the flag too.
	for _, tx := range []*bt.Tx{parent, coinbase} {
		md, err := store.Get(ctx, tx.TxIDChainHash(), fields.BlockIDs, fields.LanePosition, fields.IsCoinbase)
		require.NoError(t, err)
		require.Equal(t, tx.IsCoinbase(), md.IsCoinbase, "block parent read")

		items := []*utxo.UnresolvedMetaData{{Hash: *tx.TxIDChainHash()}}
		require.NoError(t, store.BatchDecorate(ctx, items, fields.BlockIDs, fields.BlockHeights, fields.Outputs, fields.LanePosition, fields.IsCoinbase))
		require.NoError(t, items[0].Err)
		require.Equal(t, tx.IsCoinbase(), items[0].Data.IsCoinbase, "batch read")
	}

	// The parent read takes a record without the coinbase bin as not a coinbase.
	bare := laneCoinbase(t)
	_, err = store.Create(ctx, bare, 100, utxo.WithLanePosition(lane.Pack(7, 98)))
	require.NoError(t, err)

	bareKey, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(bare.TxIDChainHash(), 0))
	require.NoError(t, err)
	require.NoError(t, client.PutBins(nil, bareKey, aerospike.NewBin(fields.IsCoinbase.String(), nil)))

	_, hasBin := recordBin(t, client, store, bare, 0, fields.IsCoinbase)
	require.False(t, hasBin)

	answers, err = store.ParentOutputsForValidation(ctx, []utxo.Outpoint{{TxID: *bare.TxIDChainHash(), Vout: 0}})
	require.NoError(t, err)
	require.NoError(t, answers[0].Err)
	require.False(t, answers[0].IsCoinbase)

	// With lane positions off the parent read gives neither the position nor the coinbase flag.
	off := *tSettings
	off.UtxoStore.LaneMigration = settings.LaneMigrationOff

	offStore, err := teranodeaerospike.New(ctx, logger, &off, aeroURL)
	require.NoError(t, err)
	offStore.LeaveSharedClientOpenOnClose()
	t.Cleanup(offStore.StopConflictingIndexSelfTest)

	answers, err = offStore.ParentOutputsForValidation(ctx, []utxo.Outpoint{{TxID: *coinbase.TxIDChainHash(), Vout: 0}})
	require.NoError(t, err)
	require.NoError(t, answers[0].Err)
	require.Zero(t, answers[0].LanePosition)
	require.False(t, answers[0].IsCoinbase)

	answers, err = offStore.ParentOutputsForValidation(ctx, []utxo.Outpoint{{TxID: *parent.TxIDChainHash(), Vout: 0}})
	require.NoError(t, err)
	require.False(t, answers[0].Unmined, "lane positions off: the unmined marker is not read")

	child := laneChild(t, parent, 0)
	md, err := store.Create(ctx, child, 101, utxo.WithLanePosition(childPosition), utxo.WithParentLanePositions([]uint64{parentPosition}))
	require.NoError(t, err)
	require.Equal(t, childPosition, md.LanePosition, "the create returns the position it wrote")

	v, ok := recordBin(t, client, store, child, 0, fields.ParentLanePositions)
	require.True(t, ok)
	require.Equal(t, []interface{}{int(lane.ToSigned(parentPosition))}, v)

	other := laneChild(t, laneParent(t, 5, 1), 0)
	_, err = store.Create(ctx, other, 101, utxo.WithLanePosition(lane.Pack(7, 102)), utxo.WithParentLanePositions([]uint64{lane.None}))
	require.NoError(t, err)

	_, ok = recordBin(t, client, store, other, 0, fields.ParentLanePositions)
	require.False(t, ok, "a parent without a position leaves the bin out")

	v, ok = recordBin(t, client, store, other, 0, fields.LanePosition)
	require.True(t, ok, "and the record keeps its own position")
	require.Equal(t, int(lane.ToSigned(lane.Pack(7, 102))), v)

	// A parent list that does not match the parent count leaves the record its own position.
	mismatched := laneChild(t, laneParent(t, 8, 1), 0)
	_, err = store.Create(ctx, mismatched, 101, utxo.WithLanePosition(lane.Pack(7, 104)),
		utxo.WithParentLanePositions([]uint64{lane.Pack(7, 1), lane.Pack(7, 2)}))
	require.NoError(t, err)

	v, ok = recordBin(t, client, store, mismatched, 0, fields.LanePosition)
	require.True(t, ok)
	require.Equal(t, int(lane.ToSigned(lane.Pack(7, 104))), v)

	// A spend at shadow on a server that passed the probe counts as carrying its position.
	grandchildPosition := lane.Pack(7, 103)
	before := laneSpendsCounted(t, "yes")
	grandchild := laneChild(t, child, 0)
	_, err = store.Create(ctx, grandchild, 102, utxo.WithLanePosition(grandchildPosition))
	require.NoError(t, err)
	spends, err := store.SpendWithLanePosition(ctx, grandchild, 102, grandchildPosition, utxo.IgnoreFlags{})
	require.NoError(t, err)
	require.Equal(t, before+1, laneSpendsCounted(t, "yes"))

	// Conflict resolution unspends, which zeroes the slot, and then spends again through
	// RestoreConflictSpends, which sends the spender's own position read from its record.
	require.NoError(t, store.Unspend(ctx, spends))

	v, ok = recordBin(t, client, store, child, 0, fields.SpendingLanePositions)
	require.True(t, ok)
	require.Equal(t, []uint64{0}, slotLanes(t, v), "the unspend zeroed the slot")

	carriedBefore, missingBefore := laneSpendsCounted(t, "yes"), laneSpendsCounted(t, "no")
	require.NoError(t, store.RestoreConflictSpends(ctx, spends, 102))
	require.Equal(t, carriedBefore+1, laneSpendsCounted(t, "yes"), "a restored spend carries its spender's position")
	require.Equal(t, missingBefore, laneSpendsCounted(t, "no"))

	v, ok = recordBin(t, client, store, child, 0, fields.SpendingLanePositions)
	require.True(t, ok)
	require.Equal(t, []uint64{grandchildPosition}, slotLanes(t, v), "the restore writes the spender's position back")

	// A restored spend whose spender has no record is restored without a position, as before.
	orphanParent := laneParent(t, 9, 1)
	_, err = store.Create(ctx, orphanParent, 100, utxo.WithLanePosition(lane.Pack(7, 105)))
	require.NoError(t, err)
	orphanSpends, err := store.SpendWithLanePosition(ctx, laneChild(t, orphanParent, 0), 102, lane.Pack(7, 106), utxo.IgnoreFlags{})
	require.NoError(t, err)
	require.NoError(t, store.Unspend(ctx, orphanSpends))

	missingBefore = laneSpendsCounted(t, "no")
	require.NoError(t, store.RestoreConflictSpends(ctx, orphanSpends, 102))
	require.Equal(t, missingBefore+1, laneSpendsCounted(t, "no"), "a spender without a record sends no position")

	v, _ = recordBin(t, client, store, orphanParent, 0, fields.SpendingLanePositions)
	require.Equal(t, []uint64{0}, slotLanes(t, v), "and its slot stays empty")
}

// laneSpendsCounted reads teranode_lane_spend_positions_total{store="aerospike", carried=carried}.
func laneSpendsCounted(t *testing.T, carried string) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	for _, family := range families {
		if family.GetName() != "teranode_lane_spend_positions_total" {
			continue
		}

		for _, m := range family.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}

			if labels["store"] == "aerospike" && labels["carried"] == carried {
				return m.GetCounter().GetValue()
			}
		}
	}

	return 0
}

// laneParentRecordsCounted reads
// teranode_lane_record_positions_total{store="aerospike", kind="parents", carried=carried}.
func laneParentRecordsCounted(t *testing.T, carried string) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	for _, family := range families {
		if family.GetName() != "teranode_lane_record_positions_total" {
			continue
		}

		for _, m := range family.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}

			if labels["store"] == "aerospike" && labels["kind"] == utxo.LaneCoverageParents && labels["carried"] == carried {
				return m.GetCounter().GetValue()
			}
		}
	}

	return 0
}

// A parent list too long for the master record is stored in part records beside it, and counts as
// carried. A repair leaves it whole.
func TestCreateStoresAParentListTooLongForTheRecordInParts(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	client, store, _, deferFn := initAerospike(t, tSettings, logger)
	t.Cleanup(deferFn)

	t.Cleanup(teranodeaerospike.SetMaxParentLanePositions(1))

	first, second := laneParent(t, 11, 1), laneParent(t, 12, 1)

	child := bt.NewTx()
	for _, parent := range []*bt.Tx{first, second} {
		require.NoError(t, child.FromUTXOs(&bt.UTXO{
			TxIDHash:      parent.TxIDChainHash(),
			Vout:          0,
			LockingScript: parent.Outputs[0].LockingScript,
			Satoshis:      parent.Outputs[0].Satoshis,
		}))
	}

	require.NoError(t, child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 500))

	own := lane.Pack(9, 50)
	notCarried, carried := laneParentRecordsCounted(t, "no"), laneParentRecordsCounted(t, "yes")

	md, err := store.Create(ctx, child, 101, utxo.WithLanePosition(own),
		utxo.WithParentLanePositions([]uint64{lane.Pack(9, 1), lane.Pack(9, 2)}))
	require.NoError(t, err, "the create stores the transaction")
	require.Equal(t, own, md.LanePosition)

	requireLaneParts(t, client, store, child, 1, 0, []uint64{lane.Pack(9, 1), lane.Pack(9, 2)})

	v, ok := recordBin(t, client, store, child, 0, fields.LanePosition)
	require.True(t, ok)
	require.Equal(t, int(lane.ToSigned(own)), v, "the record keeps its own position")

	require.Equal(t, notCarried, laneParentRecordsCounted(t, "no"))
	require.Equal(t, carried+1, laneParentRecordsCounted(t, "yes"), "the parents count as carried")

	// A repair replaces the whole list in parts.
	require.NoError(t, store.RepairParentLanePositions(ctx, []chainhash.Hash{*child.TxIDChainHash()}, []uint64{own},
		[][]uint64{{lane.Pack(9, 6), lane.Pack(9, 7)}}, [][]uint64{{lane.Pack(9, 1), lane.Pack(9, 2)}}))
	requireLaneParts(t, client, store, child, 1, 1, []uint64{lane.Pack(9, 6), lane.Pack(9, 7)})

	// One whose held list is not the record's writes nothing.
	require.NoError(t, store.RepairParentLanePositions(ctx, []chainhash.Hash{*child.TxIDChainHash()}, []uint64{own},
		[][]uint64{{lane.Pack(9, 8), lane.Pack(9, 9)}}, [][]uint64{{lane.Pack(9, 1), lane.Pack(9, 2)}}))
	requireLaneParts(t, client, store, child, 1, 1, []uint64{lane.Pack(9, 6), lane.Pack(9, 7)})

	// A repair to no list removes the parts, one an earlier replacement left on the other side too.
	require.NoError(t, client.Put(nil, lanePartKey(t, store, child.TxIDChainHash(), 0, 0), aerospike.BinMap{fields.TxID.String(): child.TxIDChainHash().CloneBytes()}))
	require.NoError(t, store.RepairParentLanePositions(ctx, []chainhash.Hash{*child.TxIDChainHash()}, []uint64{own},
		[][]uint64{nil}, [][]uint64{{lane.Pack(9, 6), lane.Pack(9, 7)}}))
	_, ok = recordBin(t, client, store, child, 0, fields.ParentLanePositions)
	require.False(t, ok)
	requireNoLaneParts(t, client, store, child.TxIDChainHash(), 0, 3)

	// A list exactly at the bound is written whole.
	t.Cleanup(teranodeaerospike.SetMaxParentLanePositions(2))

	third, fourth := laneParent(t, 13, 1), laneParent(t, 14, 1)

	atBound := bt.NewTx()
	for _, parent := range []*bt.Tx{third, fourth} {
		require.NoError(t, atBound.FromUTXOs(&bt.UTXO{
			TxIDHash:      parent.TxIDChainHash(),
			Vout:          0,
			LockingScript: parent.Outputs[0].LockingScript,
			Satoshis:      parent.Outputs[0].Satoshis,
		}))
	}

	require.NoError(t, atBound.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 500))

	_, err = store.Create(ctx, atBound, 101, utxo.WithLanePosition(lane.Pack(9, 51)),
		utxo.WithParentLanePositions([]uint64{lane.Pack(9, 3), lane.Pack(9, 4)}))
	require.NoError(t, err)

	v, ok = recordBin(t, client, store, atBound, 0, fields.ParentLanePositions)
	require.True(t, ok, "a list at the bound is kept")
	require.Equal(t, []interface{}{int(lane.ToSigned(lane.Pack(9, 3))), int(lane.ToSigned(lane.Pack(9, 4)))}, v)

	// So is a repair at the bound.
	require.NoError(t, store.RepairParentLanePositions(ctx, []chainhash.Hash{*atBound.TxIDChainHash()}, []uint64{lane.Pack(9, 51)},
		[][]uint64{{lane.Pack(9, 5), lane.Pack(9, 6)}}, [][]uint64{{lane.Pack(9, 3), lane.Pack(9, 4)}}))

	v, ok = recordBin(t, client, store, atBound, 0, fields.ParentLanePositions)
	require.True(t, ok)
	require.Equal(t, []interface{}{int(lane.ToSigned(lane.Pack(9, 5))), int(lane.ToSigned(lane.Pack(9, 6)))}, v, "a repair at the bound is written")

	// Strict lane input refuses a bad list, not a good one that is only too long to keep.
	tSettings.UtxoStore.SetLaneConversionFinished(true)
	t.Cleanup(teranodeaerospike.SetMaxParentLanePositions(1))

	overStrict := child.Clone()
	overStrict.LockTime = 1
	_, _, err = store.SpendAndCreate(ctx, overStrict, 101, utxo.WithCreateOnly(), utxo.WithLanePosition(lane.Pack(9, 52)),
		utxo.WithParentLanePositions([]uint64{lane.Pack(9, 1), lane.Pack(9, 2)}))
	require.NoError(t, err)

	requireLaneParts(t, client, store, overStrict, 1, 0, []uint64{lane.Pack(9, 1), lane.Pack(9, 2)})
}

// Through SpendAndCreate, the route the validator takes, a store with a position source spends with
// the position the create then writes: the parent's slot, the child's own lanePos bin and the
// position the create returns are one value.
func TestSpendAndCreateRecordsTheCreatesPositionInTheParentsSlot(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	client, store, _, deferFn := initAerospike(t, tSettings, logger)
	t.Cleanup(deferFn)

	parentPosition, childPosition := lane.Pack(201, 5), lane.Pack(201, 6)
	store.SetLanePositionSource(tests.NewScriptedLanePositions(parentPosition, childPosition))
	t.Cleanup(func() { store.SetLanePositionSource(nil) })

	parent := laneParent(t, 6, 2)
	_, _, err := store.SpendAndCreate(ctx, parent, 100, utxo.WithCreateOnly())
	require.NoError(t, err)

	child := laneChild(t, parent, 1)
	md, _, err := store.SpendAndCreate(ctx, child, 101)
	require.NoError(t, err)
	require.Equal(t, childPosition, md.LanePosition)

	v, ok := recordBin(t, client, store, parent, 0, fields.SpendingLanePositions)
	require.True(t, ok)
	require.Equal(t, []uint64{0, childPosition}, slotLanes(t, v))

	v, ok = recordBin(t, client, store, child, 0, fields.LanePosition)
	require.True(t, ok)
	require.Equal(t, int(lane.ToSigned(childPosition)), v)
}

// A spend that carried the spender's position and was refused partway keeps the position burned: a
// parent spent before the refusal may keep it in its slot, because a rollback after a lock refusal is
// skipped, a rollback after a double spend can fail, and a retry by the same spender writes nothing
// there. Handing the position to the next create would leave that slot naming another transaction.
// A double spend of a single output, refused before any write, returns it (the shared contract).
func TestRefusedLaneSpendKeepsItsPositionBurned(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		// refuse readies the second parent so that the child's spend of it is refused.
		refuse  func(t *testing.T, store *teranodeaerospike.Store, parent *bt.Tx)
		wantErr error
	}{
		"a locked parent, rollback skipped": {
			refuse: func(t *testing.T, store *teranodeaerospike.Store, parent *bt.Tx) {
				_, err := store.Create(context.Background(), parent, 100, utxo.WithLocked(true))
				require.NoError(t, err)
			},
			wantErr: errors.ErrTxLocked,
		},
		"a parent spent by another transaction, rollback runs": {
			refuse: func(t *testing.T, store *teranodeaerospike.Store, parent *bt.Tx) {
				_, err := store.Create(context.Background(), parent, 100)
				require.NoError(t, err)

				_, err = store.Spend(context.Background(), laneChild(t, parent, 0), 100)
				require.NoError(t, err)
			},
			wantErr: errors.ErrSpent,
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			logger := ulogger.NewErrorTestLogger(t)
			tSettings := test.CreateBaseTestSettings(t)

			client, store, _, deferFn := initAerospike(t, tSettings, logger)
			t.Cleanup(deferFn)

			free := laneParent(t, 21, 1)
			_, err := store.Create(ctx, free, 100)
			require.NoError(t, err)

			refused := laneParent(t, 22, 1)
			tc.refuse(t, store, refused)

			position := lane.Pack(203, 7)
			source := tests.NewReturningLanePositions(position, lane.Pack(203, 8))
			store.SetLanePositionSource(source)
			t.Cleanup(func() { store.SetLanePositionSource(nil) })

			child := bt.NewTx()
			for _, parent := range []*bt.Tx{free, refused} {
				require.NoError(t, child.FromUTXOs(&bt.UTXO{
					TxIDHash:      parent.TxIDChainHash(),
					Vout:          0,
					LockingScript: parent.Outputs[0].LockingScript,
					Satoshis:      parent.Outputs[0].Satoshis,
				}))
			}

			require.NoError(t, child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 500))

			before := tests.ReadLaneReturns(t, "aerospike")

			_, _, err = store.SpendAndCreate(ctx, child, 101)
			require.ErrorIs(t, err, tc.wantErr)

			require.Empty(t, source.Returned(), "the refused lane spend's position is not handed out again")
			require.Empty(t, tests.ReadLaneReturns(t, "aerospike").Since(before), "and no return is counted")

			if v, ok := recordBin(t, client, store, free, 0, fields.SpendingLanePositions); ok {
				slot := slotLanes(t, v)
				require.Len(t, slot, 1)
				require.Contains(t, []uint64{lane.None, position}, slot[0], "the free parent's slot holds nothing or the burned position")
			}
		})
	}
}

// A below-checkpoint list creates a child of a parent in the list first and spends its inputs in a
// second wave; that spend records the position the child was created with in the parent's slot.
func TestBelowCheckpointListRecordsTheChildsPositionInTheParentsSlot(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	client, store, _, deferFn := initAerospike(t, tSettings, logger)
	t.Cleanup(deferFn)

	grandparent := laneParent(t, 7, 1)
	_, _, err := store.SpendAndCreate(ctx, grandparent, 100, utxo.WithCreateOnly())
	require.NoError(t, err)

	store.SetLanePositionSource(tests.NewScriptedLanePositions(lane.Pack(202, 1), lane.Pack(202, 2)))
	t.Cleanup(func() { store.SetLanePositionSource(nil) })

	parent := laneChild(t, grandparent, 0)
	require.NoError(t, parent.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 500))

	child := laneChild(t, parent, 1)

	results, err := store.SpendAndCreateMulti(ctx, []*bt.Tx{parent, child}, 101, utxo.WithBelowCheckpoint())
	require.NoError(t, err)
	require.Len(t, results, 2)

	for _, r := range results {
		require.NoError(t, r.Err)
	}

	own, ok := recordBin(t, client, store, child, 0, fields.LanePosition)
	require.True(t, ok)

	ownPosition, ok := own.(int)
	require.True(t, ok)

	v, ok := recordBin(t, client, store, parent, 0, fields.SpendingLanePositions)
	require.True(t, ok, "the second wave's spend wrote the slot")
	require.Equal(t, []uint64{0, lane.FromSigned(int64(ownPosition))}, slotLanes(t, v))

	// The child was created before its spends, with the position the list took for its parent.
	copied, ok := recordBin(t, client, store, child, 0, fields.ParentLanePositions)
	require.True(t, ok, "the child's create carried its parent's position")
	require.Equal(t, []interface{}{int(lane.ToSigned(lane.Pack(202, 1)))}, copied)

	// A chained child an earlier attempt stored, with a copy that attempt could not confirm, is
	// spent with its own position, and its copy is repaired from its spends.
	store.SetLanePositionSource(tests.NewScriptedLanePositions(lane.Pack(202, 5), lane.Pack(202, 3), lane.Pack(202, 4)))

	grandparent2 := laneParent(t, 8, 1)
	_, _, err = store.SpendAndCreate(ctx, grandparent2, 100, utxo.WithCreateOnly())
	require.NoError(t, err)

	parent2 := laneChild(t, grandparent2, 0)
	require.NoError(t, parent2.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 500))

	child2 := laneChild(t, parent2, 1)
	storedPosition := lane.Pack(202, 9)
	_, err = store.Create(ctx, child2, 100, utxo.WithLanePosition(storedPosition), utxo.WithParentLanePositions([]uint64{lane.Pack(202, 99)}))
	require.NoError(t, err)

	results, err = store.SpendAndCreateMulti(ctx, []*bt.Tx{parent2, child2}, 101, utxo.WithBelowCheckpoint())
	require.NoError(t, err)
	require.Equal(t, utxo.MultiTxExisted, results[1].Status)

	v, ok = recordBin(t, client, store, parent2, 0, fields.SpendingLanePositions)
	require.True(t, ok)
	require.Equal(t, []uint64{0, storedPosition}, slotLanes(t, v), "the stored child's own position")

	copied, ok = recordBin(t, client, store, child2, 0, fields.ParentLanePositions)
	require.True(t, ok)
	require.Equal(t, []interface{}{int(lane.ToSigned(lane.Pack(202, 3)))}, copied, "repaired to the parent's real position")

	// When the stored child's parent holds no position, its spends answer none, and the copy an
	// earlier attempt wrote is removed.
	store.SetLanePositionSource(tests.NewScriptedLanePositions(lane.Pack(202, 6), lane.Pack(202, 7), lane.Pack(202, 8), lane.Pack(202, 10), lane.Pack(202, 11), lane.Pack(202, 12)))

	grandparent3 := laneParent(t, 9, 1)
	_, _, err = store.SpendAndCreate(ctx, grandparent3, 100, utxo.WithCreateOnly())
	require.NoError(t, err)

	parent3 := laneChild(t, grandparent3, 0)
	require.NoError(t, parent3.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 500))
	_, err = store.Create(ctx, parent3, 100)
	require.NoError(t, err)

	// The parent stands for a record written before lane positions: its position bin is removed.
	parentKey, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(parent3.TxIDChainHash(), 0))
	require.NoError(t, err)
	require.NoError(t, client.PutBins(nil, parentKey, aerospike.NewBin(fields.LanePosition.String(), nil)))

	child3 := laneChild(t, parent3, 1)
	_, err = store.Create(ctx, child3, 100, utxo.WithLanePosition(lane.Pack(202, 19)), utxo.WithParentLanePositions([]uint64{lane.Pack(202, 98)}))
	require.NoError(t, err)

	_, ok = recordBin(t, client, store, parent3, 0, fields.LanePosition)
	require.False(t, ok, "the parent is stored without a position")

	results, err = store.SpendAndCreateMulti(ctx, []*bt.Tx{parent3, child3}, 101, utxo.WithBelowCheckpoint())
	require.NoError(t, err)
	require.Equal(t, utxo.MultiTxExisted, results[1].Status)

	_, ok = recordBin(t, client, store, child3, 0, fields.ParentLanePositions)
	require.False(t, ok, "a copy nothing confirms is removed")
}

// A spend that carries a spender position answers the spent record's own position, fresh, repeated,
// refused or on a page, so a child can copy its parents' positions without reading them.
func TestSpendAnswersTheParentsLanePosition(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	client, store, _, deferFn := initAerospike(t, tSettings, logger)
	t.Cleanup(deferFn)

	parentPosition := lane.Pack(201, 7_000) // lane 201 sets the top bit
	spender := lane.Pack(9, 1)

	requireAnswers := func(t *testing.T, spends []*utxo.Spend, want uint64) {
		t.Helper()

		require.NotEmpty(t, spends)

		for _, sp := range spends {
			require.Equal(t, want, sp.ParentLanePosition)
		}
	}

	t.Run("a fresh spend, a repeat and a refused spend", func(t *testing.T) {
		parent := laneParent(t, 11, 3)
		_, err := store.Create(ctx, parent, 100, utxo.WithLanePosition(parentPosition))
		require.NoError(t, err)

		child := laneChild(t, parent, 0, 2)

		spends, err := store.SpendWithLanePosition(ctx, child, 101, spender, utxo.IgnoreFlags{})
		require.NoError(t, err)
		requireAnswers(t, spends, parentPosition)

		spends, err = store.SpendWithLanePosition(ctx, child, 101, spender, utxo.IgnoreFlags{})
		require.NoError(t, err)
		requireAnswers(t, spends, parentPosition)

		other := laneChild(t, parent, 0)
		require.NoError(t, other.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1))

		spends, err = store.SpendWithLanePosition(ctx, other, 101, lane.Pack(9, 2), utxo.IgnoreFlags{})
		require.Error(t, err, "output 0 is spent by another transaction")
		requireAnswers(t, spends, parentPosition)
	})

	t.Run("a spend that carries no position asks for none", func(t *testing.T) {
		parent := laneParent(t, 12, 1)
		_, err := store.Create(ctx, parent, 100, utxo.WithLanePosition(parentPosition))
		require.NoError(t, err)

		spends, err := store.Spend(ctx, laneChild(t, parent, 0), 101)
		require.NoError(t, err)
		requireAnswers(t, spends, lane.None)
		require.False(t, spends[0].ParentHasNoLanePosition, "a spend that asked nothing learns nothing")
	})

	t.Run("a parent with no position answers none", func(t *testing.T) {
		parent := laneParent(t, 13, 1)
		_, err := store.Create(ctx, parent, 100)
		require.NoError(t, err)

		spends, err := store.SpendWithLanePosition(ctx, laneChild(t, parent, 0), 101, spender, utxo.IgnoreFlags{})
		require.NoError(t, err)
		requireAnswers(t, spends, lane.None)
		require.True(t, spends[0].ParentHasNoLanePosition, "the parent's record answered that it holds none")
	})

	t.Run("an output on a page record answers from the page", func(t *testing.T) {
		batch := tSettings.UtxoStore.UtxoBatchSize
		parent := laneParent(t, 14, batch+2)
		_, err := store.Create(ctx, parent, 100, utxo.WithLanePosition(parentPosition))
		require.NoError(t, err)

		for _, recordIdx := range []uint32{0, 1} {
			v, ok := recordBin(t, client, store, parent, recordIdx, fields.LanePosition)
			require.True(t, ok, "record %d carries the position", recordIdx)
			require.Equal(t, parentPosition, lane.FromSigned(int64(v.(int))))
		}

		vout := uint32(batch + 1) //nolint:gosec // a small test batch size
		spends, err := store.SpendWithLanePosition(ctx, laneChild(t, parent, vout), 101, spender, utxo.IgnoreFlags{})
		require.NoError(t, err)
		requireAnswers(t, spends, parentPosition)
	})

	t.Run("the checkpoint marker goes into the slot", func(t *testing.T) {
		parent := laneParent(t, 15, 1)
		_, err := store.Create(ctx, parent, 100, utxo.WithLanePosition(parentPosition))
		require.NoError(t, err)

		_, err = store.SpendWithLanePosition(ctx, laneChild(t, parent, 0), 101, lane.CheckpointSpender, utxo.IgnoreFlags{})
		require.NoError(t, err)

		v, ok := recordBin(t, client, store, parent, 0, fields.SpendingLanePositions)
		require.True(t, ok)
		require.Equal(t, []uint64{lane.CheckpointSpender}, slotLanes(t, v))

		// The spend-only call quick validation makes for a transaction it stores no record for.
		quickParent, plainParent := laneParent(t, 18, 1), laneParent(t, 19, 1)
		for _, p := range []*bt.Tx{quickParent, plainParent} {
			_, err = store.Create(ctx, p, 100, utxo.WithLanePosition(parentPosition))
			require.NoError(t, err)
		}

		quickOpts := []utxo.CreateOption{utxo.WithSpendOnly(), utxo.WithIgnoreLocked(true)}
		_, _, err = store.SpendAndCreate(ctx, laneChild(t, quickParent, 0), 101, append(quickOpts, utxo.WithLanePosition(lane.CheckpointSpender))...)
		require.NoError(t, err)
		_, _, err = store.SpendAndCreate(ctx, laneChild(t, plainParent, 0), 101, quickOpts...)
		require.NoError(t, err)

		v, ok = recordBin(t, client, store, quickParent, 0, fields.SpendingLanePositions)
		require.True(t, ok)
		require.Equal(t, []uint64{lane.CheckpointSpender}, slotLanes(t, v))

		_, ok = recordBin(t, client, store, plainParent, 0, fields.SpendingLanePositions)
		require.False(t, ok, "without the marker the slot stays empty")
	})

	t.Run("a repair rewrites the copy and never creates a record", func(t *testing.T) {
		parent := laneParent(t, 16, 1)
		child := laneChild(t, parent, 0)
		childOwn := lane.Pack(9, 3)
		_, err := store.Create(ctx, child, 100, utxo.WithLanePosition(childOwn), utxo.WithParentLanePositions([]uint64{lane.Pack(1, 1)}))
		require.NoError(t, err)

		missing := laneChild(t, laneParent(t, 17, 1), 0)

		require.Error(t, store.RepairParentLanePositions(ctx,
			[]chainhash.Hash{*child.TxIDChainHash(), *missing.TxIDChainHash()}, []uint64{childOwn, childOwn},
			[][]uint64{{parentPosition}, {parentPosition}}, [][]uint64{{lane.Pack(1, 1)}, nil}), "the missing record's write fails")

		v, ok := recordBin(t, client, store, child, 0, fields.ParentLanePositions)
		require.True(t, ok)

		list, ok := v.([]interface{})
		require.True(t, ok, "the copy is a list, got %T", v)
		require.Len(t, list, 1)
		require.Equal(t, parentPosition, lane.FromSigned(int64(list[0].(int))))

		key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(missing.TxIDChainHash(), 0))
		require.NoError(t, err)

		exists, err := client.Exists(nil, key)
		require.NoError(t, err)
		require.False(t, exists, "an update-only write creates nothing")

		expired, cancel := context.WithDeadline(ctx, time.Now().Add(-time.Second))
		defer cancel()

		childID := []chainhash.Hash{*child.TxIDChainHash()}

		ownID := []uint64{childOwn}

		require.Error(t, store.RepairParentLanePositions(expired, childID, ownID, [][]uint64{nil}, [][]uint64{{parentPosition}}),
			"a repair with no time left sends nothing")

		_, ok = recordBin(t, client, store, child, 0, fields.ParentLanePositions)
		require.True(t, ok, "the copy is untouched")

		// Another attempt rewrote the copy since this one read lane.Pack(1, 1): the removal leaves it.
		require.NoError(t, store.RepairParentLanePositions(ctx, childID, ownID, [][]uint64{nil}, [][]uint64{{lane.Pack(1, 1)}}))

		_, ok = recordBin(t, client, store, child, 0, fields.ParentLanePositions)
		require.True(t, ok, "a copy that changed since it was read stays")

		// A rewrite from an attempt that read a copy rewritten since leaves the newer copy.
		require.NoError(t, store.RepairParentLanePositions(ctx, childID, ownID, [][]uint64{{lane.Pack(7, 7)}}, [][]uint64{{lane.Pack(1, 1)}}))

		v, ok = recordBin(t, client, store, child, 0, fields.ParentLanePositions)
		require.True(t, ok)
		require.Equal(t, []interface{}{int(lane.ToSigned(parentPosition))}, v, "a rewrite of a copy that changed since it was read leaves it")

		// So does one from an attempt that read no copy.
		require.NoError(t, store.RepairParentLanePositions(ctx, childID, ownID, [][]uint64{{lane.Pack(7, 7)}}, [][]uint64{nil}))

		v, _ = recordBin(t, client, store, child, 0, fields.ParentLanePositions)
		require.Equal(t, []interface{}{int(lane.ToSigned(parentPosition))}, v, "a copy written since an attempt read none stays")

		// A record created again since the caller saw it holds another own position: neither a
		// rewrite nor a removal touches it.
		replaced := []uint64{lane.Pack(9, 4)}
		require.NoError(t, store.RepairParentLanePositions(ctx, childID, replaced, [][]uint64{{lane.Pack(7, 7)}}, [][]uint64{{parentPosition}}))
		require.NoError(t, store.RepairParentLanePositions(ctx, childID, replaced, [][]uint64{nil}, [][]uint64{{parentPosition}}))

		v, ok = recordBin(t, client, store, child, 0, fields.ParentLanePositions)
		require.True(t, ok, "a replaced record keeps its copy")
		require.Equal(t, []interface{}{int(lane.ToSigned(parentPosition))}, v)

		require.NoError(t, store.RepairParentLanePositions(ctx, childID, ownID, [][]uint64{nil}, [][]uint64{{parentPosition}}))

		_, ok = recordBin(t, client, store, child, 0, fields.ParentLanePositions)
		require.False(t, ok, "a nil copy removes the bin it still holds")
	})
}

// The expression route reads the spent record's own position in the same operate, at shadow only.
func TestExpressionSpendAnswersTheParentsLanePosition(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.UtxoBatchSize = 1
	tSettings.Aerospike.EnableSpendFilterExpressions = true
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	client, store, _, deferFn := initAerospike(t, tSettings, logger)
	t.Cleanup(deferFn)

	parentPosition := lane.Pack(201, 8_000)

	parent := laneParent(t, 21, 1)
	_, err := store.Create(ctx, parent, 100, utxo.WithLanePosition(parentPosition))
	require.NoError(t, err)

	child := laneChild(t, parent, 0)

	spends, err := store.Spend(ctx, child, 101)
	require.NoError(t, err)
	require.Len(t, spends, 1)
	require.Equal(t, parentPosition, spends[0].ParentLanePosition)

	// A repeat is filtered out of the expression and answered by Lua, which reports nothing for a
	// spend that carried no position: that says nothing about the parent's record.
	spends, err = store.Spend(ctx, child, 101)
	require.NoError(t, err)
	require.Len(t, spends, 1)
	require.False(t, spends[0].ParentHasNoLanePosition, "the parent holds a position")

	// On the expression itself, a master record without a position answers that it holds none.
	bare := laneParent(t, 22, 1)
	_, err = store.Create(ctx, bare, 100)
	require.NoError(t, err)

	bareKey, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(bare.TxIDChainHash(), 0))
	require.NoError(t, err)
	require.NoError(t, client.PutBins(nil, bareKey, aerospike.NewBin(fields.LanePosition.String(), nil)))

	spends, err = store.Spend(ctx, laneChild(t, bare, 0), 101)
	require.NoError(t, err)
	require.True(t, spends[0].ParentHasNoLanePosition)

	// With lane positions off the operate reads no position, so it answers nothing either way.
	offSettings := test.CreateBaseTestSettings(t)
	offSettings.UtxoStore.UtxoBatchSize = 1
	offSettings.Aerospike.EnableSpendFilterExpressions = true
	offSettings.UtxoStore.LaneMigration = settings.LaneMigrationOff

	_, offStore, _, offDefer := initAerospike(t, offSettings, logger)
	t.Cleanup(offDefer)

	offParent := laneParent(t, 23, 1)
	_, err = offStore.Create(ctx, offParent, 100)
	require.NoError(t, err)

	spends, err = offStore.Spend(ctx, laneChild(t, offParent, 0), 101)
	require.NoError(t, err)
	require.False(t, spends[0].ParentHasNoLanePosition, "off asks nothing")
}

// At shadow the Lua and expression routes return each record's own position (a split transaction's
// from its master), also on a repeat the expression filter skips. The Lua reply at off is unchanged.
func TestMinedWriteReturnsLanePositionOnAerospike(t *testing.T) {
	t.Parallel()

	for _, route := range []string{utxo.MinedLaneRouteLua, utxo.MinedLaneRouteExpression} {
		t.Run(route, func(t *testing.T) {
			ctx := context.Background()
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.Aerospike.EnableSetMinedFilterExpressions = route == utxo.MinedLaneRouteExpression

			client, store, _, deferFn := initAerospike(t, tSettings, ulogger.NewErrorTestLogger(t))
			t.Cleanup(deferFn)

			if route == utxo.MinedLaneRouteLua && store.UsesNativeOps() {
				t.Skip("the native route answers lanePos once the fork server's C module ships it")
			}

			split := createTransactionWithOutputs(tSettings.UtxoStore.UtxoBatchSize + 1)
			positioned := createTransactionWithOutputs(2)
			bare := createTransactionWithOutputs(3)

			splitPosition, ownPosition := lane.Pack(200, 12_345), lane.Pack(3, 7)

			_, err := store.Create(ctx, split, 100, utxo.WithLanePosition(splitPosition))
			require.NoError(t, err)
			_, err = store.Create(ctx, positioned, 100, utxo.WithLanePosition(ownPosition))
			require.NoError(t, err)
			_, err = store.Create(ctx, bare, 100)
			require.NoError(t, err)

			hashes := []*chainhash.Hash{split.TxIDChainHash(), positioned.TxIDChainHash(), bare.TxIDChainHash()}

			for _, attempt := range []string{"first write", "repeat of the block"} {
				collected := utxo.NewMinedLanePositions()

				_, err = store.SetMinedMulti(ctx, hashes, utxo.MinedBlockInfo{BlockID: 9, BlockHeight: 101, OnLongestChain: true, LanePositions: collected})
				require.NoError(t, err, attempt)

				a := collected.Routes()[route]
				require.Equal(t, uint64(2), a.Positions, attempt)
				require.Equal(t, uint64(1), a.NoPosition, attempt)
				require.Zero(t, a.Unanswered, attempt)

				for _, p := range []uint64{splitPosition, ownPosition} {
					l, within := lane.Unpack(p)
					require.True(t, a.Lanes[l] != nil && a.Lanes[l].Contains(within), "%s: position %#x answered", attempt, p)
				}
			}

			if route != utxo.MinedLaneRouteExpression {
				return
			}

			// A repeat whose read of the filtered records fails, whole or for one record, counts
			// them as unanswered and still marks them.
			for _, c := range []struct {
				name                  string
				fail                  func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error
				positions, unanswered uint64
			}{
				{"the read fails", func(*aerospike.BatchPolicy, []aerospike.BatchRecordIfc) aerospike.Error { return aerospike.ErrNetwork }, 0, 3},
				{"one record's read fails", func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
					err := client.BatchOperate(policy, records)
					records[0].BatchRec().Err = aerospike.ErrNetwork

					return err
				}, 1, 1},
			} {
				store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
					if read, isRead := records[0].(*aerospike.BatchRead); isRead && slices.Equal(read.BinNames, []string{fields.LanePosition.String()}) {
						return c.fail(policy, records)
					}

					return client.BatchOperate(policy, records)
				})

				collected := utxo.NewMinedLanePositions()

				_, err = store.SetMinedMulti(ctx, hashes, utxo.MinedBlockInfo{BlockID: 9, BlockHeight: 101, OnLongestChain: true, LanePositions: collected})
				store.SetBatchOperateFn(nil)
				require.NoError(t, err, c.name)

				a := collected.Routes()[route]
				require.Equal(t, c.positions, a.Positions, c.name)
				require.Equal(t, c.unanswered, a.Unanswered, c.name)
				require.Equal(t, 3-c.positions-c.unanswered, a.NoPosition, c.name)
			}
		})
	}

	t.Run("the Lua reply carries lanePos only when asked", func(t *testing.T) {
		tSettings := test.CreateBaseTestSettings(t)

		client, store, _, deferFn := initAerospike(t, tSettings, ulogger.NewErrorTestLogger(t))
		t.Cleanup(deferFn)

		tx := createTransactionWithOutputs(4)

		_, err := store.Create(context.Background(), tx, 100, utxo.WithLanePosition(lane.Pack(200, 99)))
		require.NoError(t, err)

		key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), tx.TxIDChainHash()[:])
		require.NoError(t, err)

		setMined := func(extra ...aerospike.Value) map[interface{}]interface{} {
			args := append([]aerospike.Value{
				aerospike.NewValue(9), aerospike.NewValue(101), aerospike.NewValue(0), aerospike.NewValue(101),
				aerospike.NewValue(0), aerospike.NewValue(true), aerospike.NewValue(false),
			}, extra...)

			ret, aErr := client.Execute(util.GetAerospikeWritePolicy(tSettings, 0), key, teranodeaerospike.LuaPackage, "setMined", args...)
			require.NoError(t, aErr)

			reply, ok := ret.(map[interface{}]interface{})
			require.True(t, ok, "reply %T", ret)

			return reply
		}

		require.NotContains(t, setMined(), "lanePos", "the reply at off")
		require.Equal(t, int(lane.ToSigned(lane.Pack(200, 99))), setMined(aerospike.NewValue(1))["lanePos"], "asked for the own position")
		require.NotContains(t, setMined(aerospike.NewValue(2)), "lanePos", "bit 1 alone, reserved, asks for nothing yet")
	})
}

// BenchmarkSpendAndCreateLanePosition is the validator's spend and create of a two-input transaction
// at shadow, each parent a record of its own, from many callers at once so the spend batcher fills
// its batches. Compare runs from before and after a change to the spend reply with benchstat.
func BenchmarkSpendAndCreateLanePosition(b *testing.B) {
	tSettings := test.CreateBaseTestSettings(b)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	store, ctx, deferFn := initAerospikeBench(b, tSettings, ulogger.NewErrorTestLogger(b))
	defer deferFn()

	positions := make([]uint64, b.N)
	for i := range positions {
		positions[i] = lane.Pack(9, uint64(i)+1) //nolint:gosec // i counts up from 0
	}

	store.SetLanePositionSource(tests.NewScriptedLanePositions(positions...))
	defer store.SetLanePositionSource(nil)

	children := make([]*bt.Tx, b.N)

	for i := range children {
		child := bt.NewTx()

		for k := range 2 {
			parent := bt.NewTx()
			parent.LockTime = teranodeaerospike.NextUniqueLockTime()
			require.NoError(b, parent.From("00000000000000000000000000000000000000000000000000000000000000ab", uint32(2*i+k), //nolint:gosec // a small count
				"76a914000000000000000000000000000000000000000088ac", 1_000_000))
			require.NoError(b, parent.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1_000))

			_, err := store.Create(ctx, parent, 100, utxo.WithLanePosition(lane.Pack(8, uint64(2*i+k)+1))) //nolint:gosec // a small count
			require.NoError(b, err)

			require.NoError(b, child.FromUTXOs(&bt.UTXO{
				TxIDHash:      parent.TxIDChainHash(),
				Vout:          0,
				LockingScript: parent.Outputs[0].LockingScript,
				Satoshis:      parent.Outputs[0].Satoshis,
			}))
		}

		require.NoError(b, child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 500))
		children[i] = child
	}

	var next atomic.Int64

	b.SetParallelism(64)
	b.ReportAllocs()
	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			i := next.Add(1) - 1

			if _, _, err := store.SpendAndCreate(ctx, children[i], 101); err != nil {
				b.Errorf("spend and create %d: %v", i, err)
			}
		}
	})
}

// Past maxSlotMovesOwed a create records that every input's move is owed, so a crash before the
// moves leaves the debt, and only a repairer that has seen every slot right removes it.
func TestOwedSlotMovesPastTheCapAreAllOwed(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := laneShadowTestSettings(t)

	client, store, _, _ := initAerospikeOnOwnSet(t, tSettings)
	t.Cleanup(teranodeaerospike.SetMaxSlotMovesOwed(1))

	batch := tSettings.UtxoStore.UtxoBatchSize
	pod3, pod9, third := lane.Pack(7, 41_000), lane.Pack(13, 600), lane.Pack(21, 77)
	elsewhere, another := lane.Pack(22, 5), lane.Pack(23, 6)
	allOwed := []interface{}{-1}

	// Pod 9 spends P2 and P3 first, so pod 3 creates T at its own position with inputs 1 and 2 owed.
	newRace := func(t *testing.T, seed uint32) laneRace {
		t.Helper()

		r := newLaneRace(t, ctx, store, seed, batch)

		_, err := store.SpendInputsWithLanePosition(ctx, r.child, 101, pod9, 1, 2)
		require.NoError(t, err)

		return r
	}

	slots := func(t *testing.T, r laneRace) [3]uint64 {
		t.Helper()

		return r.slots(t, client, store)
	}

	owed := func(t *testing.T, r laneRace) interface{} {
		t.Helper()

		v, _ := recordBin(t, client, store, r.child, 0, fields.SlotMovesOwed)

		return v
	}

	// kill is pod 3 dying right after its create.
	kill := func(t *testing.T, r laneRace) {
		t.Helper()

		_, _, err := utxo.SequentialSpendAndCreate(ctx, logger, &killedStore{Store: store}, r.child, 101, false,
			utxo.WithProposedLanePosition(pod3))
		require.NoError(t, err)
	}

	// repeat validates the transaction again, through s.
	repeat := func(t *testing.T, s utxo.SequentialStore, r laneRace) {
		t.Helper()

		_, _, err := utxo.SequentialSpendAndCreate(ctx, logger, s, r.child, 101, false, utxo.WithProposedLanePosition(third))
		require.ErrorIs(t, err, errors.ErrTxExists)
	}

	// setSlot puts position in the slot of input i's parent record, which holds one slot.
	setSlot := func(t *testing.T, r laneRace, i int, position uint64) {
		t.Helper()

		require.NoError(t, client.Put(nil, recordKey(t, store, r.parents[i], 0),
			aerospike.BinMap{fields.SpendingLanePositions.String(): slotBytes(position)}))
	}

	allRight := [3]uint64{pod3, pod3, pod3}

	t.Run("a stop after the create leaves the debt, and a repeat corrects every parent", func(t *testing.T) {
		r := newRace(t, 800)
		kill(t, r)
		require.Equal(t, [3]uint64{pod3, pod9, pod9}, slots(t, r))
		require.Equal(t, allOwed, owed(t, r))

		// The same kill at each point of the repeat keeps the mark.
		for _, k := range []*killedStore{{Store: store}, {Store: store, moves: 1}, {Store: store, moves: -1}} {
			_, _, err := utxo.SequentialSpendAndCreate(ctx, logger, k, r.child, 101, false, utxo.WithProposedLanePosition(third))
			require.ErrorIs(t, err, errors.ErrTxExists)
			require.Equal(t, allOwed, owed(t, r))
		}

		repeat(t, store, r)
		require.Equal(t, allRight, slots(t, r))
		require.Nil(t, owed(t, r))
	})

	t.Run("a partial settle and a partial answer keep it", func(t *testing.T) {
		r := newRace(t, 810)
		kill(t, r)

		require.NoError(t, store.SettleSlotLaneMoves(ctx, r.child.TxIDChainHash(), pod3, utxo.OwedSlotMoves{Inputs: []uint32{0, 1, 2}}))
		require.Equal(t, allOwed, owed(t, r), "naming inputs never removes the mark of all")

		// Input 0 is spent afresh by the repeat, so its slot is not answered.
		spends, err := utxo.GetSpends(r.child)
		require.NoError(t, err)
		require.NoError(t, store.Unspend(ctx, spends[:1]))

		repeat(t, store, r)
		require.Equal(t, allRight, slots(t, r))
		require.Equal(t, allOwed, owed(t, r))

		repeat(t, store, r)
		require.Nil(t, owed(t, r), "every input answered")
	})

	// A move the filter refuses is no error, and the slot it left is still wrong.
	t.Run("a refused move keeps it", func(t *testing.T) {
		r := newRace(t, 820)

		change := func(position uint64) *gatedStore {
			return &gatedStore{Store: store, beforeRewrite: func() { setSlot(t, r, 2, position) }}
		}

		_, _, err := utxo.SequentialSpendAndCreate(ctx, logger, change(elsewhere), r.child, 101, false, utxo.WithProposedLanePosition(pod3))
		require.NoError(t, err)
		require.Equal(t, [3]uint64{pod3, pod3, elsewhere}, slots(t, r))
		require.Equal(t, allOwed, owed(t, r), "after the create's own moves")

		repeat(t, change(another), r)
		require.Equal(t, [3]uint64{pod3, pod3, another}, slots(t, r))
		require.Equal(t, allOwed, owed(t, r), "after a repeat's moves")

		repeat(t, store, r)
		require.Equal(t, allRight, slots(t, r))
		require.Nil(t, owed(t, r))
	})

	t.Run("a debt at exactly the cap is stored as indexes", func(t *testing.T) {
		t.Cleanup(teranodeaerospike.SetMaxSlotMovesOwed(2))

		r := newRace(t, 830)
		kill(t, r)
		require.Equal(t, []interface{}{1, 2}, owed(t, r))

		// More indexes than a record lists are not sent.
		require.NoError(t, store.SettleSlotLaneMoves(ctx, r.child.TxIDChainHash(), pod3, utxo.OwedSlotMoves{Inputs: []uint32{0, 1, 2}}))
		require.Equal(t, []interface{}{1, 2}, owed(t, r))
	})

	t.Run("a list stored in parts records it on the master", func(t *testing.T) {
		t.Cleanup(teranodeaerospike.SetMaxParentLanePositions(1))

		first, second := laneParent(t, 836, 1), laneParent(t, 837, 1)
		child := childSpending(t, 1, []*bt.Tx{first, second}, []uint32{0, 0})

		_, err := store.Create(ctx, child, 101, utxo.WithLanePosition(pod3),
			utxo.WithParentLanePositions([]uint64{lane.Pack(9, 1), lane.Pack(9, 2)}), utxo.WithSlotMovesOwed([]uint32{0, 1}))
		require.NoError(t, err)

		requireLaneParts(t, client, store, child, 1, 0, []uint64{lane.Pack(9, 1), lane.Pack(9, 2)})

		v, _ := recordBin(t, client, store, child, 0, fields.SlotMovesOwed)
		require.Equal(t, allOwed, v)
	})

	t.Run("a below-checkpoint list's repeat clears it", func(t *testing.T) {
		r := newRace(t, 850)
		kill(t, r)

		store.SetLanePositionSource(tests.NewScriptedLanePositions(third))
		t.Cleanup(func() { store.SetLanePositionSource(nil) })

		results, err := store.SpendAndCreateMulti(ctx, []*bt.Tx{r.child}, 101, utxo.WithBelowCheckpoint())
		require.NoError(t, err)
		require.Contains(t, []utxo.SpendAndCreateMultiStatus{utxo.MultiTxCreated, utxo.MultiTxExisted}, results[0].Status, results[0].Err)
		require.Equal(t, allRight, slots(t, r))
		require.Nil(t, owed(t, r))
	})

	t.Run("two later validations at once clear it", func(t *testing.T) {
		r := newRace(t, 860)
		kill(t, r)

		store.SetLanePositionSource(tests.NewScriptedLanePositions(third, another))
		t.Cleanup(func() { store.SetLanePositionSource(nil) })

		var wg sync.WaitGroup

		errs := make([]error, 2)

		for i := range errs {
			wg.Add(1)

			go func() {
				defer wg.Done()

				_, _, errs[i] = store.SpendAndCreate(ctx, r.child, 101)
			}()
		}

		wg.Wait()

		for _, err := range errs {
			require.ErrorIs(t, err, errors.ErrTxExists)
		}

		require.Equal(t, allRight, slots(t, r))
		require.Nil(t, owed(t, r))
	})

	t.Run("the conversion clears it", func(t *testing.T) {
		r := newRace(t, 870)
		kill(t, r)

		fill := func() map[teranodeaerospike.LaneFillCount]int64 {
			rec, aErr := client.Get(nil, recordKey(t, store, r.child, 0), teranodeaerospike.LaneAuditBins...)
			require.NoError(t, aErr)

			counts, err := store.FillLaneRecordForTest(ctx, rec, nil)
			require.NoError(t, err)

			return counts
		}

		// A slot holding the checkpoint marker is not moved, so the mark stays.
		setSlot(t, r, 2, lane.CheckpointSpender)

		counts := fill()
		require.Equal(t, int64(1), counts[teranodeaerospike.FillOwedNotMoved])
		require.Equal(t, int64(1), counts[teranodeaerospike.FillOwedMoved])
		require.Equal(t, int64(1), counts[teranodeaerospike.FillOwedSettled])
		require.Equal(t, allOwed, owed(t, r))

		setSlot(t, r, 2, pod9)

		counts = fill()
		require.Equal(t, int64(1), counts[teranodeaerospike.FillOwedMoved])
		require.Equal(t, int64(2), counts[teranodeaerospike.FillOwedSettled])
		require.Equal(t, allRight, slots(t, r))
		require.Nil(t, owed(t, r))
	})

	// Aerospike refuses a batch over its batch-max-requests, so the moves go a chunk at a time,
	// every chunk is tried, and a chunk that fails leaves the debt.
	for _, tc := range []struct {
		name string
		cap  int
		seed uint32
		owed []interface{}
	}{
		{name: "as indexes", cap: 2, seed: 880, owed: []interface{}{1, 2}},
		{name: "as all", cap: 1, seed: 890, owed: allOwed},
	} {
		t.Run("a set larger than one chunk, owed "+tc.name, func(t *testing.T) {
			t.Cleanup(teranodeaerospike.SetMaxSlotMovesOwed(tc.cap))
			t.Cleanup(teranodeaerospike.SetMaxBatchKeys(1))

			r := newRace(t, tc.seed)

			restore := failSlotWrites(client, store, recordKey(t, store, r.parents[1], 1))
			t.Cleanup(restore)

			_, _, err := utxo.SequentialSpendAndCreate(ctx, logger, store, r.child, 101, false, utxo.WithProposedLanePosition(pod3))
			require.NoError(t, err)
			require.Equal(t, [3]uint64{pod3, pod9, pod3}, slots(t, r), "the chunk after the failed one is still sent")
			require.Equal(t, tc.owed, owed(t, r))

			repeat(t, store, r)
			require.Equal(t, tc.owed, owed(t, r), "the fault is still there")

			restore()

			var widest atomic.Int64

			t.Cleanup(store.WrapBatchOperateForTest(func(records []aerospike.BatchRecordIfc) {
				if isSlotWrite(records[0]) && int64(len(records)) > widest.Load() {
					widest.Store(int64(len(records)))
				}
			}))

			repeat(t, store, r)
			require.Equal(t, allRight, slots(t, r))
			require.Nil(t, owed(t, r))
			require.Equal(t, int64(1), widest.Load(), "no batch past the limit")
		})
	}
}

// A real pruner pass over a parent whose child owes every input keeps it and moves only the slot it
// judged, leaving the mark. A later validation that sees every slot right removes the mark.
func TestPrunerKeepsTheMarkOfAChildThatOwesEveryInput(t *testing.T) {
	tSettings := laneShadowTestSettings(t)
	logger := ulogger.NewErrorTestLogger(t)

	client, store, ctx, deferFn := initAerospikeOwnServer(t, tSettings, logger)
	t.Cleanup(deferFn)

	t.Cleanup(teranodeaerospike.SetMaxSlotMovesOwed(1))
	teranodeaerospike.UsePrunerServiceForTest(t)

	pod3, pod9 := lane.Pack(7, 41_000), lane.Pack(13, 600)
	r := newLaneRace(t, ctx, store, 900, tSettings.UtxoStore.UtxoBatchSize)

	_, err := store.SpendInputsWithLanePosition(ctx, r.child, 101, pod9, 1, 2)
	require.NoError(t, err)

	_, _, err = utxo.SequentialSpendAndCreate(ctx, logger, &killedStore{Store: store}, r.child, 101, false, utxo.WithProposedLanePosition(pod3))
	require.NoError(t, err)

	// A chain of 300 blocks whose block 150 took P3's position. It holds positions of both
	// validators' lanes either side of theirs, so theirs are unmined rather than older than the index.
	installChain(t, map[uint32][]uint64{150: {lane.Pack(2, 902), lane.Pack(7, 1), lane.Pack(13, 1)}, 260: {lane.Pack(7, 50_000), lane.Pack(13, 1000)}})

	// Only P3 is due, so only its slot is judged.
	p3 := masterRecordKey(t, store, r.parents[2].TxIDChainHash())
	require.NoError(t, client.Put(nil, p3, aerospike.BinMap{fields.DeleteAtHeight.String(): 5}))

	require.NoError(t, store.CreateIndexIfNotExists(ctx, aeropruner.IndexName, fields.DeleteAtHeight.String(), aerospike.NUMERIC))
	require.NoError(t, store.WaitForIndexReady(ctx, aeropruner.IndexName))

	svc, err := store.GetPrunerService()
	require.NoError(t, err)

	_, err = svc.(*aeropruner.Service).PruneWithPartitions(ctx, 5, "owed-all", 1)
	require.NoError(t, err)

	exists, err := client.Exists(nil, p3)
	require.NoError(t, err)
	require.True(t, exists, "the parent is kept")
	require.Equal(t, [3]uint64{pod3, pod9, pod3}, r.slots(t, client, store), "only the judged slot moves")

	owed, _ := recordBin(t, client, store, r.child, 0, fields.SlotMovesOwed)
	require.Equal(t, []interface{}{-1}, owed)

	_, _, err = utxo.SequentialSpendAndCreate(ctx, logger, store, r.child, 101, false, utxo.WithProposedLanePosition(lane.Pack(21, 77)))
	require.ErrorIs(t, err, errors.ErrTxExists)
	require.Equal(t, [3]uint64{pod3, pod3, pod3}, r.slots(t, client, store))

	_, owes := recordBin(t, client, store, r.child, 0, fields.SlotMovesOwed)
	require.False(t, owes, "every input answered")
}

// installChain gives the process a lane reader over a main chain of heights 1 to 300 that took each
// height's positions, until the test ends.
func installChain(t *testing.T, took map[uint32][]uint64) {
	t.Helper()

	hash := func(id uint32) chainhash.Hash {
		var h chainhash.Hash
		binary.LittleEndian.PutUint32(h[:], id)
		h[31] = 5

		return h
	}

	idx := lane.NewIndex(100)

	for h := uint32(1); h <= 300; h++ {
		byLane := map[uint8]*roaring64.Bitmap{250: roaring64.BitmapOf(uint64(h))}

		for _, position := range took[h] {
			laneID, at := lane.Unpack(position)
			byLane[laneID] = roaring64.BitmapOf(at)
		}

		rows := make([]lane.MapRow, 0, len(byLane))

		for laneID, taken := range byLane {
			built, err := lane.BuildMapRows(laneID, taken)
			require.NoError(t, err)

			rows = append(rows, built...)
		}

		require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: h, Height: h, Hash: hash(h), Parent: hash(h - 1)}, rows))
	}

	require.NoError(t, idx.SetTip(hash(300)))

	lanereader.InstallIndex(ulogger.TestLogger{}, idx)
	t.Cleanup(func() { lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil) })
}

// isSlotWrite reports whether record is a slot rewrite: one write of the slot bin alone.
func isSlotWrite(record aerospike.BatchRecordIfc) bool {
	write, ok := record.(*aerospike.BatchWrite)

	return ok && len(write.Ops) == 1 && strings.Contains(fmt.Sprintf("%+v", *write.Ops[0]), fields.SpendingLanePositions.String())
}

// failSlotWrites fails, unsent, every batch of store's that rewrites a slot of the record of key, and
// returns the restore. store must be the test's own.
func failSlotWrites(client *uaerospike.Client, store *teranodeaerospike.Store, key *aerospike.Key) (restore func()) {
	store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
		for _, record := range records {
			if isSlotWrite(record) && bytes.Equal(record.BatchRec().Key.Digest(), key.Digest()) {
				return aerospike.ErrTimeout
			}
		}

		return client.BatchOperate(policy, records)
	})

	return func() { store.SetBatchOperateFn(nil) }
}

// rewriteErr is a slot rewrite's error alone.
func rewriteErr(_ bool, err error) error { return err }

// laneRaceParents creates the two parents of a race test: P1 spent at output 0 on its master, P2 at
// an output on its first page, so every case covers a paged slot.
func laneRaceParents(t *testing.T, ctx context.Context, store *teranodeaerospike.Store, seed uint32, batch int) (p1, p2 *bt.Tx, child *bt.Tx) {
	t.Helper()

	p1 = laneParent(t, seed, 1)
	p2 = laneParent(t, seed+1, batch+2)

	for _, p := range []*bt.Tx{p1, p2} {
		_, err := store.Create(ctx, p, 100, utxo.WithLanePosition(lane.Pack(2, uint64(seed))))
		require.NoError(t, err)
	}

	child = bt.NewTx()

	for _, in := range []struct {
		parent *bt.Tx
		vout   uint32
	}{{p1, 0}, {p2, uint32(batch + 1)}} { //nolint:gosec // a small test batch size
		require.NoError(t, child.FromUTXOs(&bt.UTXO{
			TxIDHash:      in.parent.TxIDChainHash(),
			Vout:          in.vout,
			LockingScript: in.parent.Outputs[in.vout].LockingScript,
			Satoshis:      in.parent.Outputs[in.vout].Satoshis,
		}))
	}

	require.NoError(t, child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 500))

	return p1, p2, child
}

// Two validators of one transaction T, which spends P1 (master record) and P2 (a page), converge on
// one lane position: the first input's slot position wins, every other slot naming T is rewritten
// to it, and the create carries it, in every order the spends and creates can land.
func TestTwoValidatorsConvergeOnOneLanePosition(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	client, store, _, deferFn := initAerospike(t, tSettings, logger)
	t.Cleanup(deferFn)

	batch := tSettings.UtxoStore.UtxoBatchSize

	// Pod 3 proposes lane 7 position 41,000, pod 9 lane 13 position 600, a third validation lane 21
	// position 77.
	pod3, pod9, third := lane.Pack(7, 41_000), lane.Pack(13, 600), lane.Pack(21, 77)

	slots := func(t *testing.T, p1, p2 *bt.Tx) [2]uint64 {
		t.Helper()

		v1, ok := recordBin(t, client, store, p1, 0, fields.SpendingLanePositions)
		require.True(t, ok)
		v2, ok := recordBin(t, client, store, p2, 1, fields.SpendingLanePositions)
		require.True(t, ok)

		return [2]uint64{slotLanes(t, v1)[0], slotLanes(t, v2)[1]}
	}

	for i, tc := range []struct {
		name string
		// stage leaves what earlier validators left before the call under test.
		stage func(t *testing.T, child *bt.Tx)
		// proposed is what the call under test takes from its source.
		proposed uint64
		want     uint64
	}{
		{
			name: "pod 9 spent P2 first and died, pod 3 keeps its own",
			stage: func(t *testing.T, child *bt.Tx) {
				_, err := store.SpendInputsWithLanePosition(ctx, child, 101, pod9, 1)
				require.NoError(t, err)
			},
			proposed: pod3, want: pod3,
		},
		{
			name: "pod 9 spent P1 first and died, pod 3 adopts pod 9's",
			stage: func(t *testing.T, child *bt.Tx) {
				_, err := store.SpendInputsWithLanePosition(ctx, child, 101, pod9, 0)
				require.NoError(t, err)
			},
			proposed: pod3, want: pod9,
		},
		{
			name: "pod 3 spent everything and died before its create, pod 9 adopts pod 3's",
			stage: func(t *testing.T, child *bt.Tx) {
				_, err := store.SpendInputsWithLanePosition(ctx, child, 101, pod3, 0, 1)
				require.NoError(t, err)
			},
			proposed: pod9, want: pod3,
		},
		{
			name: "both died before the create, a third validation repairs",
			stage: func(t *testing.T, child *bt.Tx) {
				_, err := store.SpendInputsWithLanePosition(ctx, child, 101, pod3, 0)
				require.NoError(t, err)
				_, err = store.SpendInputsWithLanePosition(ctx, child, 101, pod9, 1)
				require.NoError(t, err)
			},
			proposed: third, want: pod3,
		},
		{
			name: "the conversion's placeholder in P1's slot, the returning spender keeps its own",
			stage: func(t *testing.T, child *bt.Tx) {
				_, err := store.SpendInputsWithLanePosition(ctx, child, 101, lane.Pack(lane.BackfillLane, lane.BackfillSlotSentinel), 0)
				require.NoError(t, err)
			},
			proposed: pod3, want: pod3,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p1, p2, child := laneRaceParents(t, ctx, store, uint32(30+2*i), batch) //nolint:gosec // a small index

			tc.stage(t, child)

			store.SetLanePositionSource(tests.NewScriptedLanePositions(tc.proposed))
			t.Cleanup(func() { store.SetLanePositionSource(nil) })

			md, _, err := store.SpendAndCreate(ctx, child, 101)
			require.NoError(t, err)
			require.Equal(t, tc.want, md.LanePosition, "the create carries the first input's slot position")

			require.Equal(t, [2]uint64{tc.want, tc.want}, slots(t, p1, p2), "every slot names T at the record's position")

			got, err := store.Get(ctx, child.TxIDChainHash(), fields.LanePosition)
			require.NoError(t, err)
			require.Equal(t, tc.want, got.LanePosition)

			// The other validator's call, arriving last, changes nothing.
			store.SetLanePositionSource(tests.NewScriptedLanePositions(lane.Pack(30, 1)))

			_, _, err = store.SpendAndCreate(ctx, child, 101)
			require.ErrorIs(t, err, errors.ErrTxExists)
			require.Equal(t, [2]uint64{tc.want, tc.want}, slots(t, p1, p2))
		})
	}

	// Slots written before this rule can disagree with a record that already exists: P1 names T at
	// pod 9's 600, P2 at pod 3's 41,000, and T's record holds 41,000. A later call adopts 600 from
	// P1, finds the record, and moves every slot to the record's 41,000.
	t.Run("an existing record's position wins", func(t *testing.T) {
		p1, p2, child := laneRaceParents(t, ctx, store, 50, batch)

		_, err := store.SpendInputsWithLanePosition(ctx, child, 101, pod9, 0)
		require.NoError(t, err)
		_, err = store.SpendInputsWithLanePosition(ctx, child, 101, pod3, 1)
		require.NoError(t, err)
		_, err = store.Create(ctx, child, 101, utxo.WithLanePosition(pod3))
		require.NoError(t, err)

		store.SetLanePositionSource(tests.NewScriptedLanePositions(third))
		t.Cleanup(func() { store.SetLanePositionSource(nil) })

		_, _, err = store.SpendAndCreate(ctx, child, 101)
		require.ErrorIs(t, err, errors.ErrTxExists)

		require.Equal(t, [2]uint64{pod3, pod3}, slots(t, p1, p2))
	})

	// A record written before its spends, as a below-checkpoint list's first wave writes it, wins
	// over a slot another validator spent first, by every route that spends for it.
	recordOwn := lane.Pack(3, 3)

	for i, tc := range []struct {
		name  string
		spend func(t *testing.T, child *bt.Tx)
	}{
		{name: "a spend-only call for the record", spend: func(t *testing.T, child *bt.Tx) {
			_, _, err := store.SpendAndCreate(ctx, child, 101, utxo.WithSpendOnly(), utxo.WithLanePosition(recordOwn))
			require.NoError(t, err)
		}},
		{name: "a fresh spend whose create finds the record", spend: func(t *testing.T, child *bt.Tx) {
			store.SetLanePositionSource(tests.NewScriptedLanePositions(pod3))
			t.Cleanup(func() { store.SetLanePositionSource(nil) })

			_, _, err := store.SpendAndCreate(ctx, child, 101)
			require.ErrorIs(t, err, errors.ErrTxExists)
		}},
	} {
		t.Run("the record's position wins: "+tc.name, func(t *testing.T) {
			p1, p2, child := laneRaceParents(t, ctx, store, uint32(100+2*i), batch) //nolint:gosec // a small index

			_, err := store.Create(ctx, child, 101, utxo.WithLanePosition(recordOwn))
			require.NoError(t, err)

			if tc.name != "a fresh spend whose create finds the record" {
				_, err = store.SpendInputsWithLanePosition(ctx, child, 101, pod9, 0)
				require.NoError(t, err)
			}

			tc.spend(t, child)

			require.Equal(t, [2]uint64{recordOwn, recordOwn}, slots(t, p1, p2))
		})
	}

	// A slot naming another spender is a double spend: the call fails as it always did, and neither
	// the call nor a direct rewrite touches the other spender's slot.
	t.Run("a slot naming another spender is left alone", func(t *testing.T) {
		p1, p2, child := laneRaceParents(t, ctx, store, 60, batch)

		other := laneChild(t, p2, uint32(batch+1)) //nolint:gosec // a small test batch size
		otherPosition := lane.Pack(40, 4)

		_, err := store.SpendWithLanePosition(ctx, other, 101, otherPosition, utxo.IgnoreFlags{})
		require.NoError(t, err)

		store.SetLanePositionSource(tests.NewScriptedLanePositions(pod3))
		t.Cleanup(func() { store.SetLanePositionSource(nil) })

		_, _, err = store.SpendAndCreate(ctx, child, 101)
		require.ErrorIs(t, err, errors.ErrSpent)

		v, ok := recordBin(t, client, store, p2, 1, fields.SpendingLanePositions)
		require.True(t, ok)
		require.Equal(t, otherPosition, slotLanes(t, v)[1])

		spends, err := utxo.GetSpends(child)
		require.NoError(t, err)

		require.NoError(t, rewriteErr(store.RewriteSlotLanePositions(ctx, []utxo.SlotLaneRewrite{{Spend: spends[1], From: otherPosition, To: pod3}})),
			"a filtered rewrite is skipped, not failed")

		v, _ = recordBin(t, client, store, p2, 1, fields.SpendingLanePositions)
		require.Equal(t, otherPosition, slotLanes(t, v)[1], "the other spender's slot is untouched")

		_, ok = recordBin(t, client, store, p1, 0, fields.SpendingLanePositions)
		if ok {
			v, _ = recordBin(t, client, store, p1, 0, fields.SpendingLanePositions)
			require.Equal(t, lane.None, slotLanes(t, v)[0], "the refused call's spend of P1 was rolled back")
		}
	})

	// One batch can move slots to different records' positions, as the grouped spend wave sends it.
	t.Run("one batch writes each rewrite's own target", func(t *testing.T) {
		p1, p2, child := laneRaceParents(t, ctx, store, 62, batch)

		spends, err := store.SpendInputsWithLanePosition(ctx, child, 101, pod9, 0, 1)
		require.NoError(t, err)

		first, second := lane.Pack(50, 5), lane.Pack(51, 6)
		require.NoError(t, rewriteErr(store.RewriteSlotLanePositions(ctx, []utxo.SlotLaneRewrite{
			{Spend: spends[0], From: pod9, To: first},
			{Spend: spends[1], From: pod9, To: second},
		})))
		require.Equal(t, [2]uint64{first, second}, slots(t, p1, p2))

		// A spend addressed by outpoint alone carries no output hash, so its rewrite is matched by
		// the spender. Another spender's rewrite of the same slot still writes nothing.
		byOutpoint, err := utxo.GetSpendsOutpointOnly(child)
		require.NoError(t, err)

		strangers, err := utxo.GetSpendsOutpointOnly(laneChild(t, p2, uint32(batch+1))) //nolint:gosec // a small test batch size
		require.NoError(t, err)

		strangers[0].TxID, strangers[0].Vout = byOutpoint[0].TxID, byOutpoint[0].Vout

		require.NoError(t, rewriteErr(store.RewriteSlotLanePositions(ctx, []utxo.SlotLaneRewrite{
			{Spend: byOutpoint[1], From: second, To: first},
			{Spend: strangers[0], From: first, To: pod9},
		})))
		require.Equal(t, [2]uint64{first, first}, slots(t, p1, p2))

		// An output nobody spent holds a shorter entry, and another input of the same spender is
		// another entry: each rewrite is skipped, not failed, and writes nothing.
		unspent, err := utxo.GetSpendsOutpointOnly(laneChild(t, p2, uint32(batch))) //nolint:gosec // a small test batch size
		require.NoError(t, err)

		otherInput := *byOutpoint[1]
		otherInput.TxID, otherInput.Vout = byOutpoint[0].TxID, byOutpoint[0].Vout

		require.NoError(t, rewriteErr(store.RewriteSlotLanePositions(ctx, []utxo.SlotLaneRewrite{
			{Spend: unspent[0], From: second, To: first},
			{Spend: &otherInput, From: first, To: pod9},
		})))
		require.Equal(t, [2]uint64{first, first}, slots(t, p1, p2))
	})

	// Two validators running at once, with their own positions, leave every slot at the record's
	// position, whichever order their spends, creates and rewrites land in.
	t.Run("two validators at once, 30 rounds", func(t *testing.T) {
		const rounds = 30

		positions := make([]uint64, 2*rounds)
		for i := range positions {
			positions[i] = lane.Pack(uint8(10+i%2), uint64(i)+1) //nolint:gosec // a small count
		}

		store.SetLanePositionSource(tests.NewScriptedLanePositions(positions...))
		t.Cleanup(func() { store.SetLanePositionSource(nil) })

		for round := range rounds {
			p1, p2, child := laneRaceParents(t, ctx, store, uint32(200+2*round), batch) //nolint:gosec // a small round

			var (
				wg   sync.WaitGroup
				errs [2]error
			)

			for pod := range errs {
				wg.Add(1)

				go func() {
					defer wg.Done()

					_, _, errs[pod] = store.SpendAndCreate(ctx, child, 101)
				}()
			}

			wg.Wait()

			created := 0

			for _, err := range errs {
				if err == nil {
					created++
				} else {
					require.ErrorIs(t, err, errors.ErrTxExists, "round %d", round)
				}
			}

			require.Equal(t, 1, created, "round %d", round)

			md, err := store.Get(ctx, child.TxIDChainHash(), fields.LanePosition)
			require.NoError(t, err)
			require.Equal(t, [2]uint64{md.LanePosition, md.LanePosition}, slots(t, p1, p2), "round %d: every slot names the record's position", round)
		}
	})

	// Validators held at the boundaries between their spends, creates and rewrites still converge.
	run := func(s utxo.SequentialStore, child *bt.Tx, position uint64) chan error {
		done := make(chan error, 1)

		go func() {
			_, _, err := utxo.SequentialSpendAndCreate(ctx, logger, s, child, 101, false, utxo.WithProposedLanePosition(position))
			done <- err
		}()

		return done
	}

	t.Run("one waits before its create while the other creates", func(t *testing.T) {
		p1, p2, child := laneRaceParents(t, ctx, store, 300, batch)

		pause, reached, release := gate()
		a := run(&gatedStore{Store: store, beforeCreate: pause}, child, pod3)
		<-reached

		require.NoError(t, <-run(store, child, pod9), "the other adopts pod 3's slots and creates")

		close(release)
		require.ErrorIs(t, <-a, errors.ErrTxExists)

		md, err := store.Get(ctx, child.TxIDChainHash(), fields.LanePosition)
		require.NoError(t, err)
		require.Equal(t, pod3, md.LanePosition)
		require.Equal(t, [2]uint64{pod3, pod3}, slots(t, p1, p2))
	})

	// A create that timed out may or may not have written its record; a retry with another proposal
	// converges on the first attempt's position either way.
	for _, committed := range []bool{false, true} {
		t.Run(fmt.Sprintf("a retry after a timed-out create, committed %v", committed), func(t *testing.T) {
			p1, p2, child := laneRaceParents(t, ctx, store, map[bool]uint32{false: 304, true: 306}[committed], batch)

			_, _, err := utxo.SequentialSpendAndCreate(ctx, logger, &timedOutCreateStore{Store: store, commit: committed}, child, 101, false,
				utxo.WithProposedLanePosition(pod3))
			require.ErrorIs(t, err, context.DeadlineExceeded)

			_, _, err = utxo.SequentialSpendAndCreate(ctx, logger, store, child, 101, false, utxo.WithProposedLanePosition(pod9))
			if committed {
				require.ErrorIs(t, err, errors.ErrTxExists)
			} else {
				require.NoError(t, err)
			}

			md, err := store.Get(ctx, child.TxIDChainHash(), fields.LanePosition)
			require.NoError(t, err)
			require.Equal(t, pod3, md.LanePosition)
			require.Equal(t, [2]uint64{pod3, pod3}, slots(t, p1, p2))
		})
	}

	// A create-first retry writes its record before its spends, so the record's position wins and
	// the slots the spend-first attempt wrote follow it, also when the retry spends by outpoint alone.
	for i, outpointOnly := range []bool{false, true} {
		t.Run(fmt.Sprintf("a create-first retry after a spend-first attempt that died before its create, by outpoint %v", outpointOnly), func(t *testing.T) {
			p1, p2, child := laneRaceParents(t, ctx, store, uint32(308+2*i), batch) //nolint:gosec // a small index

			_, _, err := utxo.SequentialSpendAndCreate(ctx, logger, &timedOutCreateStore{Store: store}, child, 101, false,
				utxo.WithProposedLanePosition(pod3))
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.Equal(t, [2]uint64{pod3, pod3}, slots(t, p1, p2))

			opts := []utxo.CreateOption{utxo.WithProposedLanePosition(pod9)}

			if outpointOnly {
				child, err = bt.NewTxFromBytes(child.Bytes())
				require.NoError(t, err)
				require.False(t, child.IsExtended())

				opts = append(opts, utxo.WithSkipUTXOHashCheck(true), utxo.WithSkipExtendedInputs(true))
			}

			_, _, err = utxo.SequentialSpendAndCreate(ctx, logger, store, child, 101, true, opts...)
			require.NoError(t, err)

			md, err := store.Get(ctx, child.TxIDChainHash(), fields.LanePosition)
			require.NoError(t, err)
			require.Equal(t, pod9, md.LanePosition)
			require.Equal(t, [2]uint64{pod9, pod9}, slots(t, p1, p2), "every slot names the record's position")
		})
	}

	t.Run("one waits before its rewrite while a third validation repairs", func(t *testing.T) {
		p1, p2, child := laneRaceParents(t, ctx, store, 302, batch)

		_, err := store.SpendInputsWithLanePosition(ctx, child, 101, pod9, 1)
		require.NoError(t, err)

		pause, reached, release := gate()
		a := run(&gatedStore{Store: store, beforeRewrite: pause}, child, pod3)
		<-reached

		require.ErrorIs(t, <-run(store, child, third), errors.ErrTxExists, "the third finds pod 3's record and moves P2's slot to it")
		require.Equal(t, [2]uint64{pod3, pod3}, slots(t, p1, p2))

		close(release)
		require.NoError(t, <-a, "pod 3's late rewrite writes the same bytes")
		require.Equal(t, [2]uint64{pod3, pod3}, slots(t, p1, p2))
	})

	t.Run("a pod killed before its last slot move", func(t *testing.T) {
		killedPodRepairs(t, ctx, logger, client, store, batch)
	})
}

// laneRace is a transaction T that spends P1, P2 (a page) and P3, for the tests of its owed slot
// moves.
type laneRace struct {
	parents [3]*bt.Tx
	child   *bt.Tx
}

// laneRaceWhere is each input's parent record and its output's offset in it: P2's output is on its
// first page.
var laneRaceWhere = [3]struct{ record, offset uint32 }{{0, 0}, {1, 1}, {0, 0}}

func newLaneRace(t *testing.T, ctx context.Context, store *teranodeaerospike.Store, seed uint32, batch int) laneRace {
	t.Helper()

	p1, p2, child := laneRaceParents(t, ctx, store, seed, batch)

	p3 := laneParent(t, seed+2, 1)
	_, err := store.Create(ctx, p3, 100, utxo.WithLanePosition(lane.Pack(2, uint64(seed+2))))
	require.NoError(t, err)

	require.NoError(t, child.FromUTXOs(&bt.UTXO{TxIDHash: p3.TxIDChainHash(), Vout: 0, LockingScript: p3.Outputs[0].LockingScript,
		Satoshis: p3.Outputs[0].Satoshis}))

	return laneRace{parents: [3]*bt.Tx{p1, p2, p3}, child: child}
}

// slots is the position each parent's slot for T's input holds.
func (r laneRace) slots(t *testing.T, client *uaerospike.Client, store *teranodeaerospike.Store) [3]uint64 {
	t.Helper()

	var out [3]uint64

	for i, p := range r.parents {
		v, ok := recordBin(t, client, store, p, laneRaceWhere[i].record, fields.SpendingLanePositions)
		require.True(t, ok)

		out[i] = slotLanes(t, v)[laneRaceWhere[i].offset]
	}

	return out
}

// killedPodRepairs kills pod 3 at each point between its create and its last slot move, then lets
// each repairer find what it left. T spends P1, P2 (a page) and P3; pod 9 spent P2 and P3 first, so
// pod 3 creates T at its own 41,000 with inputs 1 and 2 owed. Every repairer leaves every slot at
// 41,000; the debt goes once every listed slot is answered.
func killedPodRepairs(t *testing.T, ctx context.Context, logger ulogger.Logger, client *uaerospike.Client, store *teranodeaerospike.Store,
	batch int) {
	pod3, pod9, third := lane.Pack(7, 41_000), lane.Pack(13, 600), lane.Pack(21, 77)

	newRace := func(t *testing.T, seed uint32) laneRace {
		return newLaneRace(t, ctx, store, seed, batch)
	}

	slots := func(t *testing.T, r laneRace) [3]uint64 {
		t.Helper()

		return r.slots(t, client, store)
	}

	owed := func(t *testing.T, r laneRace) []uint32 {
		t.Helper()

		v, ok := recordBin(t, client, store, r.child, 0, fields.SlotMovesOwed)
		if !ok {
			return nil
		}

		list, isList := v.([]interface{})
		require.True(t, isList, "the owed bin is a list, got %T", v)

		out := make([]uint32, len(list))
		for i, e := range list {
			out[i] = uint32(e.(int)) //nolint:gosec,forcetypeassert // a test's small input index
		}

		return out
	}

	// pruner moves each listed slot that names another position, as checkUnminedSlots finds it: from
	// the parent's utxos entry, the slot it judged and the record's own position. A slot already moved
	// is never revisited, so its index stays listed.
	pruner := func(t *testing.T, r laneRace) {
		t.Helper()

		var slotsOwed []aeropruner.OwedSlot

		for _, in := range owed(t, r) {
			if got := slots(t, r)[in]; got != pod3 {
				v, ok := recordBin(t, client, store, r.parents[in], laneRaceWhere[in].record, fields.Utxos)
				require.True(t, ok)

				entry, isEntry := v.([]interface{})[laneRaceWhere[in].offset].([]byte)
				require.True(t, isEntry)

				slotsOwed = append(slotsOwed, aeropruner.OwedSlot{Parent: *r.parents[in].TxIDChainHash(),
					Output: r.child.Inputs[in].PreviousTxOutIndex, Entry: entry, From: got, To: pod3})
			}
		}

		require.NoError(t, store.MoveOwedSlots(ctx, slotsOwed))
	}

	scripted := func(t *testing.T, positions ...uint64) {
		store.SetLanePositionSource(tests.NewScriptedLanePositions(positions...))
		t.Cleanup(func() { store.SetLanePositionSource(nil) })
	}

	repairers := []struct {
		name   string
		repair func(t *testing.T, r laneRace)
		// lingers is whether a listed index whose slot was already moved stays listed.
		lingers bool
	}{
		{name: "a later validation", repair: func(t *testing.T, r laneRace) {
			scripted(t, third)

			_, _, err := store.SpendAndCreate(ctx, r.child, 101)
			if err != nil {
				require.ErrorIs(t, err, errors.ErrTxExists)
			}
		}},
		{name: "a below-checkpoint list's repeat", repair: func(t *testing.T, r laneRace) {
			scripted(t, third)

			results, err := store.SpendAndCreateMulti(ctx, []*bt.Tx{r.child}, 101, utxo.WithBelowCheckpoint())
			require.NoError(t, err)
			require.Contains(t, []utxo.SpendAndCreateMultiStatus{utxo.MultiTxCreated, utxo.MultiTxExisted}, results[0].Status, results[0].Err)
		}},
		{name: "two later validations at once", repair: func(t *testing.T, r laneRace) {
			scripted(t, third, lane.Pack(22, 78))

			var wg sync.WaitGroup

			errs := make([]error, 2)

			for i := range errs {
				wg.Add(1)

				go func() {
					defer wg.Done()

					_, _, errs[i] = store.SpendAndCreate(ctx, r.child, 101)
				}()
			}

			wg.Wait()

			for _, err := range errs {
				if err != nil {
					require.ErrorIs(t, err, errors.ErrTxExists)
				}
			}
		}},
		{name: "the pruner", repair: pruner, lingers: true},
	}

	for k, kill := range []struct {
		name string
		// moves and settles are how many of pod 3's slot moves and settled indexes land before it
		// dies, -1 for all; spendsOnly is a pod that dies before its create.
		moves, settles int
		spendsOnly     bool
		// leftSlots and leftOwed are what the kill leaves.
		leftSlots [3]uint64
		leftOwed  []uint32
	}{
		{name: "before its create", spendsOnly: true, leftSlots: [3]uint64{pod3, pod9, pod9}},
		{name: "after its create, before its moves", leftSlots: [3]uint64{pod3, pod9, pod9}, leftOwed: []uint32{1, 2}},
		{name: "partway through its moves", moves: 1, leftSlots: [3]uint64{pod3, pod3, pod9}, leftOwed: []uint32{1, 2}},
		{name: "after its moves, before it settles", moves: -1, leftSlots: [3]uint64{pod3, pod3, pod3}, leftOwed: []uint32{1, 2}},
		{name: "partway through its settle", moves: -1, settles: 1, leftSlots: [3]uint64{pod3, pod3, pod3}, leftOwed: []uint32{2}},
		{name: "never, the control", moves: -1, settles: -1, leftSlots: [3]uint64{pod3, pod3, pod3}},
	} {
		for j, repairer := range repairers {
			if kill.spendsOnly && repairer.lingers {
				continue // no record: nothing for the pruner to read
			}

			t.Run(kill.name+", then "+repairer.name, func(t *testing.T) {
				r := newRace(t, uint32(400+40*k+4*j)) //nolint:gosec // small indexes

				_, err := store.SpendInputsWithLanePosition(ctx, r.child, 101, pod9, 1, 2)
				require.NoError(t, err)

				if kill.spendsOnly {
					_, err = store.SpendInputsWithLanePosition(ctx, r.child, 101, pod3, 0)
				} else {
					_, _, err = utxo.SequentialSpendAndCreate(ctx, logger, &killedStore{Store: store, moves: kill.moves, settles: kill.settles}, r.child, 101, false,
						utxo.WithProposedLanePosition(pod3))
				}

				require.NoError(t, err)
				require.Equal(t, kill.leftSlots, slots(t, r), "what the kill leaves in the slots")

				if !kill.spendsOnly {
					require.Equal(t, kill.leftOwed, owed(t, r), "what the kill leaves owed")
				}

				repairer.repair(t, r)

				md, err := store.Get(ctx, r.child.TxIDChainHash(), fields.LanePosition)
				require.NoError(t, err)
				require.Equal(t, pod3, md.LanePosition)
				require.Equal(t, [3]uint64{pod3, pod3, pod3}, slots(t, r), "every slot names T at its record's position")

				var stillOwed []uint32

				if repairer.lingers {
					for _, in := range kill.leftOwed {
						if kill.leftSlots[in] == pod3 {
							stillOwed = append(stillOwed, in)
						}
					}
				}

				require.Equal(t, stillOwed, owed(t, r), "the debt goes once its slots are answered")
			})
		}
	}

	// The pruner never brings back a parent today's rule deleted: the move finds no record, and the
	// debt is settled, since the slot is gone with it.
	t.Run("the pruner's move on a deleted parent writes nothing", func(t *testing.T) {
		r := newRace(t, 700)

		_, err := store.SpendInputsWithLanePosition(ctx, r.child, 101, pod9, 1, 2)
		require.NoError(t, err)
		_, _, err = utxo.SequentialSpendAndCreate(ctx, logger, &killedStore{Store: store}, r.child, 101, false, utxo.WithProposedLanePosition(pod3))
		require.NoError(t, err)

		v, ok := recordBin(t, client, store, r.parents[2], 0, fields.Utxos)
		require.True(t, ok)

		entry, isEntry := v.([]interface{})[0].([]byte)
		require.True(t, isEntry)

		p3Key, kErr := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(r.parents[2].TxIDChainHash(), 0))
		require.NoError(t, kErr)

		_, kErr = client.Delete(nil, p3Key)
		require.NoError(t, kErr)

		require.NoError(t, store.MoveOwedSlots(ctx, []aeropruner.OwedSlot{{Parent: *r.parents[2].TxIDChainHash(), Output: 0, Entry: entry, From: pod9, To: pod3}}))

		exists, kErr := client.Exists(nil, p3Key)
		require.NoError(t, kErr)
		require.False(t, exists, "the deleted parent stays deleted")
		require.Equal(t, []uint32{1}, owed(t, r), "the deleted parent's slot is settled, P2's is still owed")
	})

	// A settle names the position the moves went to; a record holding another, as one deleted and
	// created again, keeps its list.
	t.Run("a settle for another position leaves the list", func(t *testing.T) {
		r := newRace(t, 720)

		_, err := store.SpendInputsWithLanePosition(ctx, r.child, 101, pod9, 1, 2)
		require.NoError(t, err)
		_, _, err = utxo.SequentialSpendAndCreate(ctx, logger, &killedStore{Store: store}, r.child, 101, false, utxo.WithProposedLanePosition(pod3))
		require.NoError(t, err)

		require.NoError(t, store.SettleSlotLaneMoves(ctx, r.child.TxIDChainHash(), pod9, utxo.OwedSlotMoves{Inputs: []uint32{1, 2}}))
		require.Equal(t, []uint32{1, 2}, owed(t, r))

		require.NoError(t, store.SettleSlotLaneMoves(ctx, r.child.TxIDChainHash(), pod3, utxo.OwedSlotMoves{Inputs: []uint32{2, 5}}))
		require.Equal(t, []uint32{1}, owed(t, r), "an index it does not hold is ignored")
	})

	// A move whose entry names another spender, as a slot reused after T's spend was undone, is
	// filtered out and its slot left as it is.
	t.Run("the pruner leaves a slot another spender holds", func(t *testing.T) {
		r := newRace(t, 710)

		_, err := store.SpendInputsWithLanePosition(ctx, r.child, 101, pod9, 1, 2)
		require.NoError(t, err)
		_, _, err = utxo.SequentialSpendAndCreate(ctx, logger, &killedStore{Store: store}, r.child, 101, false, utxo.WithProposedLanePosition(pod3))
		require.NoError(t, err)

		v, ok := recordBin(t, client, store, r.parents[2], 0, fields.Utxos)
		require.True(t, ok)

		entry := slices.Clone(v.([]interface{})[0].([]byte)) //nolint:forcetypeassert // the spent entry
		entry[2*chainhash.HashSize] ^= 1                     // another input index

		require.NoError(t, store.MoveOwedSlots(ctx, []aeropruner.OwedSlot{{Parent: *r.parents[2].TxIDChainHash(), Output: 0, Entry: entry, From: pod9, To: pod3}}))
		require.Equal(t, [3]uint64{pod3, pod9, pod9}, slots(t, r), "nothing moved")
		require.Equal(t, []uint32{1, 2}, owed(t, r))
	})

	// A move whose slot changed since the pruner read it, as one spent again at a third position, is
	// refused and stays owed, so a later pass that reads the slot again moves it.
	t.Run("a move the filter refuses stays owed", func(t *testing.T) {
		r := newRace(t, 730)

		_, err := store.SpendInputsWithLanePosition(ctx, r.child, 101, pod9, 1, 2)
		require.NoError(t, err)
		_, _, err = utxo.SequentialSpendAndCreate(ctx, logger, &killedStore{Store: store}, r.child, 101, false, utxo.WithProposedLanePosition(pod3))
		require.NoError(t, err)

		v, ok := recordBin(t, client, store, r.parents[2], 0, fields.Utxos)
		require.True(t, ok)

		entry, isEntry := v.([]interface{})[0].([]byte)
		require.True(t, isEntry)

		move := aeropruner.OwedSlot{Parent: *r.parents[2].TxIDChainHash(), Output: 0, Entry: entry, From: lane.Pack(22, 5), To: pod3}
		require.NoError(t, store.MoveOwedSlots(ctx, []aeropruner.OwedSlot{move}))
		require.Equal(t, [3]uint64{pod3, pod9, pod9}, slots(t, r), "nothing moved")
		require.Equal(t, []uint32{1, 2}, owed(t, r), "the refused move is still owed")

		move.From = pod9
		require.NoError(t, store.MoveOwedSlots(ctx, []aeropruner.OwedSlot{move}))
		require.Equal(t, [3]uint64{pod3, pod9, pod3}, slots(t, r))
		require.Equal(t, []uint32{1}, owed(t, r))
	})
}

// errKilled is what a killed pod's store calls answer: nothing it would send from there reaches the
// store.
var errKilled = errors.NewServiceUnavailableError("the pod was killed")

// killedStore is a validator pod that dies between its create and its last slot move: moves of its
// slot moves land, then it dies; or it makes all of them (-1) and settles settles indexes (-1: all)
// first. The zero value dies right after its create.
type killedStore struct {
	*teranodeaerospike.Store
	moves, settles int
}

func (k *killedStore) RewriteSlotLanePositions(ctx context.Context, rewrites []utxo.SlotLaneRewrite) (bool, error) {
	if k.moves < 0 {
		return k.Store.RewriteSlotLanePositions(ctx, rewrites)
	}

	if k.moves > 0 {
		_, _ = k.Store.RewriteSlotLanePositions(ctx, rewrites[:min(k.moves, len(rewrites))])
	}

	return false, errKilled
}

func (k *killedStore) SettleSlotLaneMoves(ctx context.Context, txid *chainhash.Hash, position uint64, moved utxo.OwedSlotMoves) error {
	if k.settles < 0 {
		return k.Store.SettleSlotLaneMoves(ctx, txid, position, moved)
	}

	if k.settles > 0 {
		_ = k.Store.SettleSlotLaneMoves(ctx, txid, position, utxo.OwedSlotMoves{Inputs: moved.Inputs[:min(k.settles, len(moved.Inputs))]})
	}

	return errKilled
}

// A below-checkpoint list's combined call proposes its bulk-taken position: another validator's
// spend of its first input wins, the list's own burns, and the in-list child's copy follows.
// Not parallel: it reads the process-wide burned position counter.
func TestBelowCheckpointListAdoptsTheFirstInputsLanePosition(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	client, store, _, deferFn := initAerospike(t, tSettings, logger)
	t.Cleanup(deferFn)

	batch := tSettings.UtxoStore.UtxoBatchSize
	p1, p2, tx := laneRaceParents(t, ctx, store, 70, batch)
	child := laneChild(t, tx, 0)

	pod9 := lane.Pack(13, 600)

	_, err := store.SpendInputsWithLanePosition(ctx, tx, 101, pod9, 0)
	require.NoError(t, err)

	listT, listChild := lane.Pack(202, 70), lane.Pack(202, 71)
	store.SetLanePositionSource(tests.NewScriptedLanePositions(listT, listChild))
	t.Cleanup(func() { store.SetLanePositionSource(nil) })

	before := tests.ReadLaneBurns(t, "aerospike")

	results, err := store.SpendAndCreateMulti(ctx, []*bt.Tx{tx, child}, 101, utxo.WithBelowCheckpoint(),
		utxo.WithCaller(utxo.CallerBlockValidation))
	require.NoError(t, err)

	for _, r := range results {
		require.NoError(t, r.Err)
		require.Equal(t, utxo.MultiTxCreated, r.Status)
	}

	require.Equal(t, pod9, results[0].Meta.LanePosition, "the combined call adopted the first input's slot position")

	v1, _ := recordBin(t, client, store, p1, 0, fields.SpendingLanePositions)
	v2, _ := recordBin(t, client, store, p2, 1, fields.SpendingLanePositions)
	require.Equal(t, pod9, slotLanes(t, v1)[0])
	require.Equal(t, pod9, slotLanes(t, v2)[1], "the list's own spend of P2 was rewritten")

	v, ok := recordBin(t, client, store, tx, 0, fields.SpendingLanePositions)
	require.True(t, ok)
	require.Equal(t, listChild, slotLanes(t, v)[0], "the child's own position, pinned")

	copied, ok := recordBin(t, client, store, child, 0, fields.ParentLanePositions)
	require.True(t, ok)
	require.Equal(t, []interface{}{int(lane.ToSigned(pod9))}, copied, "the child's copy follows its parent's adopted position")

	require.Equal(t, tests.LaneBurns{utxo.LaneBurnAdopted + "/block_validation": 1}, tests.ReadLaneBurns(t, "aerospike").Since(before),
		"the list's own position for the transaction is counted burned, once")

	// A transaction an earlier attempt stored is spent with its record's position, and a slot another
	// validator spent first follows it.
	q1, q2, stored := laneRaceParents(t, ctx, store, 74, batch)
	storedOwn := lane.Pack(202, 90)

	_, err = store.Create(ctx, stored, 101, utxo.WithLanePosition(storedOwn))
	require.NoError(t, err)

	_, err = store.SpendInputsWithLanePosition(ctx, stored, 101, pod9, 0)
	require.NoError(t, err)

	store.SetLanePositionSource(tests.NewScriptedLanePositions(lane.Pack(202, 91)))

	results, err = store.SpendAndCreateMulti(ctx, []*bt.Tx{stored}, 101, utxo.WithBelowCheckpoint())
	require.NoError(t, err)
	require.Equal(t, utxo.MultiTxExisted, results[0].Status)

	v1, _ = recordBin(t, client, store, q1, 0, fields.SpendingLanePositions)
	v2, _ = recordBin(t, client, store, q2, 1, fields.SpendingLanePositions)
	require.Equal(t, [2]uint64{storedOwn, storedOwn}, [2]uint64{slotLanes(t, v1)[0], slotLanes(t, v2)[1]})

	// A chained child is created in the first wave and spent in the second: an input another
	// validator spent first follows the child's record position.
	grandparent := laneParent(t, 76, 1)
	store.SetLanePositionSource(tests.NewScriptedLanePositions(lane.Pack(202, 95)))
	_, _, err = store.SpendAndCreate(ctx, grandparent, 100, utxo.WithCreateOnly())
	require.NoError(t, err)

	parent := laneChild(t, grandparent, 0)
	require.NoError(t, parent.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 500))

	store.SetLanePositionSource(tests.NewScriptedLanePositions(lane.Pack(202, 92)))
	_, _, err = store.SpendAndCreate(ctx, parent, 100)
	require.NoError(t, err)

	chained := laneChild(t, parent, 1)
	_, err = store.SpendInputsWithLanePosition(ctx, chained, 101, pod9, 0)
	require.NoError(t, err)

	store.SetLanePositionSource(tests.NewScriptedLanePositions(lane.Pack(202, 93), lane.Pack(202, 94)))

	results, err = store.SpendAndCreateMulti(ctx, []*bt.Tx{parent, chained}, 101, utxo.WithBelowCheckpoint())
	require.NoError(t, err)
	require.Equal(t, utxo.MultiTxCreated, results[1].Status)

	v, ok = recordBin(t, client, store, parent, 0, fields.SpendingLanePositions)
	require.True(t, ok)
	require.Equal(t, results[1].Meta.LanePosition, slotLanes(t, v)[1], "the second wave moved the slot to the child's record position")

	// A parent that adopts another validator's position leaves its chained child's copy naming the
	// list's; when the child's spend answers nothing to confirm it, the copy is removed.
	grandparent2 := laneParent(t, 77, 1)
	store.SetLanePositionSource(tests.NewScriptedLanePositions(lane.Pack(202, 96)))
	_, _, err = store.SpendAndCreate(ctx, grandparent2, 100, utxo.WithCreateOnly())
	require.NoError(t, err)

	adopting := laneChild(t, grandparent2, 0)
	_, err = store.SpendInputsWithLanePosition(ctx, adopting, 101, pod9, 0)
	require.NoError(t, err)

	unconfirmed := laneChild(t, adopting, 0)

	store.SetLanePositionSource(tests.NewScriptedLanePositions(lane.Pack(202, 97), lane.Pack(202, 98)))

	// The child's second-wave spend times out, so it answers nothing.
	failing := &failingSpendStore{Store: store, fail: *unconfirmed.TxIDChainHash()}
	results, _ = utxo.DefaultSpendAndCreateMulti(ctx, failing, utxo.UniformSpendAndCreateMultiWidths(2), []*bt.Tx{adopting, unconfirmed}, 101,
		utxo.WithBelowCheckpoint())
	require.Equal(t, pod9, results[0].Meta.LanePosition, "the parent adopted the other validator's position")
	require.NotEqual(t, utxo.MultiTxCreated, results[1].Status)

	_, err = store.Get(ctx, unconfirmed.TxIDChainHash(), fields.LanePosition)
	require.NoError(t, err, "the child's record stays")

	_, ok = recordBin(t, client, store, unconfirmed, 0, fields.ParentLanePositions)
	require.False(t, ok, "the copy naming a position the parent never held is removed")
}

// timedOutCreateStore answers every create with a deadline error, after writing it when commit is set.
type timedOutCreateStore struct {
	*teranodeaerospike.Store
	commit bool
}

func (s *timedOutCreateStore) Create(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (*meta.Data, error) {
	if s.commit {
		if _, err := s.Store.Create(ctx, tx, blockHeight, opts...); err != nil {
			return nil, err
		}
	}

	return nil, context.DeadlineExceeded
}

// failingSpendStore fails the grouped spend of one transaction without sending it, as a timeout would.
type failingSpendStore struct {
	*teranodeaerospike.Store
	fail chainhash.Hash
}

func (s *failingSpendStore) SpendMulti(ctx context.Context, txs []*bt.Tx, height uint32, positions []uint64, opts ...utxo.CreateOption) []utxo.SpendMultiResult {
	for _, tx := range txs {
		if tx.TxIDChainHash().IsEqual(&s.fail) {
			out := make([]utxo.SpendMultiResult, len(txs))
			for k := range out {
				out[k].Err = errors.NewServiceUnavailableError("injected timeout")
			}

			return out
		}
	}

	return s.Store.SpendMulti(ctx, txs, height, positions, opts...)
}

// The expression spend route writes no slot position, and a repeat it hands to Lua answers an empty
// slot, which takes no part in adoption: two validators racing there create as before, the first
// create's position held by the record, with no rewrite and no error.
func TestTwoValidatorsOnTheExpressionSpendRoute(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.UtxoBatchSize = 1
	tSettings.Aerospike.EnableSpendFilterExpressions = true

	client, store, _, deferFn := initAerospike(t, tSettings, logger)
	t.Cleanup(deferFn)

	p1, _, child := laneRaceParents(t, ctx, store, 80, 1)
	pod3, pod9 := lane.Pack(7, 41_000), lane.Pack(13, 600)

	_, err := store.SpendInputsWithLanePosition(ctx, child, 101, pod9, 0)
	require.NoError(t, err)

	_, ok := recordBin(t, client, store, p1, 0, fields.SpendingLanePositions)
	require.False(t, ok, "the expression route writes no slot")

	store.SetLanePositionSource(tests.NewScriptedLanePositions(pod3))
	t.Cleanup(func() { store.SetLanePositionSource(nil) })

	md, _, err := store.SpendAndCreate(ctx, child, 101)
	require.NoError(t, err)
	require.Equal(t, pod3, md.LanePosition, "an empty slot is not adopted")

	_, ok = recordBin(t, client, store, p1, 0, fields.SpendingLanePositions)
	require.False(t, ok, "nothing was rewritten")
}

// BenchmarkSpendAndCreateMultiBelowCheckpointLanePosition is one below-checkpoint list of 16
// transactions per op at shadow, each spending a fresh parent output, with no race: the list's
// positions are proposals that no slot contradicts, so the list path must cost what it did.
func BenchmarkSpendAndCreateMultiBelowCheckpointLanePosition(b *testing.B) {
	const listSize = 16

	tSettings := test.CreateBaseTestSettings(b)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	store, ctx, deferFn := initAerospikeBench(b, tSettings, ulogger.NewErrorTestLogger(b))
	defer deferFn()

	positions := make([]uint64, b.N*listSize)
	for i := range positions {
		positions[i] = lane.Pack(9, uint64(i)+1) //nolint:gosec // i counts up from 0
	}

	store.SetLanePositionSource(tests.NewScriptedLanePositions(positions...))
	defer store.SetLanePositionSource(nil)

	lists := make([][]*bt.Tx, b.N)

	for i := range lists {
		lists[i] = make([]*bt.Tx, listSize)

		for k := range listSize {
			n := i*listSize + k

			parent := bt.NewTx()
			parent.LockTime = teranodeaerospike.NextUniqueLockTime()
			require.NoError(b, parent.From("00000000000000000000000000000000000000000000000000000000000000ac", uint32(n), //nolint:gosec // a small count
				"76a914000000000000000000000000000000000000000088ac", 1_000_000))
			require.NoError(b, parent.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1_000))

			_, err := store.Create(ctx, parent, 100, utxo.WithLanePosition(lane.Pack(8, uint64(n)+1))) //nolint:gosec // a small count
			require.NoError(b, err)

			child := bt.NewTx()
			require.NoError(b, child.FromUTXOs(&bt.UTXO{
				TxIDHash:      parent.TxIDChainHash(),
				Vout:          0,
				LockingScript: parent.Outputs[0].LockingScript,
				Satoshis:      parent.Outputs[0].Satoshis,
			}))
			require.NoError(b, child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 500))
			lists[i][k] = child
		}
	}

	b.ReportAllocs()
	b.ResetTimer()

	for i := range lists {
		results, err := store.SpendAndCreateMulti(ctx, lists[i], 101, utxo.WithBelowCheckpoint())
		if err != nil {
			b.Fatalf("list %d: %v", i, err)
		}

		for _, r := range results {
			if r.Err != nil {
				b.Fatalf("list %d: %v", i, r.Err)
			}
		}
	}
}

// laneRaceCounters sums the race repair counters: repeats, rewrites and adoptions, every label.
func laneRaceCounters(t *testing.T) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	var sum float64

	for _, family := range families {
		switch family.GetName() {
		case "teranode_lane_slot_repeats_total", "teranode_lane_slot_rewrites_total", "teranode_lane_adoptions_total":
			for _, m := range family.GetMetric() {
				sum += m.GetCounter().GetValue()
			}
		}
	}

	return sum
}

// With no race no spend is a repeat: a spend and create and a below-checkpoint list of new
// transactions count no repeat, rewrite or adoption.
// Not parallel: it reads process-wide counters.
func TestNoRaceSendsNothingExtra(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	_, store, _, deferFn := initAerospike(t, tSettings, logger)
	t.Cleanup(deferFn)

	batch := tSettings.UtxoStore.UtxoBatchSize
	_, _, child := laneRaceParents(t, ctx, store, 90, batch)
	_, _, listTx := laneRaceParents(t, ctx, store, 92, batch)

	store.SetLanePositionSource(tests.NewScriptedLanePositions(lane.Pack(7, 1), lane.Pack(7, 2)))
	t.Cleanup(func() { store.SetLanePositionSource(nil) })

	before := laneRaceCounters(t)

	_, _, err := store.SpendAndCreate(ctx, child, 101)
	require.NoError(t, err)

	_, err = store.SpendAndCreateMulti(ctx, []*bt.Tx{listTx}, 101, utxo.WithBelowCheckpoint())
	require.NoError(t, err)

	require.InDelta(t, before, laneRaceCounters(t), 0, "no repeat, rewrite or adoption")
}

// gatedStore pauses a validator at a stage boundary: before its create or before its slot rewrite.
type gatedStore struct {
	*teranodeaerospike.Store
	beforeCreate, beforeRewrite func()
}

func (g *gatedStore) Create(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (*meta.Data, error) {
	if g.beforeCreate != nil {
		g.beforeCreate()
	}

	return g.Store.Create(ctx, tx, blockHeight, opts...)
}

func (g *gatedStore) RewriteSlotLanePositions(ctx context.Context, rewrites []utxo.SlotLaneRewrite) (bool, error) {
	if g.beforeRewrite != nil {
		g.beforeRewrite()
	}

	return g.Store.RewriteSlotLanePositions(ctx, rewrites)
}

// gate returns a pause that signals reached and waits for release, once.
func gate() (pause func(), reached, release chan struct{}) {
	reached, release = make(chan struct{}), make(chan struct{})
	once := sync.Once{}

	return func() {
		once.Do(func() {
			close(reached)
			<-release
		})
	}, reached, release
}

// A page takes its master's lane position from the clear that makes it spendable, and no later
// clear writes one, so a clear that cannot read the position clears nothing and a repeat finishes it.
func TestPagesTakeTheMastersLanePosition(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
	tSettings.UtxoStore.UtxoBatchSize = 4

	client, store, _, deferFn := initAerospike(t, tSettings, logger)
	t.Cleanup(deferFn)

	position := lane.Pack(203, 11)
	store.SetLanePositionSource(tests.NewScriptedLanePositions(position))
	t.Cleanup(func() { store.SetLanePositionSource(nil) })

	requireCreating := func(t *testing.T, tx *bt.Tx) {
		t.Helper()

		for idx := uint32(0); idx < 3; idx++ {
			_, creating := recordBin(t, client, store, tx, idx, fields.Creating)
			require.True(t, creating, "record %d stays creating", idx)
		}
	}

	requireCleared := func(t *testing.T, tx *bt.Tx) {
		t.Helper()

		for idx := uint32(0); idx < 3; idx++ {
			_, creating := recordBin(t, client, store, tx, idx, fields.Creating)
			require.False(t, creating, "record %d", idx)

			v, ok := recordBin(t, client, store, tx, idx, fields.LanePosition)
			require.True(t, ok, "record %d holds a position", idx)
			require.Equal(t, int(lane.ToSigned(position)), v, "record %d", idx)
		}
	}

	t.Run("a finalize whose master read fails", func(t *testing.T) {
		tx := laneParent(t, 41, 10)
		md, err := store.Create(ctx, tx, 100, utxo.WithCreating(true), utxo.WithLanePosition(position))
		require.NoError(t, err)

		store.FailMasterRead()
		t.Cleanup(store.RestoreMasterRead)

		for range 2 {
			require.ErrorIs(t, store.FinalizeTransaction(ctx, tx, md.Attempt, md.Attempt), errors.ErrStorageError)
			requireCreating(t, tx)
		}

		store.RestoreMasterRead()

		require.NoError(t, store.FinalizeTransaction(ctx, tx, md.Attempt, md.Attempt))
		requireCleared(t, tx)
	})

	// half stores a transaction of three records whose clear failed, so all keep creating: the
	// state a duplicate create finishes. It takes position from the source.
	half := func(t *testing.T, seed uint32) *bt.Tx {
		t.Helper()

		parent := laneParent(t, seed, 1)
		_, err := store.Create(ctx, parent, 100, utxo.WithLanePosition(lane.Pack(203, 10)))
		require.NoError(t, err)

		child := laneChild(t, parent, 0)
		for range 9 {
			require.NoError(t, child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1))
		}

		// The repeats take positions of their own, which no record ends up holding.
		positions := make([]uint64, 0, 11)
		positions = append(positions, position)
		for place := range uint64(10) {
			positions = append(positions, lane.Pack(203, 20+place))
		}

		store.SetLanePositionSource(tests.NewScriptedLanePositions(positions...))

		store.FailChildAdoption(true)
		_, _, err = store.SpendAndCreate(ctx, child, 101)
		store.RestoreBatchOperate()
		require.NoError(t, err)
		requireCreating(t, child)

		return child
	}

	requireSpendAnswersPosition := func(t *testing.T, tx *bt.Tx) {
		t.Helper()

		spends, err := store.SpendWithLanePosition(ctx, laneChild(t, tx, 5), 101, lane.Pack(9, 3), utxo.IgnoreFlags{})
		require.NoError(t, err)
		require.Len(t, spends, 1)
		require.Equal(t, position, spends[0].ParentLanePosition)
	}

	t.Run("a duplicate create finishes the pages", func(t *testing.T) {
		tx := half(t, 42)

		_, _, err := store.SpendAndCreate(ctx, tx, 101)
		require.ErrorIs(t, err, errors.ErrTxExists)

		requireCleared(t, tx)
		requireSpendAnswersPosition(t, tx)
	})

	t.Run("a duplicate create whose master read fails", func(t *testing.T) {
		tx := half(t, 43)

		store.FailMasterRead()
		t.Cleanup(store.RestoreMasterRead)

		for range 2 {
			_, _, err := store.SpendAndCreate(ctx, tx, 101, utxo.WithCreateOnly())
			require.ErrorIs(t, err, errors.ErrTxExists)
			requireCreating(t, tx)
		}

		// A create that carries mined block info is not told the transaction is there to be used.
		_, _, err := store.SpendAndCreate(ctx, tx, 101, utxo.WithCreateOnly(), utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 5, BlockHeight: 101}))
		require.ErrorIs(t, err, errors.ErrStorageError)
		require.NotErrorIs(t, err, errors.ErrTxExists)
		requireCreating(t, tx)

		// A create that spends goes on to finalize the record, which cannot read the position either.
		_, _, err = store.SpendAndCreate(ctx, tx, 101)
		require.ErrorIs(t, err, errors.ErrStorageError)
		requireCreating(t, tx)

		store.RestoreMasterRead()

		_, _, err = store.SpendAndCreate(ctx, tx, 101, utxo.WithCreateOnly())
		require.ErrorIs(t, err, errors.ErrTxExists)

		requireCleared(t, tx)
		requireSpendAnswersPosition(t, tx)
	})

	t.Run("at off a duplicate create whose master read fails still clears", func(t *testing.T) {
		tx := half(t, 44)

		atLaneStep(t, tSettings, settings.LaneMigrationOff)
		store.FailMasterRead()
		t.Cleanup(store.RestoreMasterRead)

		_, _, err := store.SpendAndCreate(ctx, tx, 101, utxo.WithCreateOnly())
		require.ErrorIs(t, err, errors.ErrTxExists)

		for idx := uint32(0); idx < 3; idx++ {
			_, creating := recordBin(t, client, store, tx, idx, fields.Creating)
			require.False(t, creating, "record %d", idx)
		}
	})
}
