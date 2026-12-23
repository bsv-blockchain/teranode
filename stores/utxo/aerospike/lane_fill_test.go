package aerospike_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	teranode_aerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lane/audit"
	"github.com/bsv-blockchain/teranode/util/lane/backfill"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/stretchr/testify/require"
)

// spendingTx spends output 0 of each parent.
func spendingTx(t *testing.T, parents ...*bt.Tx) *bt.Tx {
	t.Helper()

	tx := bt.NewTx()

	for _, p := range parents {
		require.NoError(t, tx.FromUTXOs(&bt.UTXO{TxIDHash: p.TxIDChainHash(), Vout: 0, LockingScript: p.Outputs[0].LockingScript, Satoshis: p.Outputs[0].Satoshis}))
	}

	require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 500))

	return tx
}

// The conversion's fill on one store holding a record of every kind it fills or cannot fill. A dry
// run writes nothing; a run stopped after half the partitions and run again fills every record once;
// a repeat writes nothing.
func TestFillLaneCoverage(t *testing.T) {
	// Not parallel: it lowers the parent copy limit, which every create in the package reads.
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	client, store, ctx, _ := initAerospikeOnOwnSet(t, tSettings)
	batch := store.GetUtxoBatchSize()

	// Every parent below spends an output no store holds, so it carries a copy of its own.
	stub := utxo.WithParentLanePositions([]uint64{lane.Pack(1, 1)})

	create := func(tx *bt.Tx, opts ...utxo.CreateOption) {
		t.Helper()

		_, err := store.Create(ctx, tx, 100, opts...)
		require.NoError(t, err)
	}

	spend := func(tx *bt.Tx, position uint64) {
		t.Helper()

		var err error
		if position == lane.None {
			_, err = store.Spend(ctx, tx, 101)
		} else {
			_, err = store.SpendWithLanePosition(ctx, tx, 101, position, utxo.IgnoreFlags{})
		}

		require.NoError(t, err)
	}

	// A record spent at off has no slot bin at all; its spender holds a position.
	offParent := laneParent(t, 1, 1)
	create(offParent, utxo.WithLanePosition(lane.Pack(7, 1)), stub)
	offSpender := laneChild(t, offParent, 0)
	create(offSpender, utxo.WithLanePosition(lane.Pack(7, 2)), utxo.WithParentLanePositions([]uint64{lane.Pack(7, 1)}))
	spend(offSpender, lane.None)

	// A slot bin shorter than the output: output 0 spent with a position, output 2 at off.
	shortParent := laneParent(t, 2, 3)
	create(shortParent, utxo.WithLanePosition(lane.Pack(7, 3)), stub)
	first, third := laneChild(t, shortParent, 0), laneChild(t, shortParent, 2)
	create(first, utxo.WithLanePosition(lane.Pack(7, 4)), utxo.WithParentLanePositions([]uint64{lane.Pack(7, 3)}))
	create(third, utxo.WithLanePosition(lane.Pack(7, 5)), utxo.WithParentLanePositions([]uint64{lane.Pack(7, 3)}))
	spend(first, lane.Pack(7, 4))
	spend(third, lane.None)

	// A spender legacy pruning deleted: no record.
	prunedParent := laneParent(t, 3, 1)
	create(prunedParent, utxo.WithLanePosition(lane.Pack(7, 6)), stub)
	spend(laneChild(t, prunedParent, 0), lane.None)

	// A spender whose record holds no position, and whose parent copy is missing but fillable.
	unpositionedParent := laneParent(t, 4, 1)
	create(unpositionedParent, utxo.WithLanePosition(lane.Pack(7, 7)), stub)
	unpositioned := laneChild(t, unpositionedParent, 0)
	create(unpositioned)
	spend(unpositioned, lane.None)

	// An output on a page record, spent at off.
	pageParent := laneParent(t, 5, batch+1)
	create(pageParent, utxo.WithLanePosition(lane.Pack(7, 8)), stub)
	pageSpender := laneChild(t, pageParent, uint32(batch)) //nolint:gosec // a small test batch size
	create(pageSpender, utxo.WithLanePosition(lane.Pack(7, 9)), utxo.WithParentLanePositions([]uint64{lane.Pack(7, 8)}))
	spend(pageSpender, lane.None)

	// Missing parent copies: two positioned parents (filled, in input order), a parent gone (filled
	// with the conversion marker), a parent gone beside one without a position, a parent without a
	// position, three parents over a limit of two, and no stored inputs.
	parentA, parentB := laneParent(t, 6, 1), laneParent(t, 7, 1)
	create(parentA, utxo.WithLanePosition(lane.Pack(8, 1)), stub)
	create(parentB, utxo.WithLanePosition(lane.Pack(8, 2)), stub)
	copyChild := spendingTx(t, parentB, parentA)
	create(copyChild, utxo.WithLanePosition(lane.Pack(8, 3)))
	orphan := laneChild(t, laneParent(t, 8, 1), 0)
	create(orphan, utxo.WithLanePosition(lane.Pack(8, 4)))
	orphanUnpositioned := spendingTx(t, laneParent(t, 13, 1), unpositioned)
	create(orphanUnpositioned, utxo.WithLanePosition(lane.Pack(8, 11)))
	unpositionedChild := laneChild(t, unpositioned, 0)
	create(unpositionedChild, utxo.WithLanePosition(lane.Pack(8, 5)))
	wide := spendingTx(t, parentA, parentB, offSpender)
	create(wide, utxo.WithLanePosition(lane.Pack(8, 6)))

	bodiless := chainhash.HashH([]byte(t.Name() + " bodiless"))
	bodilessKey, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), bodiless[:])
	require.NoError(t, err)
	require.NoError(t, client.Put(nil, bodilessKey, aerospike.BinMap{
		fields.TxID.String():         bodiless[:],
		fields.IsCoinbase.String():   false,
		fields.Utxos.String():        []interface{}{},
		fields.LanePosition.String(): lane.ToSigned(lane.Pack(8, 7)),
		"noBody":                     true, // as utxostore_skipTxBodyBelowCheckpoint writes it
	}))

	// Parent copies read from an external transaction kept whole, and from a trimmed external
	// record's input references (utxostore_trimExternalBelowCheckpoint), with no file at all.
	externalChild := spendingTx(t, parentB, parentA)
	for range batch {
		require.NoError(t, externalChild.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1))
	}
	create(externalChild, utxo.WithLanePosition(lane.Pack(8, 8)))
	external, _ := recordBin(t, client, store, externalChild, 0, fields.External)
	require.Equal(t, true, external)

	trimmed := chainhash.HashH([]byte(t.Name() + " trimmed"))
	trimmedKey, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), trimmed[:])
	require.NoError(t, err)

	reference := func(p *bt.Tx, vout uint32) []byte {
		return binary.LittleEndian.AppendUint32(p.TxIDChainHash().CloneBytes(), vout)
	}
	require.NoError(t, client.Put(nil, trimmedKey, aerospike.BinMap{
		fields.TxID.String():         trimmed[:],
		fields.IsCoinbase.String():   false,
		fields.External.String():     true,
		fields.Inputs.String():       []interface{}{reference(parentA, 0), reference(parentB, 0)},
		fields.Utxos.String():        []interface{}{},
		fields.LanePosition.String(): lane.ToSigned(lane.Pack(8, 9)),
	}))

	// Owed slot moves: the spender holds 9:20 but both parents' slots name 9:99, a racing
	// validator's proposal. The second parent is then deleted, so its move has nothing to do.
	owedParent, goneParent := laneParent(t, 9, 1), laneParent(t, 10, 1)
	create(owedParent, utxo.WithLanePosition(lane.Pack(9, 1)), stub)
	create(goneParent, utxo.WithLanePosition(lane.Pack(9, 2)), stub)
	owedSpender := spendingTx(t, owedParent, goneParent)
	spend(owedSpender, lane.Pack(9, 99))
	create(owedSpender, utxo.WithLanePosition(lane.Pack(9, 20)), utxo.WithParentLanePositions([]uint64{lane.Pack(9, 1), lane.Pack(9, 2)}),
		utxo.WithSlotMovesOwed([]uint32{0, 1}))
	_, err = client.Delete(nil, recordKey(t, store, goneParent, 0))
	require.NoError(t, err)

	_, owes := recordBin(t, client, store, owedSpender, 0, fields.SlotMovesOwed)
	require.True(t, owes, "the create recorded the moves as owed")

	// An owed move a run made before it was killed, but did not yet settle: the parent's slot
	// already holds the spender's position. A run again settles it without a write to the parent.
	movedParent := laneParent(t, 12, 1)
	create(movedParent, utxo.WithLanePosition(lane.Pack(9, 3)), stub)
	movedSpender := laneChild(t, movedParent, 0)
	spend(movedSpender, lane.Pack(9, 30))
	create(movedSpender, utxo.WithLanePosition(lane.Pack(9, 30)), utxo.WithParentLanePositions([]uint64{lane.Pack(9, 3)}),
		utxo.WithSlotMovesOwed([]uint32{0}))

	// An external record whose transaction file is missing from the external store.
	lost := chainhash.HashH([]byte(t.Name() + " lost"))
	lostKey, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), lost[:])
	require.NoError(t, err)
	require.NoError(t, client.Put(nil, lostKey, aerospike.BinMap{
		fields.TxID.String():         lost[:],
		fields.IsCoinbase.String():   false,
		fields.External.String():     true,
		fields.Utxos.String():        []interface{}{},
		fields.LanePosition.String(): lane.ToSigned(lane.Pack(8, 10)),
	}))

	t.Cleanup(teranode_aerospike.SetMaxParentLanePositions(2))

	sentinelRows := 0
	fill := func(t *testing.T, dryRun bool, partitions []int) (*audit.Tally, *teranode_aerospike.LaneFillReport) {
		t.Helper()

		// The recorded segments, as the conversion gives them, so a lane 255 entry outside them is a fault.
		chain := audit.NewChain(nil, 0)
		chain.Namespace = &audit.Namespace{}

		tally, report, err := store.FillLaneCoverage(ctx, chain, teranode_aerospike.LaneFillOptions{
			LaneAuditOptions: teranode_aerospike.LaneAuditOptions{Partitions: partitions, Workers: 4, ParentSamples: 1000},
			DryRun:           dryRun,
			SentinelRow: func(context.Context) error {
				sentinelRows++
				return nil
			},
		})
		require.NoError(t, err)

		return tally, report
	}

	all := make([]int, 4096)
	for i := range all {
		all[i] = i
	}

	scanned := []*bt.Tx{offParent, offSpender, shortParent, first, third, prunedParent, unpositionedParent, unpositioned, pageParent, pageSpender,
		parentA, parentB, copyChild, orphan, orphanUnpositioned, unpositionedChild, wide, owedParent, owedSpender, externalChild, movedParent, movedSpender}

	generations := func() map[string]uint32 {
		out := map[string]uint32{}

		keys := make([]*aerospike.Key, 0, 4+len(scanned))
		keys = append(keys, bodilessKey, trimmedKey, lostKey, recordKey(t, store, pageParent, 1))

		for _, tx := range scanned {
			keys = append(keys, recordKey(t, store, tx, 0))
		}

		for _, key := range keys {
			rec, err := client.Get(nil, key)
			require.NoError(t, err)

			out[fmt.Sprintf("%x", key.Digest())] = rec.Generation
		}

		return out
	}

	unfillable := map[teranode_aerospike.LaneFillCount]int64{
		teranode_aerospike.FillSlotNoPosition:       1,
		teranode_aerospike.FillCopyParentNoPosition: 2,
		teranode_aerospike.FillCopyNoInputs:         1,
		teranode_aerospike.FillCopyExternalMissing:  1,
	}

	before := generations()

	t.Run("a dry run counts what a run writes and writes nothing", func(t *testing.T) {
		tally, report := fill(t, true, all)

		want := map[teranode_aerospike.LaneFillCount]int64{
			teranode_aerospike.FillSlotSpender:  3,
			teranode_aerospike.FillSlotSentinel: 1,
			teranode_aerospike.FillCopyWritten:  5,
			teranode_aerospike.FillCopySentinel: 1,
			teranode_aerospike.FillOwedMoved:    1,
			teranode_aerospike.FillOwedSettled:  2,
		}
		for c, n := range unfillable {
			want[c] = n
		}

		require.Equal(t, want, report.Counts)
		require.Equal(t, before, generations(), "nothing written")
		require.Zero(t, sentinelRows)

		// The tally counts each record as the run would leave it.
		require.Equal(t, int64(1), tally.Counts[audit.SlotEmpty])
		require.Equal(t, int64(1), tally.Counts[audit.SlotConversionMarker], "the placeholder the fill writes")
		require.Equal(t, int64(3), tally.Counts[audit.ParentsMissing])
		require.Equal(t, int64(1), tally.Counts[audit.ParentsConversionMarker], "the orphan's copy")
		require.Equal(t, int64(1), tally.Counts[audit.ParentsNotNeededBodyless], "the body-less record")
		require.Zero(t, tally.Counts[audit.ParentsConversionOut])
		require.Zero(t, tally.Counts[audit.ParentsSampleWrong], "the orphan's pruned parent is sampled unchecked, not wrong")
		require.Equal(t, int64(11), tally.Counts[audit.ParentsSampleUnchecked], "the orphan's pruned parent among them")
		require.Zero(t, tally.Counts[audit.OwedMoves])
	})

	t.Run("a run killed part way, then run again", func(t *testing.T) {
		movedParentGeneration := before[fmt.Sprintf("%x", recordKey(t, store, movedParent, 0).Digest())]

		killCtx, kill := context.WithCancel(ctx)
		defer kill()

		var partitionsDone atomic.Int64

		_, _, err := store.FillLaneCoverage(killCtx, audit.NewChain(nil, 0), teranode_aerospike.LaneFillOptions{
			LaneAuditOptions: teranode_aerospike.LaneAuditOptions{Partitions: all, Workers: 4, Progress: func(int, int64) {
				if partitionsDone.Add(1) == 1500 {
					kill()
				}
			}},
			SentinelRow: func(context.Context) error {
				sentinelRows++
				return nil
			},
		})
		require.ErrorContains(t, err, "context canceled")

		tally, _ := fill(t, false, all)

		require.GreaterOrEqual(t, sentinelRows, 1, "the genesis row is written before its slot")
		require.Equal(t, int64(1), tally.Counts[audit.SlotEmpty])
		require.Equal(t, int64(1), tally.Counts[audit.SlotConversionMarker], "the placeholder the fill writes")
		require.Equal(t, int64(3), tally.Counts[audit.ParentsMissing])
		require.Equal(t, int64(1), tally.Counts[audit.ParentsConversionMarker], "the orphan's copy")
		require.Equal(t, int64(1), tally.Counts[audit.ParentsNotNeededBodyless], "the body-less record")
		require.Zero(t, tally.Counts[audit.ParentsConversionOut])
		require.Zero(t, tally.Counts[audit.ParentsSampleWrong], "the orphan's pruned parent is sampled unchecked, not wrong")
		require.Equal(t, int64(11), tally.Counts[audit.ParentsSampleUnchecked], "the orphan's pruned parent among them")
		require.Zero(t, tally.Counts[audit.OwedMoves])

		slots := func(tx *bt.Tx, record uint32) []uint64 {
			v, ok := recordBin(t, client, store, tx, record, fields.SpendingLanePositions)
			require.True(t, ok)

			return slotLanes(t, v)
		}

		require.Equal(t, []uint64{lane.Pack(7, 2)}, slots(offParent, 0), "a record spent at off gets its slot")
		require.Equal(t, []uint64{lane.Pack(7, 4), 0, lane.Pack(7, 5)}, slots(shortParent, 0), "a short bin grows")
		require.Equal(t, []uint64{lane.Pack(lane.BackfillLane, lane.BackfillSlotSentinel)}, slots(prunedParent, 0))
		require.Equal(t, []uint64{lane.Pack(7, 9)}, slots(pageParent, 1), "a page's slot is filled on the page")
		require.Equal(t, []uint64{lane.Pack(9, 20)}, slots(owedParent, 0), "the owed move is made")

		_, ok := recordBin(t, client, store, unpositionedParent, 0, fields.SpendingLanePositions)
		require.False(t, ok, "a spender without a position leaves the slot empty")

		_, owes := recordBin(t, client, store, owedSpender, 0, fields.SlotMovesOwed)
		require.False(t, owes, "and settled")

		_, owes = recordBin(t, client, store, movedSpender, 0, fields.SlotMovesOwed)
		require.False(t, owes, "a move made before the kill is settled")
		require.Equal(t, movedParentGeneration, generations()[fmt.Sprintf("%x", recordKey(t, store, movedParent, 0).Digest())],
			"without a write to its parent")

		copyOf := func(tx *bt.Tx) interface{} {
			v, _ := recordBin(t, client, store, tx, 0, fields.ParentLanePositions)
			return v
		}

		require.Equal(t, []interface{}{int(lane.ToSigned(lane.Pack(8, 2))), int(lane.ToSigned(lane.Pack(8, 1)))}, copyOf(copyChild), "in input order")
		require.Equal(t, []interface{}{int(lane.ToSigned(lane.Pack(7, 7)))}, copyOf(unpositioned))
		require.Equal(t, []interface{}{int(lane.ToSigned(lane.Pack(8, 2))), int(lane.ToSigned(lane.Pack(8, 1)))}, copyOf(externalChild), "from the external transaction")

		v, err := client.Get(nil, trimmedKey, fields.ParentLanePositions.String())
		require.NoError(t, err)
		require.Equal(t, []interface{}{int(lane.ToSigned(lane.Pack(8, 1))), int(lane.ToSigned(lane.Pack(8, 2)))}, v.Bins[fields.ParentLanePositions.String()], "from the input references")

		marker := int(lane.ToSigned(lane.Pack(lane.BackfillLane, lane.BackfillSlotSentinel)))
		require.Equal(t, []interface{}{marker}, copyOf(orphan), "a parent gone takes the conversion marker")

		for _, tx := range []*bt.Tx{orphanUnpositioned, unpositionedChild} {
			require.Nil(t, copyOf(tx), "a copy that cannot be whole is left absent")
		}

		require.Equal(t, []interface{}{0, 2, 3, 0}, copyOf(wide), "a copy over the bound is stored in parts")
	})

	t.Run("a repeat writes nothing", func(t *testing.T) {
		filled, rowsBefore := generations(), sentinelRows

		_, report := fill(t, false, all)
		require.Equal(t, unfillable, report.Counts, "only what cannot be filled is counted again")
		require.Equal(t, filled, generations())
		require.Equal(t, rowsBefore, sentinelRows)
	})

	t.Run("a parent copy alone writes the genesis row before its marker", func(t *testing.T) {
		child := laneChild(t, laneParent(t, 14, 1), 0)
		create(child, utxo.WithLanePosition(lane.Pack(8, 12)))

		rec, aErr := client.Get(nil, recordKey(t, store, child, 0), teranode_aerospike.LaneAuditBins...)
		require.NoError(t, aErr)

		_, err := store.FillLaneRecordForTest(ctx, rec, nil)
		require.ErrorContains(t, err, "no writer for its genesis row", "no marker without the row")

		v, _ := recordBin(t, client, store, child, 0, fields.ParentLanePositions)
		require.Nil(t, v)

		rows := 0
		counts, err := store.FillLaneRecordForTest(ctx, rec, func(context.Context) error {
			rows++
			return nil
		})
		require.NoError(t, err)
		require.Equal(t, map[teranode_aerospike.LaneFillCount]int64{teranode_aerospike.FillCopySentinel: 1}, counts)
		require.Equal(t, 1, rows)

		v, _ = recordBin(t, client, store, child, 0, fields.ParentLanePositions)
		require.Equal(t, []interface{}{int(lane.ToSigned(lane.Pack(lane.BackfillLane, lane.BackfillSlotSentinel)))}, v)
	})

	t.Run("a live spend and unspend on a slot bin the fill grew", func(t *testing.T) {
		second := laneChild(t, shortParent, 1)
		create(second, utxo.WithLanePosition(lane.Pack(7, 40)), utxo.WithParentLanePositions([]uint64{lane.Pack(7, 3)}))

		spends, err := store.SpendWithLanePosition(ctx, second, 101, lane.Pack(7, 40), utxo.IgnoreFlags{})
		require.NoError(t, err)

		v, _ := recordBin(t, client, store, shortParent, 0, fields.SpendingLanePositions)
		require.Equal(t, []uint64{lane.Pack(7, 4), lane.Pack(7, 40), lane.Pack(7, 5)}, slotLanes(t, v))

		require.NoError(t, store.Unspend(ctx, spends))

		v, _ = recordBin(t, client, store, shortParent, 0, fields.SpendingLanePositions)
		require.Equal(t, []uint64{lane.Pack(7, 4), 0, lane.Pack(7, 5)}, slotLanes(t, v))
	})

	t.Run("a record changed after it was read is read again", func(t *testing.T) {
		parent := laneParent(t, 11, 1)
		create(parent, utxo.WithLanePosition(lane.Pack(7, 30)), stub)
		spender := laneChild(t, parent, 0)
		create(spender, utxo.WithLanePosition(lane.Pack(7, 31)), utxo.WithParentLanePositions([]uint64{lane.Pack(7, 30)}))
		spend(spender, lane.None)

		key := recordKey(t, store, parent, 0)
		rec, err := client.Get(nil, key, teranode_aerospike.LaneAuditBins...)
		require.NoError(t, err)

		// After the read, the slot takes a position, as an owed move made on another record would.
		moved := lane.Pack(7, 32)
		require.NoError(t, client.Put(nil, key, aerospike.BinMap{fields.SpendingLanePositions.String(): slotBytes(moved)}))

		counts, fErr := store.FillLaneRecordForTest(ctx, rec, nil)
		require.NoError(t, fErr)
		require.Empty(t, counts, "read again, the slot holds a position: nothing to fill")

		v, _ := recordBin(t, client, store, parent, 0, fields.SpendingLanePositions)
		require.Equal(t, []uint64{moved}, slotLanes(t, v), "the stale read did not overwrite the slot")
	})

	t.Run("a record read again in a numbering scan keeps the bins numbering reads", func(t *testing.T) {
		parent := laneParent(t, 12, 1)
		create(parent, stub, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 11, BlockHeight: 100, SubtreeIdx: 2}))
		spender := laneChild(t, parent, 0)
		create(spender, utxo.WithLanePosition(lane.Pack(7, 33)), utxo.WithParentLanePositions([]uint64{lane.Pack(7, 34)}))
		spend(spender, lane.None)

		index, err := backfill.OpenSourceIndex(filepath.Join(t.TempDir(), "index"))
		require.NoError(t, err)
		t.Cleanup(func() { _ = index.Close() })

		key := recordKey(t, store, parent, 0)
		rec, err := client.Get(nil, key, teranode_aerospike.LaneScanBins(true)...)
		require.NoError(t, err)
		require.Contains(t, rec.Bins, fields.BlockHeights.String())

		// After the read the record changes, so the fill reads it again.
		_, aErr := client.Operate(nil, key, aerospike.TouchOp())
		require.NoError(t, aErr)

		bins, fErr := store.FillLaneNumberedRecordForTest(ctx, rec, index)
		require.NoError(t, fErr)
		require.Equal(t, []interface{}{100}, bins[fields.BlockHeights.String()])
		require.Equal(t, []interface{}{2}, bins[fields.SubtreeIdxs.String()])
	})

	t.Run("a record that changes on every try is counted, left unfilled, and filled by a later run", func(t *testing.T) {
		parent := laneParent(t, 19, 1)
		create(parent, utxo.WithLanePosition(lane.Pack(7, 90)), stub)
		spender := laneChild(t, parent, 0)
		create(spender, utxo.WithLanePosition(lane.Pack(7, 91)), utxo.WithParentLanePositions([]uint64{lane.Pack(7, 90)}))
		spend(spender, lane.None)

		key := recordKey(t, store, parent, 0)

		// Each try reads the spender's position in a batch; the record changes right after it.
		restore := store.WrapBatchOperateForTest(func([]aerospike.BatchRecordIfc) {
			_, aErr := client.Operate(nil, key, aerospike.TouchOp())
			require.NoError(t, aErr)
		})

		rec, aErr := client.Get(nil, key, teranode_aerospike.LaneAuditBins...)
		require.NoError(t, aErr)

		counts, err := store.FillLaneRecordForTest(ctx, rec, nil)
		require.NoError(t, err)
		require.Equal(t, map[teranode_aerospike.LaneFillCount]int64{teranode_aerospike.FillRecordChanged: 1}, counts)

		_, filled := recordBin(t, client, store, parent, 0, fields.SpendingLanePositions)
		require.False(t, filled, "nothing written while the record kept changing")

		restore()

		rec, aErr = client.Get(nil, key, teranode_aerospike.LaneAuditBins...)
		require.NoError(t, aErr)

		counts, err = store.FillLaneRecordForTest(ctx, rec, nil)
		require.NoError(t, err)
		require.Equal(t, int64(1), counts[teranode_aerospike.FillSlotSpender])
	})

	t.Run("a fill keeps the record's expiration", func(t *testing.T) {
		parent := laneParent(t, 13, 1)
		create(parent, utxo.WithLanePosition(lane.Pack(7, 50)), stub)
		spender := laneChild(t, parent, 0)
		create(spender, utxo.WithLanePosition(lane.Pack(7, 51)), utxo.WithParentLanePositions([]uint64{lane.Pack(7, 50)}))
		spend(spender, lane.None)

		key := recordKey(t, store, parent, 0)
		policy := aerospike.NewWritePolicy(0, 7200)
		_, aErr := client.Operate(policy, key, aerospike.TouchOp())
		require.NoError(t, aErr)

		rec, aErr := client.Get(nil, key, teranode_aerospike.LaneAuditBins...)
		require.NoError(t, aErr)

		counts, err := store.FillLaneRecordForTest(ctx, rec, nil)
		require.NoError(t, err)
		require.Equal(t, int64(1), counts[teranode_aerospike.FillSlotSpender])

		after, aErr := client.Get(nil, key, fields.SpendingLanePositions.String())
		require.NoError(t, aErr)
		require.Equal(t, []uint64{lane.Pack(7, 51)}, slotLanes(t, after.Bins[fields.SpendingLanePositions.String()]))
		require.LessOrEqual(t, after.Expiration, uint32(7200), "the fill's write left the expiration as it was")
		require.Positive(t, after.Expiration)
	})

	t.Run("a genesis row write that does not finish fails the run", func(t *testing.T) {
		t.Cleanup(teranode_aerospike.SetSentinelRowTimeout(50 * time.Millisecond))

		parent := laneParent(t, 14, 1)
		create(parent, utxo.WithLanePosition(lane.Pack(7, 60)), stub)
		spend(laneChild(t, parent, 0), lane.None)

		key := recordKey(t, store, parent, 0)
		rec, aErr := client.Get(nil, key, teranode_aerospike.LaneAuditBins...)
		require.NoError(t, aErr)

		// A row write held on a lock elsewhere, until its deadline.
		_, err := store.FillLaneRecordForTest(ctx, rec, func(rowCtx context.Context) error {
			<-rowCtx.Done()
			return rowCtx.Err()
		})
		require.ErrorContains(t, err, "deadline exceeded")

		// Run again with the row write still stalled: the same failure, and still no slot.
		_, err = store.FillLaneRecordForTest(ctx, rec, func(rowCtx context.Context) error {
			<-rowCtx.Done()
			return rowCtx.Err()
		})
		require.ErrorContains(t, err, "deadline exceeded")

		_, filled := recordBin(t, client, store, parent, 0, fields.SpendingLanePositions)
		require.False(t, filled, "no slot names a row that was not written")
	})

	t.Run("a record reported not found by its result code reads as missing", func(t *testing.T) {
		// A spender legacy pruning deleted, and an owed move whose parent is gone.
		prunedSpenderParent := laneParent(t, 15, 1)
		create(prunedSpenderParent, utxo.WithLanePosition(lane.Pack(7, 70)), stub)
		spend(laneChild(t, prunedSpenderParent, 0), lane.None)

		goneOwedParent := laneParent(t, 16, 1)
		create(goneOwedParent, utxo.WithLanePosition(lane.Pack(9, 4)), stub)
		owing := laneChild(t, goneOwedParent, 0)
		spend(owing, lane.Pack(9, 97))
		create(owing, utxo.WithLanePosition(lane.Pack(9, 40)), utxo.WithParentLanePositions([]uint64{lane.Pack(9, 4)}),
			utxo.WithSlotMovesOwed([]uint32{0}))
		_, aErr := client.Delete(nil, recordKey(t, store, goneOwedParent, 0))
		require.NoError(t, aErr)

		t.Cleanup(store.WrapBatchOperateForTest(func(records []aerospike.BatchRecordIfc) {
			for _, r := range records {
				if rec := r.BatchRec(); rec.Err != nil && rec.Err.Matches(types.KEY_NOT_FOUND_ERROR) {
					rec.Record, rec.Err, rec.ResultCode = nil, nil, types.KEY_NOT_FOUND_ERROR
				}
			}
		}))

		for tx, want := range map[*bt.Tx]teranode_aerospike.LaneFillCount{
			prunedSpenderParent: teranode_aerospike.FillSlotSentinel,
			owing:               teranode_aerospike.FillOwedSettled,
		} {
			rec, getErr := client.Get(nil, recordKey(t, store, tx, 0), teranode_aerospike.LaneAuditBins...)
			require.NoError(t, getErr)

			counts, err := store.FillLaneRecordForTest(ctx, rec, func(context.Context) error { return nil })
			require.NoError(t, err)
			require.Equal(t, int64(1), counts[want])
		}
	})

	t.Run("a record gone since the scan read it fails the run", func(t *testing.T) {
		// A child with no parent copy, so the fill reads its inputs after the scan read it.
		child := laneChild(t, laneParent(t, 17, 1), 0)
		create(child, utxo.WithLanePosition(lane.Pack(8, 20)))

		key := recordKey(t, store, child, 0)
		rec, aErr := client.Get(nil, key, teranode_aerospike.LaneAuditBins...)
		require.NoError(t, aErr)

		_, aErr = client.Delete(nil, key)
		require.NoError(t, aErr)

		_, err := store.FillLaneRecordForTest(ctx, rec, nil)
		require.ErrorContains(t, err, "is gone since the scan read it")
	})

	t.Run("a record gone before its fill is written fails the run", func(t *testing.T) {
		// A slot to fill and nothing else to read, so the write is refused and the re-read finds none.
		parent := laneParent(t, 18, 1)
		create(parent, utxo.WithLanePosition(lane.Pack(7, 80)), stub)
		spender := laneChild(t, parent, 0)
		create(spender, utxo.WithLanePosition(lane.Pack(7, 81)), utxo.WithParentLanePositions([]uint64{lane.Pack(7, 80)}))
		spend(spender, lane.None)

		key := recordKey(t, store, parent, 0)
		rec, aErr := client.Get(nil, key, teranode_aerospike.LaneAuditBins...)
		require.NoError(t, aErr)

		_, aErr = client.Delete(nil, key)
		require.NoError(t, aErr)

		_, err := store.FillLaneRecordForTest(ctx, rec, nil)
		require.ErrorContains(t, err, "is gone since the scan read it")
	})

	t.Run("an owed move is settled or kept by what the parent's slot holds", func(t *testing.T) {
		// The output was spent since by another transaction, whose position the slot holds.
		takenParent := laneParent(t, 40, 1)
		create(takenParent, utxo.WithLanePosition(lane.Pack(9, 70)), stub)
		other := laneChild(t, takenParent, 0)
		require.NoError(t, other.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1))
		spend(other, lane.Pack(9, 71))
		taken := laneChild(t, takenParent, 0)
		create(taken, utxo.WithLanePosition(lane.Pack(9, 72)), utxo.WithParentLanePositions([]uint64{lane.Pack(9, 70)}),
			utxo.WithSlotMovesOwed([]uint32{0}))

		// An empty slot, which the slot fill fills, and an owed index past the inputs, which stays.
		emptyParent := laneParent(t, 41, 1)
		create(emptyParent, utxo.WithLanePosition(lane.Pack(9, 73)), stub)
		emptyOwing := laneChild(t, emptyParent, 0)
		spend(emptyOwing, lane.None)
		create(emptyOwing, utxo.WithLanePosition(lane.Pack(9, 74)), utxo.WithParentLanePositions([]uint64{lane.Pack(9, 73)}),
			utxo.WithSlotMovesOwed([]uint32{0, 3}))

		// A slot holding the checkpoint marker, which is no position to move from, beside a move
		// already made: the made one settles and the other stays owed.
		markedParent, madeParent := laneParent(t, 42, 1), laneParent(t, 44, 1)
		create(markedParent, utxo.WithLanePosition(lane.Pack(9, 75)), stub)
		create(madeParent, utxo.WithLanePosition(lane.Pack(9, 80)), stub)
		markedOwing := spendingTx(t, markedParent, madeParent)
		spend(markedOwing, lane.Pack(9, 76))
		require.NoError(t, client.Put(nil, recordKey(t, store, markedParent, 0),
			aerospike.BinMap{fields.SpendingLanePositions.String(): slotBytes(lane.CheckpointSpender)}))
		create(markedOwing, utxo.WithLanePosition(lane.Pack(9, 76)), utxo.WithParentLanePositions([]uint64{lane.Pack(9, 75), lane.Pack(9, 80)}),
			utxo.WithSlotMovesOwed([]uint32{0, 1}))

		// A record that owes a move but holds no position to move it to.
		unplacedParent := laneParent(t, 43, 1)
		create(unplacedParent, utxo.WithLanePosition(lane.Pack(9, 78)), stub)
		unplaced := laneChild(t, unplacedParent, 0)
		spend(unplaced, lane.Pack(9, 79))
		create(unplaced, utxo.WithParentLanePositions([]uint64{lane.Pack(9, 78)}))
		require.NoError(t, client.Put(nil, recordKey(t, store, unplaced, 0), aerospike.BinMap{fields.SlotMovesOwed.String(): []int{0}}))

		// Records owing a move with no inputs to read: one stored without its body, and one external
		// whose transaction file is missing.
		owingRecord := func(name string, bins aerospike.BinMap) *aerospike.Key {
			txid := chainhash.HashH([]byte(t.Name() + name))
			key, kErr := aerospike.NewKey(store.GetNamespace(), store.GetName(), txid[:])
			require.NoError(t, kErr)

			bins[fields.TxID.String()] = txid[:]
			bins[fields.IsCoinbase.String()] = false
			bins[fields.Utxos.String()] = []interface{}{}
			bins[fields.SlotMovesOwed.String()] = []int{0}
			require.NoError(t, client.Put(nil, key, bins))

			return key
		}
		bodilessOwing := owingRecord(" bodiless", aerospike.BinMap{fields.LanePosition.String(): lane.ToSigned(lane.Pack(9, 85)), "noBody": true})
		lostOwing := owingRecord(" lost", aerospike.BinMap{fields.LanePosition.String(): lane.ToSigned(lane.Pack(9, 86)), fields.External.String(): true})

		for _, c := range []struct {
			name      string
			owing     *aerospike.Key
			parent    *bt.Tx // nil: no parent to check
			counts    map[teranode_aerospike.LaneFillCount]int64
			stillOwed interface{} // nil: the bin is removed
			slot      []uint64    // nil: the parent has no slot bin
		}{
			{"spent since by another", recordKey(t, store, taken, 0), takenParent,
				map[teranode_aerospike.LaneFillCount]int64{teranode_aerospike.FillOwedSettled: 1}, nil, []uint64{lane.Pack(9, 71)}},
			{"an empty slot and an index past the inputs", recordKey(t, store, emptyOwing, 0), emptyParent,
				map[teranode_aerospike.LaneFillCount]int64{teranode_aerospike.FillOwedSettled: 1, teranode_aerospike.FillOwedBadInput: 1}, []interface{}{3}, nil},
			{"the checkpoint marker", recordKey(t, store, markedOwing, 0), markedParent,
				map[teranode_aerospike.LaneFillCount]int64{teranode_aerospike.FillOwedNotMoved: 1, teranode_aerospike.FillOwedSettled: 1}, []interface{}{0}, []uint64{lane.CheckpointSpender}},
			{"no position", recordKey(t, store, unplaced, 0), unplacedParent,
				map[teranode_aerospike.LaneFillCount]int64{teranode_aerospike.FillOwedNoPosition: 1}, []interface{}{0}, []uint64{lane.Pack(9, 79)}},
			{"no stored inputs", bodilessOwing, nil,
				map[teranode_aerospike.LaneFillCount]int64{teranode_aerospike.FillCopyNoInputs: 1, teranode_aerospike.FillOwedNoInputs: 1}, []interface{}{0}, nil},
			{"an external file missing", lostOwing, nil,
				map[teranode_aerospike.LaneFillCount]int64{teranode_aerospike.FillCopyExternalMissing: 1, teranode_aerospike.FillOwedNoExternal: 1}, []interface{}{0}, nil},
		} {
			rec, aErr := client.Get(nil, c.owing, teranode_aerospike.LaneAuditBins...)
			require.NoError(t, aErr, c.name)

			counts, err := store.FillLaneRecordForTest(ctx, rec, nil)
			require.NoError(t, err, c.name)
			require.Equal(t, c.counts, counts, c.name)

			after, aErr := client.Get(nil, c.owing, fields.SlotMovesOwed.String())
			require.NoError(t, aErr, c.name)
			require.Equal(t, c.stillOwed, after.Bins[fields.SlotMovesOwed.String()], c.name)

			if c.parent == nil {
				continue
			}

			slot, ok := recordBin(t, client, store, c.parent, 0, fields.SpendingLanePositions)
			if c.slot == nil {
				require.False(t, ok, c.name)
			} else {
				require.Equal(t, c.slot, slotLanes(t, slot), c.name)
			}
		}
	})

	t.Run("a move the store refuses stays owed beside one that settles", func(t *testing.T) {
		refusedParent, settledParent := laneParent(t, 46, 1), laneParent(t, 47, 1)
		create(refusedParent, utxo.WithLanePosition(lane.Pack(9, 87)), stub)
		create(settledParent, utxo.WithLanePosition(lane.Pack(9, 88)), stub)
		owing := spendingTx(t, refusedParent, settledParent)
		spend(owing, lane.Pack(9, 90))
		create(owing, utxo.WithLanePosition(lane.Pack(9, 91)), utxo.WithParentLanePositions([]uint64{lane.Pack(9, 87), lane.Pack(9, 88)}),
			utxo.WithSlotMovesOwed([]uint32{0, 1}))

		// The second parent's slot already holds the spender's position; the first is changed after
		// the fill reads it, so the move's filter refuses it.
		require.NoError(t, client.Put(nil, recordKey(t, store, settledParent, 0), aerospike.BinMap{fields.SpendingLanePositions.String(): slotBytes(lane.Pack(9, 91))}))

		refusedKey, changed := recordKey(t, store, refusedParent, 0), false
		t.Cleanup(store.WrapBatchOperateForTest(func(records []aerospike.BatchRecordIfc) {
			for _, r := range records {
				if !changed && bytes.Equal(r.BatchRec().Key.Digest(), refusedKey.Digest()) {
					changed = true
					require.NoError(t, client.Put(nil, refusedKey, aerospike.BinMap{fields.SpendingLanePositions.String(): slotBytes(lane.Pack(9, 92))}))
				}
			}
		}))

		rec, aErr := client.Get(nil, recordKey(t, store, owing, 0), teranode_aerospike.LaneAuditBins...)
		require.NoError(t, aErr)

		counts, err := store.FillLaneRecordForTest(ctx, rec, nil)
		require.NoError(t, err)
		require.Equal(t, map[teranode_aerospike.LaneFillCount]int64{teranode_aerospike.FillOwedNotMoved: 1, teranode_aerospike.FillOwedSettled: 1}, counts)

		owed, _ := recordBin(t, client, store, owing, 0, fields.SlotMovesOwed)
		require.Equal(t, []interface{}{0}, owed, "the refused move stays owed")

		slot, _ := recordBin(t, client, store, refusedParent, 0, fields.SpendingLanePositions)
		require.Equal(t, []uint64{lane.Pack(9, 92)}, slotLanes(t, slot), "the slot keeps what it was changed to")
	})

	t.Run("a read that fails fails the fill rather than read as a missing record", func(t *testing.T) {
		// A spent slot whose spender exists, and a record owing a move onto a parent that exists.
		slotParent := laneParent(t, 48, 1)
		create(slotParent, utxo.WithLanePosition(lane.Pack(7, 96)), stub)
		slotSpender := laneChild(t, slotParent, 0)
		create(slotSpender, utxo.WithLanePosition(lane.Pack(7, 97)), utxo.WithParentLanePositions([]uint64{lane.Pack(7, 96)}))
		spend(slotSpender, lane.None)

		owedParent := laneParent(t, 49, 1)
		create(owedParent, utxo.WithLanePosition(lane.Pack(9, 93)), stub)
		owing := laneChild(t, owedParent, 0)
		spend(owing, lane.Pack(9, 94))
		create(owing, utxo.WithLanePosition(lane.Pack(9, 95)), utxo.WithParentLanePositions([]uint64{lane.Pack(9, 93)}),
			utxo.WithSlotMovesOwed([]uint32{0}))

		timedOut := func(rec *aerospike.BatchRecord) { rec.Err = aerospike.ErrTimeout }
		emptyNotNotFound := func(rec *aerospike.BatchRecord) { rec.Record, rec.Err, rec.ResultCode = nil, nil, types.TIMEOUT }

		for _, c := range []struct {
			name           string
			filled, failed *bt.Tx
			read           func(rec *aerospike.BatchRecord)
		}{
			{"the spender's read times out", slotParent, slotSpender, timedOut},
			{"the spender's read has no record and no not-found result", slotParent, slotSpender, emptyNotNotFound},
			{"the owed move's parent read times out", owing, owedParent, timedOut},
		} {
			failKey := recordKey(t, store, c.failed, 0)
			restore := store.WrapBatchOperateForTest(func(records []aerospike.BatchRecordIfc) {
				for _, r := range records {
					if rec := r.BatchRec(); bytes.Equal(rec.Key.Digest(), failKey.Digest()) {
						c.read(rec)
					}
				}
			})

			rec, aErr := client.Get(nil, recordKey(t, store, c.filled, 0), teranode_aerospike.LaneAuditBins...)
			require.NoError(t, aErr, c.name)

			_, err := store.FillLaneRecordForTest(ctx, rec, func(context.Context) error { return nil })
			restore()
			require.Error(t, err, c.name)
		}

		_, filled := recordBin(t, client, store, slotParent, 0, fields.SpendingLanePositions)
		require.False(t, filled, "no placeholder for a spender that could not be read")

		owed, _ := recordBin(t, client, store, owing, 0, fields.SlotMovesOwed)
		require.Equal(t, []interface{}{0}, owed, "the move stays owed")
	})

	t.Run("a record one replica misses is read again from every replica", func(t *testing.T) {
		slotParent := laneParent(t, 53, 1)
		create(slotParent, utxo.WithLanePosition(lane.Pack(7, 101)), stub)
		slotSpender := laneChild(t, slotParent, 0)
		create(slotSpender, utxo.WithLanePosition(lane.Pack(7, 102)), utxo.WithParentLanePositions([]uint64{lane.Pack(7, 101)}))
		spend(slotSpender, lane.None)

		owedParent := laneParent(t, 54, 1)
		create(owedParent, utxo.WithLanePosition(lane.Pack(9, 103)), stub)
		owing := laneChild(t, owedParent, 0)
		spend(owing, lane.Pack(9, 104))
		create(owing, utxo.WithLanePosition(lane.Pack(9, 105)), utxo.WithParentLanePositions([]uint64{lane.Pack(9, 103)}),
			utxo.WithSlotMovesOwed([]uint32{0}))

		copyParent := laneParent(t, 55, 1)
		create(copyParent, utxo.WithLanePosition(lane.Pack(7, 106)), stub)
		copyless := laneChild(t, copyParent, 0)
		create(copyless, utxo.WithLanePosition(lane.Pack(7, 107)))

		for _, c := range []struct {
			name           string
			filled, missed *bt.Tx
			want           teranode_aerospike.LaneFillCount
		}{
			{"a spender", slotParent, slotSpender, teranode_aerospike.FillSlotSpender},
			{"an owed move's parent", owing, owedParent, teranode_aerospike.FillOwedMoved},
			{"a parent copy's parent", copyless, copyParent, teranode_aerospike.FillCopyWritten},
		} {
			missKey := recordKey(t, store, c.missed, 0)
			restore := store.WrapBatchOperateForTest(func(records []aerospike.BatchRecordIfc) {
				for _, r := range records {
					read, ok := r.(*aerospike.BatchRead)
					if rec := r.BatchRec(); ok && bytes.Equal(rec.Key.Digest(), missKey.Digest()) &&
						(read.Policy == nil || read.Policy.ReadModeAP != aerospike.ReadModeAPAll) {
						rec.Record, rec.Err, rec.ResultCode = nil, nil, types.KEY_NOT_FOUND_ERROR
					}
				}
			})

			rec, aErr := client.Get(nil, recordKey(t, store, c.filled, 0), teranode_aerospike.LaneAuditBins...)
			require.NoError(t, aErr, c.name)

			counts, err := store.FillLaneRecordForTest(ctx, rec, func(context.Context) error { return nil })
			restore()
			require.NoError(t, err, c.name)
			require.Equal(t, int64(1), counts[c.want], c.name)
			require.Zero(t, counts[teranode_aerospike.FillSlotSentinel], c.name)
			require.Zero(t, counts[teranode_aerospike.FillCopySentinel], c.name)
			require.Zero(t, counts[teranode_aerospike.FillOwedSettled], c.name)
		}
	})

	t.Run("every owed move of a record is made once", func(t *testing.T) {
		parent := laneParent(t, 55, 2)
		create(parent, utxo.WithLanePosition(lane.Pack(9, 106)), stub)
		owing := laneChild(t, parent, 0, 1)
		spend(owing, lane.Pack(9, 107))
		create(owing, utxo.WithLanePosition(lane.Pack(9, 108)), utxo.WithParentLanePositions([]uint64{lane.Pack(9, 106)}),
			utxo.WithSlotMovesOwed([]uint32{0, 1}))

		rec, aErr := client.Get(nil, recordKey(t, store, owing, 0), teranode_aerospike.LaneAuditBins...)
		require.NoError(t, aErr)

		parentKey, writes := recordKey(t, store, parent, 0), 0
		t.Cleanup(store.WrapBatchOperateForTest(func(records []aerospike.BatchRecordIfc) {
			for _, r := range records {
				if _, isRead := r.(*aerospike.BatchRead); !isRead && bytes.Equal(r.BatchRec().Key.Digest(), parentKey.Digest()) {
					writes++
				}
			}
		}))

		counts, err := store.FillLaneRecordForTest(ctx, rec, nil)
		require.NoError(t, err)
		require.Equal(t, 2, writes, "one slot write per move")
		require.Equal(t, int64(2), counts[teranode_aerospike.FillOwedMoved])
		require.Zero(t, counts[teranode_aerospike.FillOwedNotMoved])
	})

	t.Run("one run writes the genesis row once for many placeholders", func(t *testing.T) {
		recs := make([]*aerospike.Record, 0, 2)

		for i := range uint32(2) {
			parent := laneParent(t, 50+i, 1)
			create(parent, utxo.WithLanePosition(lane.Pack(7, uint64(98+i))), stub)
			spend(laneChild(t, parent, 0), lane.None)

			rec, aErr := client.Get(nil, recordKey(t, store, parent, 0), teranode_aerospike.LaneAuditBins...)
			require.NoError(t, aErr)

			recs = append(recs, rec)
		}

		rows := 0
		counts, err := store.FillLaneRecordsForTest(ctx, recs, func(context.Context) error {
			rows++
			return nil
		})
		require.NoError(t, err)
		require.Equal(t, int64(2), counts[teranode_aerospike.FillSlotSentinel])
		require.Equal(t, 1, rows)
	})

	t.Run("a slot bin that is not whole positions is left as it is", func(t *testing.T) {
		parent := laneParent(t, 52, 1)
		create(parent, utxo.WithLanePosition(lane.Pack(7, 100)), stub)
		spend(laneChild(t, parent, 0), lane.None)

		key := recordKey(t, store, parent, 0)
		require.NoError(t, client.Put(nil, key, aerospike.BinMap{fields.SpendingLanePositions.String(): []byte{1, 2, 3}}))

		rec, aErr := client.Get(nil, key, teranode_aerospike.LaneAuditBins...)
		require.NoError(t, aErr)

		counts, err := store.FillLaneRecordForTest(ctx, rec, func(context.Context) error { return nil })
		require.NoError(t, err)
		require.Empty(t, counts)

		v, _ := recordBin(t, client, store, parent, 0, fields.SpendingLanePositions)
		require.Equal(t, []byte{1, 2, 3}, v, "left for the audit to report")
	})

	t.Run("a coinbase has no parent copy to fill", func(t *testing.T) {
		coinbase := laneCoinbase(t)
		create(coinbase, utxo.WithLanePosition(lane.Pack(lane.CoinbaseLane, 9)))

		rec, aErr := client.Get(nil, recordKey(t, store, coinbase, 0), teranode_aerospike.LaneAuditBins...)
		require.NoError(t, aErr)

		counts, err := store.FillLaneRecordForTest(ctx, rec, nil)
		require.NoError(t, err)
		require.Empty(t, counts)
	})

	t.Run("a frozen output's empty slot is left empty", func(t *testing.T) {
		parent := laneParent(t, 45, 1)
		create(parent, utxo.WithLanePosition(lane.Pack(7, 95)), stub)

		key := recordKey(t, store, parent, 0)
		utxos, _ := recordBin(t, client, store, parent, 0, fields.Utxos)
		hash := utxos.([]interface{})[0].([]byte)[:32]
		frozen := append(bytes.Clone(hash), bytes.Repeat([]byte{0xFF}, 36)...)
		require.NoError(t, client.Put(nil, key, aerospike.BinMap{fields.Utxos.String(): []interface{}{frozen}}))

		rec, aErr := client.Get(nil, key, teranode_aerospike.LaneAuditBins...)
		require.NoError(t, aErr)

		counts, err := store.FillLaneRecordForTest(ctx, rec, func(context.Context) error { return nil })
		require.NoError(t, err)
		require.Empty(t, counts)

		_, filled := recordBin(t, client, store, parent, 0, fields.SpendingLanePositions)
		require.False(t, filled, "a frozen output gets no placeholder")
	})

	t.Run("a transaction naming more keys than one batch takes is read and moved in chunks", func(t *testing.T) {
		t.Cleanup(teranode_aerospike.SetMaxParentLanePositions(10))
		t.Cleanup(teranode_aerospike.SetMaxBatchKeys(2))

		// A child of three positioned parents with no copy, and a spender owing three slot moves.
		parents, owedParents := make([]*bt.Tx, 0, 3), make([]*bt.Tx, 0, 3)

		for i := range uint32(3) {
			p := laneParent(t, 20+i, 1)
			create(p, utxo.WithLanePosition(lane.Pack(8, uint64(31+i))), stub)
			parents = append(parents, p)

			q := laneParent(t, 30+i, 1)
			create(q, utxo.WithLanePosition(lane.Pack(9, uint64(61+i))), stub)
			owedParents = append(owedParents, q)
		}

		child := spendingTx(t, parents...)
		create(child, utxo.WithLanePosition(lane.Pack(8, 34)))

		owing := spendingTx(t, owedParents...)
		spend(owing, lane.Pack(9, 98))
		create(owing, utxo.WithLanePosition(lane.Pack(9, 64)),
			utxo.WithParentLanePositions([]uint64{lane.Pack(9, 61), lane.Pack(9, 62), lane.Pack(9, 63)}), utxo.WithSlotMovesOwed([]uint32{0, 1, 2}))

		var widest atomic.Int64

		t.Cleanup(store.WrapBatchOperateForTest(func(records []aerospike.BatchRecordIfc) {
			if n := int64(len(records)); n > widest.Load() {
				widest.Store(n)
			}
		}))

		for _, tx := range []*bt.Tx{child, owing} {
			rec, aErr := client.Get(nil, recordKey(t, store, tx, 0), teranode_aerospike.LaneAuditBins...)
			require.NoError(t, aErr)

			_, err := store.FillLaneRecordForTest(ctx, rec, nil)
			require.NoError(t, err)
		}

		require.Equal(t, int64(2), widest.Load(), "no batch past the limit")

		v, _ := recordBin(t, client, store, child, 0, fields.ParentLanePositions)
		require.Equal(t, []interface{}{int(lane.ToSigned(lane.Pack(8, 31))), int(lane.ToSigned(lane.Pack(8, 32))), int(lane.ToSigned(lane.Pack(8, 33)))}, v)

		for _, q := range owedParents {
			slot, _ := recordBin(t, client, store, q, 0, fields.SpendingLanePositions)
			require.Equal(t, []uint64{lane.Pack(9, 64)}, slotLanes(t, slot), "every owed move made")
		}

		_, owes := recordBin(t, client, store, owing, 0, fields.SlotMovesOwed)
		require.False(t, owes, "and settled")
	})
}

// The conversion gives a stored record whose list is over the limit its list in parts: nothing on a
// dry run, and a run after one that stopped at the parts finishes it.
func TestFillLaneCoverageStoresALongParentListInParts(t *testing.T) {
	tSettings := laneShadowTestSettings(t)
	client, store, ctx, _ := initAerospikeOnOwnSet(t, tSettings)

	const limit = 2

	t.Cleanup(teranode_aerospike.SetMaxParentLanePositions(limit))

	child, _, want := wideChild(t, ctx, client, store, 9_000, 5, 1)
	txid := child.TxIDChainHash()
	_, err := store.Create(ctx, child, 101, utxo.WithLanePosition(lane.Pack(9, 9_000)))
	require.NoError(t, err)

	partitions := make([]int, 4096)
	for i := range partitions {
		partitions[i] = i
	}

	fill := func(dryRun bool) (*audit.Tally, *teranode_aerospike.LaneFillReport, error) {
		chain := audit.NewChain(nil, 0)
		chain.Namespace = &audit.Namespace{}

		return store.FillLaneCoverage(ctx, chain, teranode_aerospike.LaneFillOptions{
			LaneAuditOptions: teranode_aerospike.LaneAuditOptions{Partitions: partitions, Workers: 4},
			DryRun:           dryRun,
			SentinelRow:      func(context.Context) error { return nil },
		})
	}

	master := masterRecordKey(t, store, txid)
	before, err := client.Get(nil, master)
	require.NoError(t, err)

	tally, report, err := fill(true)
	require.NoError(t, err)
	require.Equal(t, int64(1), report.Counts[teranode_aerospike.FillCopyWritten])
	require.Equal(t, int64(6), tally.Counts[audit.ParentsPresent], "the child, and its five parents")
	require.Zero(t, tally.Counts[audit.ParentsMissing])
	require.Zero(t, tally.Counts[audit.ParentsPartsBroken], "the dry run judges the list it would write")

	after, err := client.Get(nil, master)
	require.NoError(t, err)
	require.Equal(t, before.Generation, after.Generation, "a dry run writes nothing")
	requireNoLaneParts(t, client, store, txid, 0, 3)

	parts := map[string]bool{}
	for k := range 3 {
		parts[string(lanePartKey(t, store, txid, 0, k).Digest())] = true
	}

	stopped := false

	store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
		if err := client.BatchOperate(policy, records); err != nil {
			return err
		}

		for _, record := range records {
			if _, ok := record.(*aerospike.BatchWrite); ok && parts[string(record.BatchRec().Key.Digest())] {
				stopped = true

				return aerospike.ErrTimeout
			}
		}

		return nil
	})
	t.Cleanup(func() { store.SetBatchOperateFn(nil) })

	_, _, err = fill(false)
	require.Error(t, err)
	require.True(t, stopped, "the run stopped after the parts")

	_, listed := recordBin(t, client, store, child, 0, fields.ParentLanePositions)
	require.False(t, listed, "no marker before every part is written")

	store.SetBatchOperateFn(nil)

	_, _, err = fill(false)
	require.NoError(t, err)
	requireLaneParts(t, client, store, child, limit, 0, want)
}

func slotBytes(positions ...uint64) []byte {
	out := make([]byte, 0, 8*len(positions))
	for _, p := range positions {
		out = binary.LittleEndian.AppendUint64(out, p)
	}

	return out
}

func recordKey(t *testing.T, store *teranode_aerospike.Store, tx *bt.Tx, recordIdx uint32) *aerospike.Key {
	t.Helper()

	key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(tx.TxIDChainHash(), recordIdx))
	require.NoError(t, err)

	return key
}
