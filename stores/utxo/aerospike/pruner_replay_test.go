package aerospike_test

import (
	"context"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	astore "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	apruner "github.com/bsv-blockchain/teranode/stores/utxo/aerospike/pruner"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	spendpkg "github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// parentKeyForOutput returns the Aerospike key of the record that holds a given
// output of a transaction: the master record for the first page, a pagination
// record beyond it.
func parentKeyForOutput(t *testing.T, store *astore.Store, txID *chainhash.Hash, vout uint32, batchSize int) *aerospike.Key {
	t.Helper()

	key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySource(txID, vout, batchSize))
	require.NoError(t, err)

	return key
}

// TestSpendDoesNotBlessWithRequireParentOutputs: "parent not found, but the
// spending transaction exists" is treated as a transaction validated before its
// parent was pruned, and the error is cleared. Not with RequireParentOutputs,
// the second wave of a below-checkpoint list, whose first wave may have written
// the record itself.
func TestSpendDoesNotBlessWithRequireParentOutputs(t *testing.T) {
	t.Parallel()

	logger := ulogger.New("spend-bless-test")
	s := test.CreateBaseTestSettings(t)
	s.Aerospike.EnableSpendFilterExpressions = true

	_, store, ctx, cleanup := initAerospike(t, s, logger)
	t.Cleanup(cleanup)
	require.NoError(t, store.SetBlockHeight(1000))

	parent := uniqueTx(bt.NewTx())
	require.NoError(t, parent.From("1111111111111111111111111111111111111111111111111111111111111111", 0, "51", 30000))
	require.NoError(t, parent.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 4000))
	_, err := store.Create(ctx, parent, 1000)
	require.NoError(t, err)

	child := bt.NewTx()
	require.NoError(t, child.From(parent.TxID(), 0, parent.Outputs[0].LockingScript.String(), parent.Outputs[0].Satoshis))
	require.NoError(t, child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 3000))
	_, _, err = store.SpendAndCreate(ctx, child, 1000)
	require.NoError(t, err)
	_, err = store.SetMinedMulti(ctx, []*chainhash.Hash{parent.TxIDChainHash(), child.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: 1000, BlockHeight: 1000, OnLongestChain: true})
	require.NoError(t, err)

	require.NoError(t, store.DeleteComplete(ctx, parent.TxIDChainHash()))

	_, err = store.Spend(ctx, child, 1200)
	require.NoError(t, err, "control: a pre-existing child with a pruned parent is blessed")

	_, err = store.Spend(ctx, child, 1200, utxo.IgnoreFlags{RequireParentOutputs: true})
	require.ErrorIs(t, err, errors.ErrTxNotFound, "with RequireParentOutputs the record is not proof of prior validation")
}

// doubleSpendPositions is the lane position each transaction of a double spend is stored with; the
// zero value stores them with none.
type doubleSpendPositions struct{ parentP, parentQ, loser, winner uint64 }

// storeDoubleSpend stores parents P and Q, mined in block, a loser spending output 0 of each, and a
// conflicting winner of P:0 that has yet to win.
func storeDoubleSpend(t *testing.T, ctx context.Context, store *astore.Store, positions doubleSpendPositions,
	block utxo.MinedBlockInfo) (parentP, parentQ, loser, winner *bt.Tx) {
	t.Helper()

	parentP, parentQ = laneParent(t, 1, 2), laneParent(t, 2, 2)

	_, err := store.Create(ctx, parentP, 1000, utxo.WithLanePosition(positions.parentP))
	require.NoError(t, err)
	_, err = store.Create(ctx, parentQ, 1000, utxo.WithLanePosition(positions.parentQ))
	require.NoError(t, err)

	_, err = store.SetMinedMulti(ctx, []*chainhash.Hash{parentP.TxIDChainHash(), parentQ.TxIDChainHash()}, block)
	require.NoError(t, err)

	loser = bt.NewTx()
	for _, parent := range []*bt.Tx{parentP, parentQ} {
		require.NoError(t, loser.From(parent.TxID(), 0, parent.Outputs[0].LockingScript.String(), parent.Outputs[0].Satoshis))
	}

	require.NoError(t, loser.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1500))
	_, _, err = store.SpendAndCreate(ctx, loser, 1000, utxo.WithLanePosition(positions.loser))
	require.NoError(t, err)

	winner = laneChild(t, parentP, 0)
	_, _, err = store.SpendAndCreate(ctx, winner, 1000, utxo.WithConflicting(true), utxo.WithCreateOnly(),
		utxo.WithLanePosition(positions.winner))
	require.NoError(t, err)

	return parentP, parentQ, loser, winner
}

// winDoubleSpend is block taking tx: the conflict is resolved for it and it is marked mined there.
func winDoubleSpend(t *testing.T, ctx context.Context, store *astore.Store, tx *bt.Tx, block utxo.MinedBlockInfo) {
	t.Helper()

	_, _, err := utxo.ProcessConflicting(ctx, store, block.BlockHeight, chainhash.Hash{}, []chainhash.Hash{*tx.TxIDChainHash()},
		map[chainhash.Hash]struct{}{}, utxo.NoAncestryGuard)
	require.NoError(t, err)

	_, err = store.SetMinedMulti(ctx, []*chainhash.Hash{tx.TxIDChainHash()}, block)
	require.NoError(t, err)
}

// startPrunerService starts the store's pruner service over a ready delete-height index.
func startPrunerService(t *testing.T, ctx context.Context, store *astore.Store) *apruner.Service {
	t.Helper()

	astore.UsePrunerServiceForTest(t)
	require.NoError(t, store.CreateIndexIfNotExists(ctx, apruner.IndexName, fields.DeleteAtHeight.String(), aerospike.NUMERIC))
	require.NoError(t, store.WaitForIndexReady(ctx, apruner.IndexName))

	svc, err := store.GetPrunerService()
	require.NoError(t, err)

	return svc.(*apruner.Service)
}

// TestPrunerDeletesConflictingLoserWithReleasedUncontestedInput is the
// Aerospike twin of the SQL test of the same name. X spends P:0 and Q:0, and
// the block's winner W spends P:0 only. ProcessConflicting marks X conflicting
// and releases every input it spent, so Q:0 is unspent although nobody
// contested it. An unspent output a child names normally holds the child back,
// since that is what a rolled-back spend leaves; for a conflicting loser it
// would hold it back forever. A replay of X meets W's spend, so X is pruned.
func TestPrunerDeletesConflictingLoserWithReleasedUncontestedInput(t *testing.T) {
	t.Parallel()

	logger := ulogger.New("pruner-conflicting-loser-test")
	s := test.CreateBaseTestSettings(t)
	s.UtxoStore.DisableDAHCleaner = false
	s.Pruner.UTXODefensiveEnabled = false
	s.Aerospike.EnableSpendFilterExpressions = true

	client, store, ctx, cleanup := initAerospikeOwnServer(t, s, logger)
	t.Cleanup(cleanup)
	require.NoError(t, store.SetBlockHeight(1000))

	_, parentQ, loser, winner := storeDoubleSpend(t, ctx, store, doubleSpendPositions{},
		utxo.MinedBlockInfo{BlockID: 71, BlockHeight: 1000, OnLongestChain: true})
	winDoubleSpend(t, ctx, store, winner, utxo.MinedBlockInfo{BlockID: 77, BlockHeight: 1001, OnLongestChain: true})

	var err error // the client's calls below return its own error type

	loserKey, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), loser.TxIDChainHash().CloneBytes())
	require.NoError(t, err)

	loserRecord, err := client.Get(nil, loserKey, fields.Conflicting.String(), fields.DeleteAtHeight.String())
	require.NoError(t, err)
	require.Equal(t, true, loserRecord.Bins[fields.Conflicting.String()], "fixture: X is a conflicting loser")
	require.NotNil(t, loserRecord.Bins[fields.DeleteAtHeight.String()], "fixture: SetConflicting gave X a delete-at height")

	qHash, err := util.UTXOHashFromOutput(parentQ.TxIDChainHash(), parentQ.Outputs[0], 0)
	require.NoError(t, err)
	qSpend, err := store.GetSpend(ctx, &utxo.Spend{TxID: parentQ.TxIDChainHash(), Vout: 0, UTXOHash: qHash})
	require.NoError(t, err)
	require.Nil(t, qSpend.SpendingData, "fixture: ProcessConflicting released the uncontested Q:0")

	svc := startPrunerService(t, ctx, store)

	for _, height := range []uint32{5000, 6000} {
		_, err = svc.PruneWithPartitions(ctx, height, "conflicting-loser-released", 1)
		require.NoError(t, err)
	}

	exists, err := client.Exists(nil, loserKey)
	require.NoError(t, err)
	require.False(t, exists, "a conflicting loser past its delete-at height is pruned although its uncontested input was released")
}

// installSettledLaneIndex installs a lane reader over a main chain of heights 1 to 30 with settle
// depth 10, block 5 taking the given positions, so they are settled. Each block takes a filler too. It
// returns the tip's hash.
func installSettledLaneIndex(t *testing.T, settled ...uint64) chainhash.Hash {
	t.Helper()

	hash := func(height uint32) chainhash.Hash {
		var h chainhash.Hash
		binary.LittleEndian.PutUint32(h[:], height)
		h[31] = 3

		return h
	}

	idx := lane.NewIndex(10)

	for height := uint32(1); height <= 30; height++ {
		byLane := map[uint8]*roaring64.Bitmap{250: roaring64.BitmapOf(uint64(height))}

		if height == 5 {
			for _, position := range settled {
				l, pos := lane.Unpack(position)
				if byLane[l] == nil {
					byLane[l] = roaring64.New()
				}

				byLane[l].Add(pos)
			}
		}

		var rows []lane.MapRow

		for l, bm := range byLane {
			r, err := lane.BuildMapRows(l, bm)
			require.NoError(t, err)

			rows = append(rows, r...)
		}

		require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: height + 100, Height: height, Hash: hash(height), Parent: hash(height - 1)}, rows))
	}

	require.NoError(t, idx.SetTip(hash(30)))

	lanereader.InstallIndex(ulogger.TestLogger{}, idx)
	t.Cleanup(func() { lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil) })

	return hash(30)
}

// prunerLosersCleared reads the pruner's count of records whose delete height it cleared for losers.
func prunerLosersCleared(t *testing.T) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	for _, family := range families {
		if family.GetName() == "utxo_pruner_dah_cleared_losers_total" {
			return family.GetMetric()[0].GetCounter().GetValue()
		}
	}

	return 0
}

// At lanes a double spend loser is never deleted, so a block that mines it later finds the position
// its children copied. markedAt off stamps it as a server that ignores lanesDAH does.
func TestPrunerKeepsConflictingLoserAtLanes(t *testing.T) {
	for _, tc := range []struct {
		name     string
		markedAt settings.LaneMigration
	}{
		{name: "marked at lanes", markedAt: settings.LaneMigrationLanes},
		{name: "stamped by a server that ignores the rule", markedAt: settings.LaneMigrationOff},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := test.CreateBaseTestSettings(t)
			s.UtxoStore.DisableDAHCleaner = false
			s.UtxoStore.LaneMigration = settings.LaneMigrationLanes
			s.Pruner.UTXODefensiveEnabled = false
			s.Aerospike.EnableSpendFilterExpressions = true

			client, store, ctx, cleanup := initAerospikeOwnServer(t, s, ulogger.New("pruner-lanes-loser-test"))
			t.Cleanup(cleanup)
			require.NoError(t, store.SetBlockHeight(1000))

			var (
				parentPPos, parentQPos = lane.Pack(7, 1), lane.Pack(7, 2)
				loserPos, childPos     = lane.Pack(7, 3), lane.Pack(7, 4)
				winnerPos              = lane.Pack(7, 5)
				controlPos             = lane.Pack(7, 500)
				controlSpenderPos      = lane.Pack(9, 40)
			)

			create := func(tx *bt.Tx, position uint64) {
				_, err := store.Create(ctx, tx, 1000, utxo.WithLanePosition(position))
				require.NoError(t, err)
			}
			spendAndCreate := func(tx *bt.Tx, position uint64) {
				_, _, err := store.SpendAndCreate(ctx, tx, 1000, utxo.WithLanePosition(position))
				require.NoError(t, err)
			}

			// These blocks' IDs differ from their heights, so one stored as the other shows.
			_, _, loser, winner := storeDoubleSpend(t, ctx, store,
				doubleSpendPositions{parentP: parentPPos, parentQ: parentQPos, loser: loserPos, winner: winnerPos},
				utxo.MinedBlockInfo{BlockID: 71, BlockHeight: 1000, OnLongestChain: true})

			child := laneChild(t, loser, 0)
			spendAndCreate(child, childPos)

			// The control is deleted by the same passes: fully spent, both positions settled.
			control := laneParent(t, 3, 1)
			create(control, controlPos)
			spendAndCreate(laneChild(t, control, 0), controlSpenderPos)

			s.UtxoStore.LaneMigration = tc.markedAt
			winDoubleSpend(t, ctx, store, winner, utxo.MinedBlockInfo{BlockID: 77, BlockHeight: 1001, OnLongestChain: true})
			s.UtxoStore.LaneMigration = settings.LaneMigrationLanes

			binOf := func(tx *bt.Tx, bin fields.FieldName) interface{} {
				v, _ := recordBin(t, client, store, tx, 0, bin)

				return v
			}

			for _, tx := range []*bt.Tx{loser, child} {
				require.Equal(t, true, binOf(tx, fields.Conflicting), "fixture: a conflicting loser")

				if tc.markedAt == settings.LaneMigrationOff {
					require.NotNil(t, binOf(tx, fields.DeleteAtHeight), "fixture: the mark gave a delete-at height")
				}
			}

			require.NotNil(t, binOf(control, fields.DeleteAtHeight), "fixture: the control is due")

			tip := installSettledLaneIndex(t, controlPos, controlSpenderPos)

			// parentPlacement is block validation's answer, on the chain ending at tip, for the parent
			// position the child's record holds.
			parentPlacement := func(tip chainhash.Hash) lanereader.Placement {
				copied, ok := binOf(child, fields.ParentLanePositions).([]interface{})
				require.True(t, ok)
				require.Len(t, copied, 1)

				return lanereader.Current().ParentJudge(ctx, tip).Place(lane.FromSigned(int64(copied[0].(int))))
			}

			svc := startPrunerService(t, ctx, store)

			prune := func(height uint32) float64 {
				before := prunerLosersCleared(t)

				_, err := svc.PruneWithPartitions(ctx, height, "lanes-loser", 1)
				require.NoError(t, err)

				return prunerLosersCleared(t) - before
			}

			wantCleared := 0.0
			if tc.markedAt == settings.LaneMigrationOff {
				wantCleared = 2
			}

			firstCleared := prune(5000)

			controlKey, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), control.TxIDChainHash().CloneBytes())
			require.NoError(t, err)
			exists, err := client.Exists(nil, controlKey)
			require.NoError(t, err)
			require.False(t, exists, "the pass deletes a settled record, so it judged the chunk")

			loserKey, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), loser.TxIDChainHash().CloneBytes())
			require.NoError(t, err)
			exists, err = client.Exists(nil, loserKey)
			require.NoError(t, err)
			require.True(t, exists, "the loser is kept")

			require.Nil(t, binOf(loser, fields.DeleteAtHeight))
			require.Nil(t, binOf(child, fields.DeleteAtHeight))
			require.Equal(t, int(lane.ToSigned(loserPos)), binOf(loser, fields.LanePosition))
			require.Equal(t, []interface{}{int(lane.ToSigned(loserPos))}, binOf(child, fields.ParentLanePositions))
			require.Equal(t, wantCleared, firstCleared)
			require.Zero(t, prune(6000), "nothing is left to clear")
			require.False(t, parentPlacement(tip).Mined, "no block holds the loser yet")

			// A later block mines the loser.
			winDoubleSpend(t, ctx, store, loser, utxo.MinedBlockInfo{BlockID: 83, BlockHeight: 1002, OnLongestChain: true})

			require.Equal(t, false, binOf(loser, fields.Conflicting))
			require.Equal(t, []interface{}{83}, binOf(loser, fields.BlockIDs))
			require.Equal(t, []interface{}{1002}, binOf(loser, fields.BlockHeights))
			require.Equal(t, int(lane.ToSigned(loserPos)), binOf(loser, fields.LanePosition))
			require.Nil(t, binOf(loser, fields.DeleteAtHeight), "unspent outputs give no delete-at height")
			require.True(t, parentPlacement(installSettledLaneIndex(t, lane.FromSigned(int64(binOf(loser, fields.LanePosition).(int))))).Mined,
				"a block holding the position on the loser's record answers for the child's copy")
		})
	}
}

// rollbackFixtureParent creates a parent with the given number of outputs; tag
// keeps its txid apart from other parents in the same test.
func rollbackFixtureParent(t *testing.T, ctx context.Context, store *astore.Store, tag byte, outputs int) *bt.Tx {
	t.Helper()

	p := bt.NewTx()
	require.NoError(t, p.From(fmt.Sprintf("%064x", []byte{tag}), 0, "51", 30000))

	for i := 0; i < outputs; i++ {
		require.NoError(t, p.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 4000))
	}

	_, err := store.Create(ctx, p, 1000)
	require.NoError(t, err)

	return p
}

// spendOf is the spend of parent's output vout by child's input vin.
func spendOf(t *testing.T, parent *bt.Tx, vout uint32, child *bt.Tx, vin int) *utxo.Spend {
	t.Helper()

	hash, err := util.UTXOHashFromOutput(parent.TxIDChainHash(), parent.Outputs[vout], vout)
	require.NoError(t, err)

	return &utxo.Spend{TxID: parent.TxIDChainHash(), Vout: vout, UTXOHash: hash, SpendingData: spendpkg.NewSpendingData(child.TxIDChainHash(), vin)}
}

// TestRollbackOfARequireParentOutputsCall: the second wave of
// DefaultSpendAndCreateMulti spends with RequireParentOutputs, so the
// spender-existence probe would always find the first wave's record. That call
// decides by error class instead: a validation failure reverses what it
// wrote, and an infrastructure failure leaves it for the retry to match.
func TestRollbackOfARequireParentOutputsCall(t *testing.T) {
	t.Parallel()

	s := test.CreateBaseTestSettings(t)

	_, store, ctx, cleanup := initAerospike(t, s, ulogger.New("require-parent-outputs-rollback-test"))
	t.Cleanup(cleanup)
	require.NoError(t, store.SetBlockHeight(1000))

	for i, tc := range []struct {
		name           string
		rollbackNeeded bool
		wantReversed   bool
	}{
		{name: "validation failure reverses the write", rollbackNeeded: true, wantReversed: true},
		{name: "infrastructure failure keeps it for the retry"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := rollbackFixtureParent(t, ctx, store, byte(0x61+i), 1)

			c := bt.NewTx()
			require.NoError(t, c.From(p.TxID(), 0, p.Outputs[0].LockingScript.String(), p.Outputs[0].Satoshis))
			require.NoError(t, c.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 3000))
			_, _, err := store.SpendAndCreate(ctx, c, 1000)
			require.NoError(t, err)

			written := spendOf(t, p, 0, c, 0)

			store.RollbackRequiredParentSpendsForTest(c, []*utxo.Spend{written}, tc.rollbackNeeded)

			after, err := store.GetSpend(ctx, written)
			require.NoError(t, err)

			if tc.wantReversed {
				require.Nil(t, after.SpendingData, "the call's own write is reversed")
				return
			}

			require.NotNil(t, after.SpendingData, "the write stays for the retry to match")
			require.Equal(t, *c.TxIDChainHash(), *after.SpendingData.TxID)
		})
	}
}

// TestBlessedInputIsNotAWrittenSpend: an input whose parent is gone, of a
// transaction the store already holds, is blessed: it counts as succeeded but
// wrote nothing, so a later rollback must not try to reverse it.
func TestBlessedInputIsNotAWrittenSpend(t *testing.T) {
	t.Parallel()

	s := test.CreateBaseTestSettings(t)

	_, store, ctx, cleanup := initAerospike(t, s, ulogger.New("blessed-input-test"))
	t.Cleanup(cleanup)
	require.NoError(t, store.SetBlockHeight(1000))

	p := rollbackFixtureParent(t, ctx, store, 0x71, 1)
	goneParent := chainhash.HashH([]byte("pruned parent"))

	c := bt.NewTx()
	require.NoError(t, c.From(goneParent.String(), 0, "51", 5000))
	require.NoError(t, c.From(p.TxID(), 0, p.Outputs[0].LockingScript.String(), p.Outputs[0].Satoshis))
	require.NoError(t, c.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 3000))

	_, err := store.Create(ctx, c, 1000)
	require.NoError(t, err, "fixture: the store already holds C")

	blessed := &utxo.Spend{TxID: &goneParent, Vout: 0, SpendingData: spendpkg.NewSpendingData(c.TxIDChainHash(), 0), Err: errors.NewTxNotFoundError("parent pruned")}
	written := spendOf(t, p, 0, c, 1)

	spent, succeeded := store.ResolveSpendCompletionsForTest(ctx, c, []*utxo.Spend{blessed, written})
	require.Equal(t, 2, succeeded, "the blessed input counts as succeeded")
	require.NoError(t, blessed.Err, "its error is cleared")
	require.Equal(t, []*utxo.Spend{written}, spent, "but it wrote nothing, so it is not a spend to reverse")
}
