package aerospike_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	astore "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	apruner "github.com/bsv-blockchain/teranode/stores/utxo/aerospike/pruner"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	spendpkg "github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests/lanecopies"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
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

// The tests below prune at loserPruneHeight, past the delete height a loser marked at height 1000
// takes, over a lane index whose tip is loserIndexTip.
const (
	loserPruneHeight = 1900
	loserIndexTip    = 2000
)

// lanesLosers is a store at utxostore_laneMigration lanes on its own server, its pruner service and
// the lane position copy check the loser tests run after every step. Block 5 of its lane index takes
// positions 1 and 1,000,000 of lane 7, so every position between that no test puts in a block is
// judged unmined, and lane 8's positions 1 to 100 are settled.
type lanesLosers struct {
	t      *testing.T
	ctx    context.Context
	s      *settings.Settings
	client *uaerospike.Client
	store  *astore.Store
	svc    *apruner.Service
	copies *lanecopies.LaneCopies

	nextPos, nextSettled uint64
	nextSeed             uint32
}

func loserIndexTaken() map[uint32][]uint64 {
	taken := make([]uint64, 0, 102)
	taken = append(taken, lane.Pack(7, 1), lane.Pack(7, 1_000_000))

	for p := range uint64(100) {
		taken = append(taken, lane.Pack(8, p+1))
	}

	return map[uint32][]uint64{5: taken}
}

func newLanesLosers(t *testing.T, configure ...func(*settings.Settings)) *lanesLosers {
	t.Helper()

	s := test.CreateBaseTestSettings(t)
	s.UtxoStore.DisableDAHCleaner = false
	s.UtxoStore.LaneMigration = settings.LaneMigrationLanes
	s.Pruner.UTXODefensiveEnabled = false
	s.Aerospike.EnableSpendFilterExpressions = true

	for _, c := range configure {
		c(s)
	}

	client, store, ctx, cleanup := initAerospikeOwnServer(t, s, ulogger.New("lanes-loser-test"))
	t.Cleanup(cleanup)
	require.NoError(t, store.SetBlockHeight(1000))

	svc := startPrunerService(t, ctx, store)
	svc.Start(ctx)
	require.Eventually(t, func() bool {
		_, err := svc.Prune(ctx, 1, "ready")
		return err == nil
	}, 30*time.Second, 50*time.Millisecond, "the pruner service's index is ready")

	lanecopies.InstallLaneIndex(t, lanecopies.LaneIndexOptions{Tip: loserIndexTip, Taken: loserIndexTaken()})

	return &lanesLosers{t: t, ctx: ctx, s: s, client: client, store: store, svc: svc,
		copies: lanecopies.NewLaneCopies(store), nextPos: 1}
}

// position is the next lane 7 position, taken by no block.
func (f *lanesLosers) position() uint64 {
	f.nextPos++

	return lane.Pack(7, f.nextPos)
}

// settledPosition is the next lane 8 position, taken by a settled block.
func (f *lanesLosers) settledPosition() uint64 {
	f.nextSettled++

	return lane.Pack(8, f.nextSettled)
}

func (f *lanesLosers) agree(step string) {
	f.t.Helper()

	f.copies.RequireLaneCopiesAgree(f.t, step)
}

// minedParent is a parent with n outputs, mined at height 1000.
func (f *lanesLosers) minedParent(n int) *bt.Tx {
	f.t.Helper()

	f.nextSeed++
	parent := laneParent(f.t, f.nextSeed, n)

	_, err := f.store.Create(f.ctx, parent, 1000, utxo.WithLanePosition(f.position()))
	require.NoError(f.t, err)
	_, err = f.store.SetMinedMulti(f.ctx, []*chainhash.Hash{parent.TxIDChainHash()},
		utxo.MinedBlockInfo{BlockID: 71, BlockHeight: 1000, OnLongestChain: true})
	require.NoError(f.t, err)
	f.copies.Add(parent)

	return parent
}

// spend stores tx, which spends its inputs, at a new position and returns that position.
func (f *lanesLosers) spend(tx *bt.Tx) uint64 {
	f.t.Helper()

	position := f.position()
	f.spendAt(tx, position)

	return position
}

func (f *lanesLosers) spendAt(tx *bt.Tx, position uint64) {
	f.t.Helper()

	_, _, err := f.store.SpendAndCreate(f.ctx, tx, 1000, utxo.WithLanePosition(position))
	require.NoError(f.t, err)
	f.copies.Add(tx)
}

func (f *lanesLosers) setConflicting(value bool, txs ...*bt.Tx) {
	f.t.Helper()

	hashes := make([]chainhash.Hash, len(txs))
	for i, tx := range txs {
		hashes[i] = *tx.TxIDChainHash()
	}

	_, _, err := f.store.SetConflicting(f.ctx, hashes, value)
	require.NoError(f.t, err)
}

// dueLoser is a mined parent and a loser with the given number of outputs that spends the parent's
// only output, marked conflicting, so it is due once loserPruneHeight is reached.
func (f *lanesLosers) dueLoser(outputs int) (parent, loser *bt.Tx, position uint64) {
	f.t.Helper()

	return f.dueLoserAt(outputs, f.position())
}

// dueLoserAt is dueLoser with the loser at position.
func (f *lanesLosers) dueLoserAt(outputs int, position uint64) (parent, loser *bt.Tx, at uint64) {
	f.t.Helper()

	parent = f.minedParent(1)
	loser = loserSpending(f.t, parent, outputs)
	f.spendAt(loser, position)
	f.setConflicting(true, loser)
	f.agree("marking a loser")

	return parent, loser, position
}

// loserSpending spends output 0 of parent and has the given number of outputs.
func loserSpending(t *testing.T, parent *bt.Tx, outputs int) *bt.Tx {
	t.Helper()

	tx := laneChild(t, parent, 0)
	for range outputs - 1 {
		require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1))
	}

	return tx
}

// settledControl is a settled, fully spent record that today's pruner deletes, so a test can show a
// pass judged its records.
func (f *lanesLosers) settledControl() *bt.Tx {
	f.t.Helper()

	f.nextSeed++
	control := laneParent(f.t, f.nextSeed, 1)
	_, err := f.store.Create(f.ctx, control, 1000, utxo.WithLanePosition(f.settledPosition()))
	require.NoError(f.t, err)
	f.copies.Add(control)

	spender := laneChild(f.t, control, 0)
	_, _, err = f.store.SpendAndCreate(f.ctx, spender, 1000, utxo.WithLanePosition(f.settledPosition()))
	require.NoError(f.t, err)
	f.copies.Add(spender)

	return control
}

func (f *lanesLosers) prune() {
	f.t.Helper()

	_, err := f.svc.Prune(f.ctx, loserPruneHeight, "lanes-loser")
	require.NoError(f.t, err)
	f.agree("Prune")
}

// record is the bins of record recordIdx of tx, nil when there is none.
func (f *lanesLosers) record(tx *bt.Tx, recordIdx uint32) aerospike.BinMap {
	f.t.Helper()

	key, err := aerospike.NewKey(f.store.GetNamespace(), f.store.GetName(), uaerospike.CalculateKeySourceInternal(tx.TxIDChainHash(), recordIdx))
	require.NoError(f.t, err)

	rec, getErr := f.client.Get(nil, key)
	if errors.Is(getErr, aerospike.ErrKeyNotFound) {
		return nil
	}

	require.NoError(f.t, getErr)

	return rec.Bins
}

// requireRemoved fails unless tx is only the placeholder a removal leaves.
func (f *lanesLosers) requireRemoved(tx *bt.Tx, what string) {
	f.t.Helper()

	require.NotNil(f.t, f.record(tx, 0), "%s: the removal leaves the placeholder", what)
	f.requireNotStored(tx, what)
}

// requireNotStored fails unless tx has no record, or only a placeholder, without a lane position.
func (f *lanesLosers) requireNotStored(tx *bt.Tx, what string) {
	f.t.Helper()

	bins := f.record(tx, 0)
	if bins == nil {
		return
	}

	require.Equal(f.t, true, bins[fields.Hold.String()], "%s is removed: a record is still at its key that is not a placeholder: conflicting=%v", what, bins[fields.Conflicting.String()])
	require.Nil(f.t, bins[fields.LanePosition.String()], "%s: its placeholder holds no lane position", what)
}

// requireKept fails unless tx is still a readable loser at position.
func (f *lanesLosers) requireKept(tx *bt.Tx, position uint64, what string) {
	f.t.Helper()

	bins := f.record(tx, 0)
	require.NotNil(f.t, bins, "%s is kept", what)
	require.Nil(f.t, bins[fields.RollingBack.String()], "%s is not claimed", what)
	require.Equal(f.t, true, bins[fields.Conflicting.String()], "%s is still a loser", what)
	require.Equal(f.t, int(lane.ToSigned(position)), bins[fields.LanePosition.String()], "%s is still at its position", what)
}

// requireNotListed fails if parent's list of conflicting children names child.
func (f *lanesLosers) requireNotListed(parent, child *bt.Tx) {
	f.t.Helper()

	require.NotContains(f.t, f.conflictingChildren(parent), child.TxIDChainHash().String(), "the removal takes the loser's name off its parent's list")
}

func (f *lanesLosers) conflictingChildren(tx *bt.Tx) []string {
	f.t.Helper()

	list, _ := f.record(tx, 0)[fields.ConflictingChildren.String()].([]interface{})
	names := make([]string, 0, len(list))

	for _, entry := range list {
		b, ok := entry.([]byte)
		require.True(f.t, ok, "a conflicting child is a txid, got %T", entry)

		hash, err := chainhash.NewHash(b)
		require.NoError(f.t, err)

		names = append(names, hash.String())
	}

	return names
}

// spenderOf is the txid that spends output vout of tx, nil when it is unspent.
func (f *lanesLosers) spenderOf(tx *bt.Tx, vout uint32) *chainhash.Hash {
	f.t.Helper()

	utxoHash, err := util.UTXOHashFromOutput(tx.TxIDChainHash(), tx.Outputs[vout], vout)
	require.NoError(f.t, err)

	resp, err := f.store.GetSpend(f.ctx, &utxo.Spend{TxID: tx.TxIDChainHash(), Vout: vout, UTXOHash: utxoHash})
	require.NoError(f.t, err)

	if resp.SpendingData == nil {
		return nil
	}

	return resp.SpendingData.TxID
}

// At lanes a double spend loser and its child are both deleted once due, the child first, so no
// record keeps a position no record holds.
func TestPrunerDeletesLoserAndItsChildAtLanes(t *testing.T) {
	f := newLanesLosers(t)
	control := f.settledControl()

	positions := doubleSpendPositions{parentP: f.position(), parentQ: f.position(), loser: f.position(), winner: f.position()}
	parentP, parentQ, loser, winner := storeDoubleSpend(t, f.ctx, f.store, positions,
		utxo.MinedBlockInfo{BlockID: 71, BlockHeight: 1000, OnLongestChain: true})
	f.copies.Add(parentP, parentQ, loser, winner)

	child := laneChild(t, loser, 0)
	f.spend(child)
	f.agree("the fixture")

	winDoubleSpend(t, f.ctx, f.store, winner, utxo.MinedBlockInfo{BlockID: 77, BlockHeight: 1001, OnLongestChain: true})
	f.agree("ProcessConflicting")

	for _, tx := range []*bt.Tx{loser, child} {
		require.Equal(t, true, f.record(tx, 0)[fields.Conflicting.String()], "fixture: a loser")
	}

	f.prune()

	require.Nil(t, f.record(control, 0), "control: the pass deletes a settled record")
	f.requireRemoved(loser, "the loser")
	f.requireRemoved(child, "the loser's child")

	for _, parent := range []*bt.Tx{parentP, parentQ} {
		f.requireNotListed(parent, loser)
		f.requireNotListed(parent, child)
	}

	require.Nil(t, f.spenderOf(parentQ, 0), "the uncontested output stays free")
}

// atPruneHeight moves the store to loserPruneHeight for the rest of t, so what is written from here
// on, a hold included, is not yet due at that height.
func (f *lanesLosers) atPruneHeight(t *testing.T) {
	t.Helper()

	require.NoError(t, f.store.SetBlockHeight(loserPruneHeight))
	t.Cleanup(func() { require.NoError(t, f.store.SetBlockHeight(1000)) })
}

// use makes t the test the fixture's assertions fail, for a subtest.
func (f *lanesLosers) use(t *testing.T) {
	outer, copies := f.t, f.copies
	f.t, f.copies = t, lanecopies.NewLaneCopies(f.store)
	t.Cleanup(func() { f.t, f.copies = outer, copies })
}

// A chain of losers, each spending the one before, goes in one pass, although the query finds them
// in digest order and not in chain order.
func TestPrunerDeletesAChainOfLosersInOnePassAtLanes(t *testing.T) {
	f := newLanesLosers(t)
	parent := f.minedParent(1)

	chain := make([]*bt.Tx, 5)
	previous := parent

	for i := range chain {
		chain[i] = loserSpending(t, previous, 1)
		f.spend(chain[i])
		previous = chain[i]
	}

	_, _, err := utxo.MarkConflictingRecursively(f.ctx, f.store, []chainhash.Hash{*chain[0].TxIDChainHash()})
	require.NoError(t, err)
	f.agree("marking the chain")

	for _, tx := range chain {
		require.Equal(t, true, f.record(tx, 0)[fields.Conflicting.String()], "fixture: the whole chain lost")
	}

	f.prune()

	for i, tx := range chain {
		f.requireRemoved(tx, fmt.Sprintf("loser %d of the chain", i+1))
	}

	f.requireNotListed(parent, chain[0])
	require.Nil(t, f.spenderOf(parent, 0), "the first loser's input is free")

	t.Run("a chain longer than the rounds of a pass", func(t *testing.T) {
		f.use(t)

		long := make([]*bt.Tx, 5)
		previous := f.minedParent(1)

		for i := range long {
			long[i] = loserSpending(t, previous, 1)
			f.spend(long[i])
			previous = long[i]
		}

		_, _, err := utxo.MarkConflictingRecursively(f.ctx, f.store, []chainhash.Hash{*long[0].TxIDChainHash()})
		require.NoError(t, err)

		f.svc.SetMaxLoserRounds(2)
		t.Cleanup(func() { f.svc.SetMaxLoserRounds(0) })

		// The claim of the one loser with no child waits, so that every other is judged while its
		// child is still there.
		f.store.SetShedWriteFn(func(step string, write func() aerospike.Error) aerospike.Error {
			if step == "claim" {
				time.Sleep(time.Second)
			}

			return write()
		})
		t.Cleanup(func() { f.store.SetShedWriteFn(nil) })

		for pass, left := range []int{3, 1, 0} {
			f.prune()

			for i, tx := range long {
				if i < left {
					require.Equal(t, true, f.record(tx, 0)[fields.Conflicting.String()], "pass %d keeps loser %d", pass+1, i+1)
					require.Nil(t, f.record(tx, 0)[fields.RollingBack.String()], "pass %d does not claim loser %d", pass+1, i+1)

					continue
				}

				f.requireRemoved(tx, fmt.Sprintf("pass %d, loser %d", pass+1, i+1))
			}
		}
	})
}

// A loser stays, at its position, while a block holds that position, the lane index cannot say that
// none does, or the loser has no unminedSince.
func TestPrunerKeepsALoserABlockMayHoldAtLanes(t *testing.T) {
	f := newLanesLosers(t)
	base := lanecopies.LaneIndexOptions{Tip: loserIndexTip, Taken: loserIndexTaken()}

	with := func(change func(*lanecopies.LaneIndexOptions)) lanecopies.LaneIndexOptions {
		opts := lanecopies.LaneIndexOptions{Tip: loserIndexTip, Taken: loserIndexTaken()}
		change(&opts)

		return opts
	}

	for _, tc := range []struct {
		name     string
		position func() uint64
		index    func(position uint64) lanecopies.LaneIndexOptions
		// judgesOthers says the index can still judge another loser, which the same pass removes.
		judgesOthers bool
		// pushed says the pass moves the loser's delete height back, and twice that a later pass keeps
		// it again.
		pushed, twice bool
		// proves checks that the installed index answers as the row's name says.
		proves func(t *testing.T, r *lanereader.Reader, position uint64)
		// change edits the loser's record through raw bins.
		change func(t *testing.T, loser *bt.Tx)
	}{
		{name: "mined on the main chain", position: f.position, judgesOthers: true, pushed: true, twice: true,
			index: func(position uint64) lanecopies.LaneIndexOptions {
				return with(func(o *lanecopies.LaneIndexOptions) { o.Taken[1500] = []uint64{position} })
			},
			proves: func(t *testing.T, r *lanereader.Reader, position uint64) {
				mined, reason := r.MinedOnMainChain(position)
				require.True(t, mined, "fixture: %s", reason)
			}},
		{name: "taken by a fork block", position: f.position, judgesOthers: true, pushed: true,
			index: func(position uint64) lanecopies.LaneIndexOptions {
				return with(func(o *lanecopies.LaneIndexOptions) { o.Forks = map[uint32][]uint64{1995: {position}} })
			},
			proves: func(t *testing.T, r *lanereader.Reader, position uint64) {
				mined, _ := r.MinedOnMainChain(position)
				require.False(t, mined, "fixture: not on the main chain")
				ids, unjudged := r.BlocksTaking(position)
				require.Empty(t, unjudged)
				require.NotEmpty(t, ids, "fixture: a fork block took the position")
			}},
		{name: "in a lane the index has never seen", position: func() uint64 { return lane.Pack(9, 5) }, judgesOthers: true,
			index: func(uint64) lanecopies.LaneIndexOptions { return base },
			proves: func(t *testing.T, r *lanereader.Reader, position uint64) {
				// MinedOnMainChain and BlocksTaking both answer this position "judged, not taken".
				require.NotEmpty(t, r.PlaceOnMain(position).Unjudged, "fixture: PlaceOnMain cannot judge the position")
				verdict := r.PruneJudge(lanereader.PruneStoreAerospike).Retire(position, false, loserPruneHeight)
				require.Equal(t, lanereader.ReasonNotLoaded, verdict.Reason, "fixture: the pruner's judge has not loaded the position")
			}},
		{name: "with no unminedSince", position: f.position, judgesOthers: true, pushed: true,
			index: func(uint64) lanecopies.LaneIndexOptions { return base },
			change: func(t *testing.T, loser *bt.Tx) {
				key, err := aerospike.NewKey(f.store.GetNamespace(), f.store.GetName(), loser.TxIDChainHash().CloneBytes())
				require.NoError(t, err)
				require.NoError(t, f.client.PutBins(nil, key, aerospike.NewBin(fields.UnminedSince.String(), aerospike.NewNullValue())))
				require.Nil(t, f.record(loser, 0)[fields.UnminedSince.String()], "fixture: the loser has no unminedSince")
			},
			proves: func(t *testing.T, r *lanereader.Reader, position uint64) {
				mined, _ := r.MinedOnMainChain(position)
				require.False(t, mined, "fixture: no block holds the position")
			}},
		{name: "index behind the prune height", position: f.position,
			index: func(uint64) lanecopies.LaneIndexOptions {
				return with(func(o *lanecopies.LaneIndexOptions) { o.Tip = loserPruneHeight - 100 })
			},
			proves: func(t *testing.T, r *lanereader.Reader, _ uint64) {
				require.True(t, r.PruneJudge(lanereader.PruneStoreAerospike).Behind(loserPruneHeight), "fixture: the index is behind")
			}},
		{name: "a main chain block without rows", position: f.position,
			index: func(uint64) lanecopies.LaneIndexOptions {
				return with(func(o *lanecopies.LaneIndexOptions) { o.Rowless = loserIndexTip - 1 })
			},
			proves: func(t *testing.T, r *lanereader.Reader, _ uint64) {
				require.Positive(t, r.Snapshot().MainBlocksWithoutRows(), "fixture: a main chain block has no rows")
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f.use(t)
			lanecopies.InstallLaneIndex(t, base)

			position := tc.position()
			_, loser, _ := f.dueLoserAt(1, position)

			var control *bt.Tx
			if tc.judgesOthers {
				_, control, _ = f.dueLoser(1)
			}

			if tc.change != nil {
				tc.change(t, loser)
			}

			lanecopies.InstallLaneIndex(t, tc.index(position))
			tc.proves(t, lanereader.Current(), position)
			f.prune()
			f.requireKept(loser, position, "the loser")

			if tc.judgesOthers {
				f.requireRemoved(control, "control: a loser no block holds")

				deleteAt, _ := f.record(loser, 0)[fields.DeleteAtHeight.String()].(int)
				if !tc.pushed {
					require.LessOrEqual(t, deleteAt, loserPruneHeight, "a loser that cannot be judged stays due")
					return
				}

				require.Equal(t, loserPruneHeight+int(f.s.LaneDepth()), deleteAt, "its delete height moves back by the lane depth")

				if !tc.twice {
					return
				}

				// The pass after it is due again keeps it again.
				later := tc.index(position)
				later.Tip = loserPruneHeight + 2*f.s.LaneDepth()
				lanecopies.InstallLaneIndex(t, later)

				_, err := f.svc.Prune(f.ctx, uint32(deleteAt), "lanes-loser")
				require.NoError(t, err)
				f.requireKept(loser, position, "the loser on the second pass")

				return
			}

			lanecopies.InstallLaneIndex(t, base)
			f.prune()
			f.requireRemoved(loser, "control: the same loser once the index can judge it")
		})
	}
}

// A parent already pruned does not stop a loser's removal, and a loser whose body cannot be read
// is not claimed, since its inputs would be unknown.
func TestPrunerRemovingALoserWithSomethingMissingAtLanes(t *testing.T) {
	f := newLanesLosers(t, func(s *settings.Settings) { s.UtxoStore.ExternalizeAllTransactions = true })

	t.Run("its parent is already pruned", func(t *testing.T) {
		f.use(t)

		parent, loser, _ := f.dueLoser(1)
		require.NoError(t, f.store.DeleteComplete(f.ctx, parent.TxIDChainHash()))
		f.agree("pruning the parent")

		f.prune()

		f.requireRemoved(loser, "the loser whose parent is gone")
	})

	t.Run("its external body is missing", func(t *testing.T) {
		f.use(t)

		_, loser, position := f.dueLoser(1)
		_, control, _ := f.dueLoser(1)

		require.Equal(t, true, f.record(loser, 0)[fields.External.String()], "fixture: the body is in the external store")
		require.NoError(t, f.store.GetExternalStore().Del(f.ctx, loser.TxIDChainHash()[:], fileformat.FileTypeTx))

		// The pass may report the loser it could not remove.
		_, _ = f.svc.Prune(f.ctx, loserPruneHeight, "lanes-loser")
		f.agree("Prune")

		f.requireKept(loser, position, "the loser with no body")
		f.requireRemoved(control, "control: a loser with its body")
	})
}

// A name on a loser's list with no record is removed and the loser goes. A child with that name
// arriving after the pruner looked keeps its name, and so keeps the loser.
func TestPrunerDropsAConflictingChildWithNoRecordAtLanes(t *testing.T) {
	f := newLanesLosers(t)

	// ghost leaves child's name on loser's list and no record at child's txid.
	ghost := func(t *testing.T) (loser, child *bt.Tx, loserPosition uint64, create func() error) {
		_, loser, loserPosition = f.dueLoser(1)
		child = loserSpending(t, loser, 1)
		position := f.position()
		create = func() error {
			_, _, err := f.store.SpendAndCreate(f.ctx, child, 1000, utxo.WithConflicting(true), utxo.WithCreateOnly(),
				utxo.WithLanePosition(position), utxo.WithParentLanePositions([]uint64{loserPosition}))

			return err
		}

		require.NoError(t, create())
		require.NoError(t, f.store.DeleteComplete(f.ctx, child.TxIDChainHash()))
		require.Contains(t, f.conflictingChildren(loser), child.TxIDChainHash().String(), "fixture: a name with no record")
		require.Nil(t, f.record(child, 0), "fixture: a name with no record")

		return loser, child, loserPosition, create
	}

	t.Run("no record", func(t *testing.T) {
		f.use(t)

		loser, _, _, _ := ghost(t)

		f.prune()

		f.requireRemoved(loser, "the loser")
	})

	t.Run("the child arrives between the check and the removal", func(t *testing.T) {
		f.use(t)

		loser, child, loserPosition, create := ghost(t)

		var (
			arrived   atomic.Bool
			createErr error
		)

		// The child stored during the pass must not be due in it.
		f.atPruneHeight(t)

		f.store.SetShedWriteFn(func(step string, write func() aerospike.Error) aerospike.Error {
			if step == "name" && arrived.CompareAndSwap(false, true) {
				createErr = create()
			}

			return write()
		})
		t.Cleanup(func() { f.store.SetShedWriteFn(nil) })

		f.prune()

		require.True(t, arrived.Load(), "the pass removes the name in a write of step name")
		require.NoError(t, createErr)

		f.copies.Add(child)
		f.agree("the child's arrival")
		f.requireKept(loser, loserPosition, "the loser with a child again")
		require.Contains(t, f.conflictingChildren(loser), child.TxIDChainHash().String(), "the name stays")
		require.NotNil(t, f.record(child, 0), "the child is stored")
	})
}

// A loser with outputs on page records carries the flag on every page, loses no page behind when it
// is removed, and keeps no flag once it wins again.
func TestPrunerAndPagedLosersAtLanes(t *testing.T) {
	f := newLanesLosers(t, func(s *settings.Settings) { s.UtxoStore.UtxoBatchSize = 128 })

	const outputs, pageVout = 300, 200

	// pageChild spends a loser's output on a page and pays on what it takes.
	pageChild := func(t *testing.T, loser *bt.Tx) *bt.Tx {
		t.Helper()

		child := bt.NewTx()
		require.NoError(t, child.FromUTXOs(&bt.UTXO{TxIDHash: loser.TxIDChainHash(), Vout: pageVout,
			LockingScript: loser.Outputs[pageVout].LockingScript, Satoshis: loser.Outputs[pageVout].Satoshis}))
		require.NoError(t, child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", loser.Outputs[pageVout].Satoshis))

		return child
	}

	pageFlags := func(t *testing.T, tx *bt.Tx, want bool, step string) {
		t.Helper()

		for _, recordIdx := range []uint32{1, 2} {
			bins := f.record(tx, recordIdx)
			require.NotNil(t, bins, "fixture: page %d", recordIdx)
			require.Equal(t, want, bins[fields.Conflicting.String()] == true, "page %d carries the flag %s", recordIdx, step)
		}
	}

	t.Run("a page spend after marking is refused", func(t *testing.T) {
		f.use(t)

		_, loser, _ := f.dueLoser(outputs)

		child := pageChild(t, loser)
		_, _, err := f.store.SpendAndCreate(f.ctx, child, 1000, utxo.WithLanePosition(f.position()))
		f.copies.Add(child)
		require.Error(t, err, "a spend of a loser's output on a page is refused")
		require.Nil(t, f.spenderOf(loser, pageVout))
		f.agree("the refused spend")
		pageFlags(t, loser, true, "after marking")
	})

	t.Run("a page spend before marking blocks the removal", func(t *testing.T) {
		f.use(t)

		parent := f.minedParent(1)
		loser := loserSpending(t, parent, outputs)
		position := f.spend(loser)
		child := pageChild(t, loser)
		f.spend(child)
		f.setConflicting(true, loser)
		f.agree("marking a loser with a spent page output")

		_, control, _ := f.dueLoser(1)

		f.prune()

		f.requireKept(loser, position, "the loser whose page output is spent")
		require.Equal(t, child.TxIDChainHash(), f.spenderOf(loser, pageVout))
		require.NotNil(t, f.record(child, 0), "the spender is kept")
		f.requireRemoved(control, "control: a loser with no spent output")
		require.Equal(t, loserPruneHeight+int(f.s.LaneDepth()), f.record(loser, 0)[fields.DeleteAtHeight.String()],
			"a spender that is not a loser holds it, so its delete height moves back")
	})

	t.Run("removal leaves no page behind", func(t *testing.T) {
		f.use(t)

		_, loser, _ := f.dueLoser(outputs)
		require.NotNil(t, f.record(loser, 2), "fixture: the loser has pages")

		f.prune()

		f.requireRemoved(loser, "the paged loser")

		for _, recordIdx := range []uint32{1, 2} {
			require.Nil(t, f.record(loser, recordIdx), "page %d is removed", recordIdx)
		}

		for _, fileType := range []fileformat.FileType{fileformat.FileTypeTx, fileformat.FileTypeOutputs} {
			exists, err := f.store.GetExternalStore().Exists(f.ctx, loser.TxIDChainHash()[:], fileType)
			require.NoError(t, err)
			require.False(t, exists, "the %s file is removed", fileType)
		}
	})

	t.Run("winning again clears every page and a late flag write does not set it back", func(t *testing.T) {
		f.use(t)

		loser := loserSpending(t, f.minedParent(1), outputs)
		f.spend(loser)

		pageKeys := make([]*aerospike.Key, 0, 2)
		for _, recordIdx := range []uint32{1, 2} {
			key, err := aerospike.NewKey(f.store.GetNamespace(), f.store.GetName(), uaerospike.CalculateKeySourceInternal(loser.TxIDChainHash(), recordIdx))
			require.NoError(t, err)

			pageKeys = append(pageKeys, key)
		}

		var (
			lock  sync.Mutex
			marks []aerospike.BatchRecordIfc
		)

		f.store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			lock.Lock()
			defer lock.Unlock()

			for _, record := range records {
				switch record.(type) {
				case *aerospike.BatchWrite, *aerospike.BatchUDF:
					if key := record.BatchRec().Key; key.Equals(pageKeys[0]) || key.Equals(pageKeys[1]) {
						marks = append(marks, record)
					}
				}
			}

			return f.client.Client.BatchOperate(policy, records)
		})
		t.Cleanup(func() { f.store.SetBatchOperateFn(nil) })

		f.setConflicting(true, loser)
		f.store.SetBatchOperateFn(nil)
		f.agree("marking a paged loser")
		pageFlags(t, loser, true, "after marking")
		require.NotEmpty(t, marks, "marking writes to the pages")

		f.setConflicting(false, loser)
		f.agree("clearing the mark")
		pageFlags(t, loser, false, "once it wins again")

		// The writes of the mark arrive again, late. A version filter refuses them, which the batch reports.
		_ = f.client.Client.BatchOperate(aerospike.NewBatchPolicy(), marks)

		pageFlags(t, loser, false, "after a late copy of the mark")
		child := pageChild(t, loser)
		f.spend(child)
		f.agree("spending the winner's page output")
	})
}

// A conflict run holds every loser it names, so a prune pass during a run that then fails leaves no
// output naming a removed record.
func TestPruneDuringAFailedConflictRunAtLanes(t *testing.T) {
	type run struct {
		// arrange stores the losers and returns the loser that holds or takes back parent's output,
		// the winner that contests it, and the run.
		arrange func(t *testing.T, f *lanesLosers) (parent, loser, winner *bt.Tx, call func() error)
		// failAt is the flag write of the winner, or of the loser with failLoser, that fails, counted
		// from 1.
		failLoser bool
		failAt    int32
	}

	for _, tc := range []struct {
		name string
		run
	}{
		{name: "ProcessConflicting rolls the loser's spend back", run: run{failAt: 2,
			arrange: func(t *testing.T, f *lanesLosers) (*bt.Tx, *bt.Tx, *bt.Tx, func() error) {
				parent, loser, _ := f.dueLoser(1)
				winner := loserSpending(t, parent, 2)
				_, _, err := f.store.SpendAndCreate(f.ctx, winner, 1000, utxo.WithConflicting(true), utxo.WithCreateOnly(),
					utxo.WithLanePosition(f.position()))
				require.NoError(t, err)
				f.copies.Add(winner)

				return parent, loser, winner, func() error {
					_, _, err := utxo.ProcessConflicting(f.ctx, f.store, 1001, chainhash.Hash{}, []chainhash.Hash{*winner.TxIDChainHash()},
						map[chainhash.Hash]struct{}{}, utxo.NoAncestryGuard)

					return err
				}
			}}},
		{name: "ReverseProcessConflicting brings the losers back", run: run{failLoser: true, failAt: 1,
			arrange: func(t *testing.T, f *lanesLosers) (*bt.Tx, *bt.Tx, *bt.Tx, func() error) {
				parent := f.minedParent(1)
				loser := loserSpending(t, parent, 1)
				f.spend(loser)
				child := loserSpending(t, loser, 1)
				f.spend(child)

				winner := loserSpending(t, parent, 2)
				_, _, err := f.store.SpendAndCreate(f.ctx, winner, 1000, utxo.WithConflicting(true), utxo.WithCreateOnly(),
					utxo.WithLanePosition(f.position()))
				require.NoError(t, err)
				f.copies.Add(winner)
				winDoubleSpend(t, f.ctx, f.store, winner, utxo.MinedBlockInfo{BlockID: 77, BlockHeight: 1001, OnLongestChain: true})
				f.agree("the block's winner")

				return parent, loser, winner, func() error {
					_, _, err := utxo.ReverseProcessConflicting(f.ctx, f.store, 1002, chainhash.Hash{}, []chainhash.Hash{*winner.TxIDChainHash()})

					return err
				}
			}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLanesLosers(t)
			_, control, _ := f.dueLoser(1)

			parent, loser, winner, call := tc.arrange(t, f)

			keyOf := func(tx *bt.Tx) *aerospike.Key {
				key, err := aerospike.NewKey(f.store.GetNamespace(), f.store.GetName(), tx.TxIDChainHash().CloneBytes())
				require.NoError(t, err)

				return key
			}

			// The pass runs before the first flag write of the loser in ProcessConflicting, and of the
			// winner in ReverseProcessConflicting. Both come after the run has read who owns parent's
			// output.
			first, failing := keyOf(loser), keyOf(winner)
			if tc.failLoser {
				first, failing = keyOf(winner), keyOf(loser)
			}

			var (
				pruned, failed atomic.Bool
				writes         atomic.Int32
				pruneErr       error
			)

			writesTo := func(records []aerospike.BatchRecordIfc, key *aerospike.Key) bool {
				// The flag writes are the store's Lua calls; a hold is a plain write and does not count.
				for _, record := range records {
					if udf, ok := record.(*aerospike.BatchUDF); ok && udf.Key.Equals(key) {
						return true
					}
				}

				return false
			}

			f.store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
				if writesTo(records, first) && pruned.CompareAndSwap(false, true) {
					_, pruneErr = f.svc.Prune(f.ctx, loserPruneHeight, "lanes-loser")
				}

				if writesTo(records, failing) && writes.Add(1) == tc.failAt {
					failed.Store(true)

					return &aerospike.AerospikeError{ResultCode: types.TIMEOUT}
				}

				return f.client.Client.BatchOperate(policy, records)
			})
			t.Cleanup(func() { f.store.SetBatchOperateFn(nil) })

			// The losers marked before the run are due; a hold taken during it is not.
			f.atPruneHeight(t)

			err := call()
			f.store.SetBatchOperateFn(nil)

			require.True(t, pruned.Load(), "the pass ran during the run")
			require.NoError(t, pruneErr)
			require.Error(t, err)
			f.agree("the failed run")

			bins := f.record(loser, 0)
			stored := bins != nil && bins[fields.Hold.String()] == nil

			if spender := f.spenderOf(parent, 0); spender != nil && *spender == *loser.TxIDChainHash() {
				require.True(t, stored, "parent's output names a loser that is stored")
			}

			require.True(t, stored, "the loser the run named is held from the pass")
			require.True(t, failed.Load(), "the run's write failed")

			f.requireRemoved(control, "control: a loser the run does not name")
		})
	}
}
