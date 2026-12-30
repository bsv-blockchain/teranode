package aerospike_test

import (
	"context"
	"crypto/rand"
	"fmt"
	"slices"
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
	"github.com/bsv-blockchain/teranode/stores/txmetacache"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	astore "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	apruner "github.com/bsv-blockchain/teranode/stores/utxo/aerospike/pruner"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	utxologger "github.com/bsv-blockchain/teranode/stores/utxo/logger"
	spendpkg "github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests/lanecopies"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/test/fault"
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
func (f *lanesLosers) requireListed(parent, child *bt.Tx) {
	f.t.Helper()

	require.Contains(f.t, f.conflictingChildren(parent), child.TxIDChainHash().String(), "the parent names the child")
}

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
// record keeps a position no record holds. A loser needs no unminedSince for it.
func TestPrunerDeletesLoserAndItsChildAtLanes(t *testing.T) {
	for _, tc := range []struct {
		name string
		// noUnminedSince takes the bin off both losers before the pass.
		noUnminedSince bool
		// noWinnerSlot takes the slot bin off the parent whose output the winner took.
		noWinnerSlot bool
	}{
		{name: "as stored"},
		{name: "with no unminedSince", noUnminedSince: true},
		{name: "with no slot where the winner spends", noWinnerSlot: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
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

			// The uncontested input is free with an empty slot, which keeps no loser.
			require.Nil(t, f.spenderOf(parentQ, 0), "fixture: the uncontested input is free")
			require.Equal(t, lane.None, slotLanes(t, f.record(parentQ, 0)[fields.SpendingLanePositions.String()])[0], "fixture: its slot is empty")

			if tc.noWinnerSlot {
				require.Equal(t, winner.TxIDChainHash(), f.spenderOf(parentP, 0), "fixture: the winner took the contested input")

				key, err := aerospike.NewKey(f.store.GetNamespace(), f.store.GetName(), parentP.TxIDChainHash().CloneBytes())
				require.NoError(t, err)
				require.NoError(t, f.client.PutBins(nil, key, aerospike.NewBin(fields.SpendingLanePositions.String(), nil)))
				// The check of the copies would report the slot just removed.
				f.copies.Confirmed(parentP, 0)
			}

			for _, tx := range []*bt.Tx{loser, child} {
				require.Equal(t, true, f.record(tx, 0)[fields.Conflicting.String()], "fixture: a loser")

				if !tc.noUnminedSince {
					continue
				}

				key, err := aerospike.NewKey(f.store.GetNamespace(), f.store.GetName(), tx.TxIDChainHash().CloneBytes())
				require.NoError(t, err)
				require.NoError(t, f.client.PutBins(nil, key, aerospike.NewBin(fields.UnminedSince.String(), nil)))
				require.Nil(t, f.record(tx, 0)[fields.UnminedSince.String()], "fixture: the loser has no unminedSince")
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
		})
	}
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

// A loser stays, at its position, while a block holds that position or the lane index cannot say
// that none does.
func TestPrunerKeepsALoserABlockMayHoldAtLanes(t *testing.T) {
	f := newLanesLosers(t)
	base := lanecopies.LaneIndexOptions{Tip: loserIndexTip, Taken: loserIndexTaken()}

	with := func(change func(*lanecopies.LaneIndexOptions)) lanecopies.LaneIndexOptions {
		opts := lanecopies.LaneIndexOptions{Tip: loserIndexTip, Taken: loserIndexTaken()}
		change(&opts)

		return opts
	}

	// noSlot is a due loser of two mined parents, the second of which has lost its slot bin.
	noSlot := func(position uint64) (*bt.Tx, func()) {
		first, second := f.minedParent(1), f.minedParent(1)
		loser := loserSpending(f.t, first, 1)
		require.NoError(f.t, loser.FromUTXOs(&bt.UTXO{TxIDHash: second.TxIDChainHash(), Vout: 0,
			LockingScript: second.Outputs[0].LockingScript, Satoshis: second.Outputs[0].Satoshis}))
		f.spendAt(loser, position)
		f.setConflicting(true, loser)
		f.agree("marking a loser")

		key, err := aerospike.NewKey(f.store.GetNamespace(), f.store.GetName(), second.TxIDChainHash().CloneBytes())
		require.NoError(f.t, err)
		require.NoError(f.t, f.client.PutBins(nil, key, aerospike.NewBin(fields.SpendingLanePositions.String(), nil)))
		// The check of the copies would report the slot just removed.
		f.copies.Confirmed(second, 0)

		return loser, func() {
			for _, parent := range []*bt.Tx{first, second} {
				require.Equal(f.t, loser.TxIDChainHash(), f.spenderOf(parent, 0), "a parent still names the loser")
				f.requireListed(parent, loser)
			}
		}
	}

	// tooWide is a due loser with one input more than a claim of 2 s covers, two calls for each input,
	// beside one with as many as it covers.
	tooWide := func(position uint64) (*bt.Tx, func()) {
		timeout := f.s.UtxoStore.SpendRollbackTimeout
		f.s.UtxoStore.SpendRollbackTimeout = 2 * time.Second
		f.t.Cleanup(func() { f.s.UtxoStore.SpendRollbackTimeout = timeout })

		const covered = 100

		dueWithInputs := func(inputs int, position uint64) *bt.Tx {
			parent := f.minedParent(inputs)
			loser := loserSpending(f.t, parent, 1)

			for vout := 1; vout < inputs; vout++ {
				require.NoError(f.t, loser.FromUTXOs(&bt.UTXO{TxIDHash: parent.TxIDChainHash(), Vout: uint32(vout),
					LockingScript: parent.Outputs[vout].LockingScript, Satoshis: parent.Outputs[vout].Satoshis}))
			}

			f.spendAt(loser, position)
			f.setConflicting(true, loser)
			f.agree("marking a loser")

			return loser
		}

		fits := dueWithInputs(covered, f.position())
		before := loserOutcomes(f.t, "too_wide")

		return dueWithInputs(covered+1, position), func() {
			require.Equal(f.t, before+1, loserOutcomes(f.t, "too_wide"))
			f.requireRemoved(fits, "a loser one claim covers")
		}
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
		// loser is the row's loser when it is not dueLoserAt's, and what else to require of it.
		loser func(position uint64) (*bt.Tx, func())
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
		{name: "a spent output with no slot on its parent", position: f.position, judgesOthers: true, pushed: true, twice: true,
			loser: noSlot,
			index: func(uint64) lanecopies.LaneIndexOptions { return base },
			proves: func(t *testing.T, r *lanereader.Reader, position uint64) {
				mined, reason := r.MinedOnMainChain(position)
				require.False(t, mined, "fixture: only the slot keeps it: %s", reason)
			}},
		{name: "more inputs than one claim covers", position: f.position, judgesOthers: true, pushed: true, twice: true,
			loser: tooWide,
			index: func(uint64) lanecopies.LaneIndexOptions { return base },
			proves: func(t *testing.T, r *lanereader.Reader, position uint64) {
				mined, reason := r.MinedOnMainChain(position)
				require.False(t, mined, "fixture: only its width keeps it: %s", reason)
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f.use(t)
			lanecopies.InstallLaneIndex(t, base)

			position := tc.position()

			var (
				loser *bt.Tx
				also  = func() {}
			)

			if tc.loser != nil {
				loser, also = tc.loser(position)
			} else {
				_, loser, _ = f.dueLoserAt(1, position)
			}

			var control *bt.Tx
			if tc.judgesOthers {
				_, control, _ = f.dueLoser(1)
			}

			lanecopies.InstallLaneIndex(t, tc.index(position))
			tc.proves(t, lanereader.Current(), position)
			f.prune()
			f.requireKept(loser, position, "the loser")
			also()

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

	// A body stored without parent outputs names its spends by outpoint, whether or not the parent
	// is still there to read them from.
	for _, tc := range []struct {
		name                 string
		external, parentGone bool
	}{
		{name: "external", external: true},
		{name: "external, its parent is pruned", external: true, parentGone: true},
		{name: "inline"},
		{name: "inline, its parent is pruned", parentGone: true},
	} {
		t.Run("its body has no parent outputs, "+tc.name, func(t *testing.T) {
			f.use(t)

			f.s.UtxoStore.ExternalizeAllTransactions = tc.external
			t.Cleanup(func() { f.s.UtxoStore.ExternalizeAllTransactions = true })

			parent := f.minedParent(1)
			loser := loserSpending(t, parent, 1)

			for _, input := range loser.Inputs {
				input.PreviousTxScript, input.PreviousTxSatoshis = nil, 0
			}

			loser.SetExtended(false)

			_, _, err := f.store.SpendAndCreate(f.ctx, loser, 1000, utxo.WithLanePosition(f.position()),
				utxo.WithSkipExtendedInputs(true), utxo.WithSkipUTXOHashCheck(true))
			require.NoError(t, err)
			require.Equal(t, tc.external, f.record(loser, 0)[fields.External.String()] == true, "fixture: where the body is")
			f.copies.Add(loser)
			f.setConflicting(true, loser)

			if tc.parentGone {
				require.NoError(t, f.store.DeleteComplete(f.ctx, parent.TxIDChainHash()))
				f.agree("pruning the parent")
			}

			f.prune()

			f.requireRemoved(loser, "the loser")

			if !tc.parentGone {
				require.Nil(t, f.spenderOf(parent, 0), "the loser's input is free")
			}
		})
	}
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

// At lanes a parent whose record grew near the server's limit is marked childrenFull and is not
// removed as a loser, since a child it could not name may have a record.
func TestPrunerKeepsALoserWhoseListIsFullAtLanes(t *testing.T) {
	f := newLanesLosers(t)
	listBin, fullBin := fields.ConflictingChildren.String(), fields.ConflictingChildrenFull.String()

	keyOf := func(tx *bt.Tx) *aerospike.Key {
		key, err := aerospike.NewKey(f.store.GetNamespace(), f.store.GetName(), tx.TxIDChainHash().CloneBytes())
		require.NoError(t, err)

		return key
	}

	// grow appends count random names to the list of tx.
	grow := func(tx *bt.Tx, count int) aerospike.Error {
		names := make([]interface{}, count)

		for i := range names {
			name := make([]byte, chainhash.HashSize)
			_, err := rand.Read(name)
			require.NoError(t, err)

			names[i] = name
		}

		_, err := f.client.Operate(nil, keyOf(tx), aerospike.ListAppendOp(listBin, names...))

		return err
	}

	// create stores a conflicting record for tx, late enough not to be due at the prune.
	create := func(tx *bt.Tx) error {
		require.NoError(t, f.store.SetBlockHeight(1800))
		_, _, err := f.store.SpendAndCreate(f.ctx, tx, 1800, utxo.WithConflicting(true), utxo.WithCreateOnly(),
			utxo.WithLanePosition(f.position()))
		require.NoError(t, f.store.SetBlockHeight(1000))

		return err
	}

	store := func(tx *bt.Tx) {
		require.NoError(t, create(tx))
		f.copies.Add(tx)
	}

	// child stores a conflicting spend of output 0 of parent.
	child := func(parent *bt.Tx) *bt.Tx {
		tx := uniqueTx(laneChild(t, parent, 0))
		store(tx)

		return tx
	}

	// namedParent is a mined parent whose list was grown to about 700 KB, or not at all.
	namedParent := func(names int) *bt.Tx {
		parent := f.minedParent(1)

		if names > 0 {
			require.NoError(t, grow(parent, names))
		}

		return parent
	}

	const nearFull = 20_000

	// Both name writes mark: the create of a conflicting child, and SetConflicting.
	for _, tc := range []struct {
		name  string
		names int
		want  interface{}
	}{
		{name: "ordinary size"},
		{name: "near the limit", names: nearFull, want: 1},
	} {
		created := namedParent(tc.names)
		child(created)
		require.Equal(t, tc.want, f.record(created, 0)[fullBin], "a child's create, parent of %s", tc.name)

		marked := namedParent(tc.names)
		spender := loserSpending(t, marked, 1)
		f.spend(spender)
		f.setConflicting(true, spender)
		require.Equal(t, tc.want, f.record(marked, 0)[fullBin], "SetConflicting, parent of %s", tc.name)
	}

	parent := loserSpending(t, f.minedParent(1), 1)
	position := f.spend(parent)

	require.NoError(t, grow(parent, nearFull))
	first := child(parent)
	require.Contains(t, f.conflictingChildren(parent), first.TxIDChainHash().String())
	require.Equal(t, 1, f.record(parent, 0)[fullBin], "the parent is marked")

	// fill appends names until the server refuses even one more.
	fill := func(tx *bt.Tx) {
		for count, added := 4096, 0; count > 0; {
			err := grow(tx, count)
			if err == nil {
				added += count
				require.Less(t, added, 100_000, "fixture: the server limits the record")

				continue
			}

			require.True(t, err.Matches(types.RECORD_TOO_BIG), "%v", err)
			count /= 2
		}
	}

	fill(parent)
	second := child(parent)
	require.NotNil(t, f.record(second, 0), "the second child is stored")
	require.NotContains(t, f.conflictingChildren(parent), second.TxIDChainHash().String(), "the parent cannot take its name")

	// With a second parent the batch answers for each record, not for the whole call.
	other := f.minedParent(1)
	third := uniqueTx(laneChild(t, parent, 0))
	require.NoError(t, third.FromUTXOs(&bt.UTXO{TxIDHash: other.TxIDChainHash(), Vout: 0,
		LockingScript: other.Outputs[0].LockingScript, Satoshis: other.Outputs[0].Satoshis}))
	store(third)
	require.NotContains(t, f.conflictingChildren(parent), third.TxIDChainHash().String(), "the parent cannot take its name")
	f.requireListed(other, third)

	// A list bin that is no list refuses the append too.
	broken := f.minedParent(1)
	require.NoError(t, f.client.PutBins(nil, keyOf(broken), aerospike.NewBin(listBin, "not a list")))
	require.NotNil(t, f.record(child(broken), 0), "the child of a parent with no list is stored")

	const recordLimit = 1 << 20

	recordSize := func(tx *bt.Tx) int {
		rec, err := f.client.Operate(nil, keyOf(tx), aerospike.ExpReadOp("size", aerospike.ExpRecordSize(), aerospike.ExpReadFlagDefault))
		require.NoError(t, err)

		return rec.Bins["size"].(int)
	}

	pad := func(tx *bt.Tx, length int) {
		require.NoError(t, f.client.PutBins(nil, keyOf(tx), aerospike.NewBin("pad", make([]byte, length))))
	}

	// fullUnmarked is a spender whose list was filled without the store, so it has no mark, with free
	// bytes left under the server's limit: too few for a name. The mark takes 16.
	fullUnmarked := func(free int) (tx *bt.Tx, position uint64) {
		tx = loserSpending(t, f.minedParent(1), 1)
		position = f.spend(tx)

		pad(tx, 33)
		fill(tx)
		pad(tx, 33+recordLimit-recordSize(tx)-free)
		require.Equal(t, recordLimit-free, recordSize(tx), "fixture: the room left in the record")

		err := grow(tx, 1)
		require.Error(t, err, "fixture: no room for a name")
		require.True(t, err.Matches(types.RECORD_TOO_BIG), "%v", err)
		require.Nil(t, f.record(tx, 0)[fullBin], "fixture: the store never named a child of it")

		return tx, position
	}

	requireUnfinished := func(tx *bt.Tx) {
		bins := f.record(tx, 0)
		require.True(t, bins == nil || bins[fields.Creating.String()] != nil, "no finished child is left")
	}

	// The refused name write is followed by one of the mark alone.
	unmarked, unmarkedPosition := fullUnmarked(16)
	unnamed := child(unmarked)
	require.NotContains(t, f.conflictingChildren(unmarked), unnamed.TxIDChainHash().String(), "the parent cannot take its name")
	require.Equal(t, 1, f.record(unmarked, 0)[fullBin], "the parent is marked")

	// markWrite runs before, then answers with its error, for the write of the mark alone to tx.
	markWrite := func(tx *bt.Tx, before func() aerospike.Error) {
		key := keyOf(tx)

		f.store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			for _, record := range records {
				if write, ok := record.(*aerospike.BatchWrite); ok && write.Key.Equals(key) && len(write.Ops) == 1 {
					if err := before(); err != nil {
						return err
					}
				}
			}

			return f.client.Client.BatchOperate(policy, records)
		})
		t.Cleanup(func() { f.store.SetBatchOperateFn(nil) })
	}

	// A mark write that does not answer fails the create, and the retry marks.
	retried, _ := fullUnmarked(16)
	lost := uniqueTx(laneChild(t, retried, 0))
	markWrite(retried, func() aerospike.Error { return &aerospike.AerospikeError{ResultCode: types.TIMEOUT} })
	err := create(lost)
	require.Error(t, err)
	require.False(t, utxo.IsCreateOutcomeUnknown(err), "the parent refused the name for certain")
	f.store.SetBatchOperateFn(nil)
	requireUnfinished(lost)
	require.Nil(t, f.record(retried, 0)[fullBin])
	require.NoError(t, f.store.NameConflictingChild(f.ctx, lost))
	require.Equal(t, 1, f.record(retried, 0)[fullBin], "a roll-forward's name write marks the parent")

	// A parent that the mark write's filter refuses did not take the name.
	gone, _ := fullUnmarked(16)
	rolledBack := uniqueTx(laneChild(t, gone, 0))
	markWrite(gone, func() aerospike.Error {
		require.NoError(t, f.client.PutBins(nil, keyOf(gone), aerospike.NewBin(fields.Creating.String(), true)))

		return nil
	})
	require.ErrorContains(t, create(rolledBack), "did not take its name")
	f.store.SetBatchOperateFn(nil)
	f.requireNotStored(rolledBack, "the child of a parent that became unfinished")

	// With no room for the mark either, one name makes way for it.
	packed, packedPosition := fullUnmarked(0)
	names := f.conflictingChildren(packed)
	child(packed)
	require.Equal(t, 1, f.record(packed, 0)[fullBin], "the packed parent is marked")
	require.Equal(t, names[:len(names)-1], f.conflictingChildren(packed), "only the last name is gone")

	for _, tx := range []*bt.Tx{parent, unmarked, packed} {
		require.NoError(t, f.client.PutBins(nil, keyOf(tx), aerospike.NewBin(listBin, []interface{}{})))
	}

	f.setConflicting(true, parent, unmarked, packed)
	f.agree("marking the full parents")
	_, control, _ := f.dueLoser(1)
	hasChild := loserOutcomes(t, "has_child")

	f.prune()

	require.Greater(t, loserOutcomes(t, "has_child"), hasChild, "a marked parent is kept before any claim")
	f.requireRemoved(control, "control: a loser with no mark")
	f.requireKept(parent, position, "the parent whose list was full")
	require.NotNil(t, f.record(second, 0), "the child it could not name keeps its record")
	f.requireKept(unmarked, unmarkedPosition, "the parent marked by the write of the mark alone")
	require.NotNil(t, f.record(unnamed, 0), "the child it could not name keeps its record")
	f.requireKept(packed, packedPosition, "the parent that lost a name to the mark")

	// A loser whose list bin is no list is kept too: its claim is refused.
	_, unlisted, unlistedPosition := f.dueLoser(1)
	require.NoError(t, f.client.PutBins(nil, keyOf(unlisted), aerospike.NewBin(listBin, "not a list")))
	f.prune()
	f.requireKept(unlisted, unlistedPosition, "the loser whose list is no list")

	// A parent whose list is no list holds no name, so it does not stop the removal of its child.
	unreadable, orphan, _ := f.dueLoser(1)
	require.NoError(t, f.client.PutBins(nil, keyOf(unreadable), aerospike.NewBin(listBin, "not a list")))
	f.prune()
	f.requireRemoved(orphan, "the loser whose parent has no list")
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

// conflictRun stores the losers of a conflict run and returns the loser that holds or takes back
// parent's output, the winner that contests it, and the run, over the store and guard it is given.
type conflictRun func(t *testing.T, f *lanesLosers) (parent, loser, winner *bt.Tx, call conflictCall)

type conflictCall func(store utxo.Store, guards ...utxo.CurrentChainGuard) error

// wrappedStore is the store behind the decorators a node puts around it.
func (f *lanesLosers) wrappedStore() utxo.Store {
	f.t.Helper()

	inner := utxologger.New(f.ctx, ulogger.TestLogger{}, fault.NewUTXOStore(f.store, fault.NewPlan()))
	cached, err := txmetacache.NewTxMetaCache(f.ctx, f.s, ulogger.TestLogger{}, inner, txmetacache.Unallocated)
	require.NoError(f.t, err)

	return cached
}

// arrangeContestedLoser is ProcessConflicting taking a due loser's output for another spender.
func arrangeContestedLoser(t *testing.T, f *lanesLosers) (*bt.Tx, *bt.Tx, *bt.Tx, conflictCall) {
	parent, loser, _ := f.dueLoser(1)

	// The winner is stored late enough that it is not itself due at the prune height.
	return f.contest(t, parent, loser, 1800)
}

// arrangeDueContest is arrangeContestedLoser with a winner that is due at the prune height too.
func arrangeDueContest(t *testing.T, f *lanesLosers) (*bt.Tx, *bt.Tx, *bt.Tx, conflictCall) {
	parent, loser, _ := f.dueLoser(1)

	return f.contest(t, parent, loser, 1000)
}

// contest stores a winner for the output of parent that loser holds, and the run that takes it.
func (f *lanesLosers) contest(t *testing.T, parent, loser *bt.Tx, storedAt uint32) (*bt.Tx, *bt.Tx, *bt.Tx, conflictCall) {
	winner := loserSpending(t, parent, 2)

	require.NoError(t, f.store.SetBlockHeight(storedAt))
	_, _, err := f.store.SpendAndCreate(f.ctx, winner, storedAt, utxo.WithConflicting(true), utxo.WithCreateOnly(),
		utxo.WithLanePosition(f.position()))
	require.NoError(t, err)
	require.NoError(t, f.store.SetBlockHeight(1000))
	f.copies.Add(winner)

	return parent, loser, winner, func(store utxo.Store, _ ...utxo.CurrentChainGuard) error {
		_, _, err := utxo.ProcessConflicting(f.ctx, store, 1001, chainhash.Hash{}, []chainhash.Hash{*winner.TxIDChainHash()},
			map[chainhash.Hash]struct{}{}, utxo.NoAncestryGuard)

		return err
	}
}

// arrangeReversibleWinner is ReverseProcessConflicting giving a block's winner's output back to the
// loser with a child that it beat.
func arrangeReversibleWinner(t *testing.T, f *lanesLosers) (*bt.Tx, *bt.Tx, *bt.Tx, conflictCall) {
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

	return parent, loser, winner, func(store utxo.Store, guards ...utxo.CurrentChainGuard) error {
		_, _, err := utxo.ReverseProcessConflicting(f.ctx, store, 1002, chainhash.Hash{}, []chainhash.Hash{*winner.TxIDChainHash()}, guards...)

		return err
	}
}

// onFirstHold runs do just before the first plain write of tx's record that the store sends from
// now on, which in a conflict run is its hold, and reports in the returned flag that it ran.
func (f *lanesLosers) onFirstHold(tx *bt.Tx, do func()) *atomic.Bool {
	f.t.Helper()

	key, err := aerospike.NewKey(f.store.GetNamespace(), f.store.GetName(), tx.TxIDChainHash().CloneBytes())
	require.NoError(f.t, err)

	ran := &atomic.Bool{}

	f.store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
		for _, record := range records {
			// a hold is a plain write, not a store call
			if write, ok := record.(*aerospike.BatchWrite); ok && !isStoreCall(record) && write.Key.Equals(key) && ran.CompareAndSwap(false, true) {
				do()
			}
		}

		return f.client.Client.BatchOperate(policy, records)
	})
	f.t.Cleanup(func() { f.store.SetBatchOperateFn(nil) })

	return ran
}

// A loser the pruner takes just before a conflict run holds it fails the run with nothing changed,
// and the run after it succeeds.
func TestPruneJustBeforeAConflictRunHoldsAtLanes(t *testing.T) {
	for _, tc := range []struct {
		name    string
		arrange conflictRun
		// before and after say whether the winner holds parent's output and is not conflicting, after
		// the refused run and after the one that succeeds. A reverse whose counter is gone demotes the
		// winner and restores no one.
		before, after bool
		// wrapped runs over the node's decorators, and guarded under the chain guard block assembly
		// passes: a layer that does not pass the holds on would let the run succeed.
		wrapped, guarded bool
	}{
		{name: "ProcessConflicting", arrange: arrangeContestedLoser, after: true},
		{name: "ProcessConflicting through the store's decorators", arrange: arrangeContestedLoser, after: true, wrapped: true},
		{name: "ReverseProcessConflicting", arrange: arrangeReversibleWinner, before: true},
		{name: "ReverseProcessConflicting under the chain guard", arrange: arrangeReversibleWinner, before: true, guarded: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLanesLosers(t)
			parent, loser, winner, call := tc.arrange(t, f)
			f.atPruneHeight(t)

			var pruneErr error

			held := f.onFirstHold(loser, func() {
				_, pruneErr = f.svc.Prune(f.ctx, loserPruneHeight, "lanes-loser")
			})

			var (
				store  utxo.Store = f.store
				guards []utxo.CurrentChainGuard
			)

			if tc.wrapped {
				store = f.wrappedStore()
			}

			if tc.guarded {
				guards = append(guards, utxo.NewCurrentChainGuard(func(context.Context, []uint32) (bool, error) { return false, nil }))
			}

			err := call(store, guards...)
			f.store.SetBatchOperateFn(nil)

			require.True(t, held.Load(), "the run held the loser")
			require.NoError(t, pruneErr)
			require.True(t, errors.IsRetryableError(err), "%v", err)
			f.requireRemoved(loser, "the loser the pass took")
			f.agree("the refused run")

			winnerHolds := func() bool {
				spender := f.spenderOf(parent, 0)
				data := f.record(winner, 0)

				return spender != nil && *spender == *winner.TxIDChainHash() && data[fields.Conflicting.String()] != true
			}
			require.Equal(t, tc.before, winnerHolds(), "nothing changed")

			require.NoError(t, call(store, guards...), "the next run")
			require.Equal(t, tc.after, winnerHolds())
			f.agree("the next run")
		})
	}
}

// Below lanes the store holds nothing: a conflicting create stores its record in one write,
// finished, and a conflict run marks no record block seen.
func TestConflictWritesBelowLanes(t *testing.T) {
	f := newLanesLosers(t, func(s *settings.Settings) { s.UtxoStore.LaneMigration = settings.LaneMigrationShadow })
	require.False(t, utxo.HoldsLosers(f.wrappedStore()))

	parent, loser, _ := f.dueLoser(1)
	winner := loserSpending(t, parent, 2)

	key, err := aerospike.NewKey(f.store.GetNamespace(), f.store.GetName(), winner.TxIDChainHash().CloneBytes())
	require.NoError(t, err)

	var writes atomic.Int32

	f.store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
		for _, r := range records {
			if write, ok := r.(*aerospike.BatchWrite); ok && write.Key.Equals(key) {
				writes.Add(1)
			}
		}

		return f.client.Client.BatchOperate(policy, records)
	})
	t.Cleanup(func() { f.store.SetBatchOperateFn(nil) })

	_, _, err2 := f.store.SpendAndCreate(f.ctx, winner, 1000, utxo.WithConflicting(true), utxo.WithCreateOnly(),
		utxo.WithLanePosition(f.position()))
	require.NoError(t, err2)
	f.store.SetBatchOperateFn(nil)
	require.EqualValues(t, 1, writes.Load(), "one write stores the record")
	require.Nil(t, f.record(winner, 0)[fields.Creating.String()])

	_, _, err2 = utxo.ProcessConflicting(f.ctx, f.store, 1001, chainhash.Hash{}, []chainhash.Hash{*winner.TxIDChainHash()},
		map[chainhash.Hash]struct{}{}, utxo.NoAncestryGuard)
	require.NoError(t, err2)

	for _, tx := range []*bt.Tx{winner, loser} {
		require.Nil(t, f.record(tx, 0)[fields.BlockSeen.String()], "no record is held")
	}
}

// replayOwnersGone reads the count of outputs replays left free for a removed spender.
func replayOwnersGone(t *testing.T) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	for _, family := range families {
		if family.GetName() == "teranode_utxo_conflict_replay_owner_gone_total" {
			return family.GetMetric()[0].GetCounter().GetValue()
		}
	}

	require.FailNow(t, "the counter is not registered")

	return 0
}

// arrangeContestedLoserWithChild is arrangeContestedLoser with a child of the loser, which no
// output of the contested parent names.
func arrangeContestedLoserWithChild(t *testing.T, f *lanesLosers) (*bt.Tx, *bt.Tx, *bt.Tx, conflictCall) {
	parent := f.minedParent(1)
	loser := loserSpending(t, parent, 1)
	f.spend(loser)
	child := loserSpending(t, loser, 1)
	f.spend(child)
	f.setConflicting(true, loser, child)
	f.agree("marking a loser and its child")

	return f.contest(t, parent, loser, 1800)
}

// A conflict run holds a conflicting parent that only its spends name.
func TestConflictRunHoldsAConflictingParentAtLanes(t *testing.T) {
	for _, tc := range []struct {
		name    string
		arrange conflictRun
	}{
		{name: "ProcessConflicting", arrange: arrangeContestedLoser},
		{name: "ReverseProcessConflicting", arrange: arrangeReversibleWinner},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLanesLosers(t)
			parent, _, _, call := tc.arrange(t, f)
			f.setConflicting(true, parent)
			require.Nil(t, f.record(parent, 0)[fields.BlockSeen.String()], "precondition: not held")

			require.NoError(t, call(f.store))
			require.Equal(t, true, f.record(parent, 0)[fields.BlockSeen.String()], "the run held the parent")
		})
	}
}

// A replayed rollback holds the records it names, and leaves free an output whose recorded owner
// the pruner removed.
func TestReplayedConflictRollbackBesideThePrunerAtLanes(t *testing.T) {
	for _, tc := range []struct {
		name string
		// arrange is arrangeContestedLoser when nil.
		arrange conflictRun
		// removed takes the loser before the replay, and atHold just before the replay holds it.
		removed, atHold bool
		// resumed stops a first replay after it started rolling back, and takes the loser before the
		// one that resumes it, once the first one's hold has run out.
		resumed bool
		// unapplied stops the run at the winner's first flag write, so the winner is still a loser
		// that the pruner removes with the owner.
		unapplied bool
		// guarded replays under the chain guard block assembly passes, which must pass the holds on.
		guarded bool
	}{
		{name: "the owner is stored"},
		{name: "the pruner removed the owner and the unapplied winner", removed: true, unapplied: true, arrange: arrangeDueContest},
		{name: "the pruner removed the owner", removed: true},
		{name: "the pruner removed the owner and its child", removed: true, arrange: arrangeContestedLoserWithChild},
		{name: "the pruner takes the owner just before the hold", atHold: true},
		{name: "the pruner takes the owner just before the hold, under the chain guard", atHold: true, guarded: true},
		{name: "the pruner takes the owner before a replay resumes", resumed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLanesLosers(t)

			arrange := tc.arrange
			if arrange == nil {
				arrange = arrangeContestedLoser
			}

			parent, loser, winner, call := arrange(t, f)

			// The run stops at one of the winner's flag writes, and no write after it lands, as when the
			// process stops there.
			stopAt := int32(2)
			if tc.unapplied {
				stopAt = 1
			}
			winnerKey, keyErr := aerospike.NewKey(f.store.GetNamespace(), f.store.GetName(), winner.TxIDChainHash().CloneBytes())
			require.NoError(t, keyErr)

			var (
				flagWrites atomic.Int32
				stopped    atomic.Bool
			)

			f.store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
				for _, record := range records {
					if isStoreCall(record) && record.BatchRec().Key.Equals(winnerKey) && flagWrites.Add(1) == stopAt {
						stopped.Store(true)
					}

					if _, read := record.(*aerospike.BatchRead); !read && stopped.Load() {
						return &aerospike.AerospikeError{ResultCode: types.TIMEOUT}
					}
				}

				return f.client.Client.BatchOperate(policy, records)
			})
			t.Cleanup(func() { f.store.SetBatchOperateFn(nil) })
			require.Error(t, call(f.store))
			f.store.SetBatchOperateFn(nil)
			require.True(t, stopped.Load(), "the run stopped where the test meant it to")

			pending, err := f.store.PendingConflictIntents(f.ctx)
			require.NoError(t, err)
			require.Len(t, pending, 1)

			// The first replay of a resumed row stops after it started rolling back, early enough that
			// its hold has run out by the prune height.
			if tc.resumed {
				f.store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
					for _, record := range records {
						if isStoreCall(record) && record.BatchRec().Key.Equals(winnerKey) {
							return &aerospike.AerospikeError{ResultCode: types.TIMEOUT}
						}
					}

					return f.client.Client.BatchOperate(policy, records)
				})

				_, err = utxo.RollbackConflictIntent(f.ctx, f.store, pending[0])
				require.Error(t, err, "the first replay stops")
				f.store.SetBatchOperateFn(nil)
			}

			f.atPruneHeight(t)

			prune := func() {
				_, err := f.svc.Prune(f.ctx, loserPruneHeight, "lanes-loser")
				require.NoError(t, err)
			}

			if tc.removed || tc.resumed {
				prune()
				f.requireRemoved(loser, "the recorded owner")
			}

			var held *atomic.Bool
			if tc.atHold {
				held = f.onFirstHold(loser, prune)
			}

			left := replayOwnersGone(t)

			var guards []utxo.CurrentChainGuard
			if tc.guarded {
				guards = append(guards, utxo.NewCurrentChainGuard(func(context.Context, []uint32) (bool, error) { return false, nil }))
			}

			_, err = utxo.RollbackConflictIntent(f.ctx, f.store, pending[0], guards...)
			f.store.SetBatchOperateFn(nil)
			require.NoError(t, err)

			if tc.atHold {
				require.True(t, held.Load(), "the replay held the owner")
			}

			if tc.unapplied {
				f.requireRemoved(winner, "the unapplied winner")
			} else {
				require.Equal(t, true, f.record(winner, 0)[fields.Conflicting.String()], "the winner ends as before the run")
			}

			if tc.removed || tc.atHold || tc.resumed {
				require.Nil(t, f.spenderOf(parent, 0), "a removed owner is not written back")
				require.InDelta(t, left+1, replayOwnersGone(t), 0)
			} else {
				require.Equal(t, *loser.TxIDChainHash(), *f.spenderOf(parent, 0))
			}

			f.agree("the replayed rollback")
		})
	}
}

// A conflict run holds every loser it names, so a prune pass during a run that then fails leaves no
// output naming a removed record.
func TestPruneDuringAFailedConflictRunAtLanes(t *testing.T) {
	type run struct {
		// arrange stores the losers and returns the loser that holds or takes back parent's output,
		// the winner that contests it, and the run.
		arrange conflictRun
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
			arrange: arrangeContestedLoser}},
		{name: "ReverseProcessConflicting brings the losers back", run: run{failLoser: true, failAt: 1,
			arrange: arrangeReversibleWinner}},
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
				// The flag writes are store function calls; a hold is a plain write and does not count.
				for _, record := range records {
					if isStoreCall(record) && record.BatchRec().Key.Equals(key) {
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

			err := call(f.store)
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

// The placeholder a removed loser leaves holds no transaction: a read of its body answers not found,
// and leaves the other reads of its batch as they are.
func TestReadingARemovedLoserAtLanes(t *testing.T) {
	f := newLanesLosers(t)
	_, loser, _ := f.dueLoser(1)
	other := f.minedParent(1)
	f.atPruneHeight(t)

	_, err := f.svc.Prune(f.ctx, loserPruneHeight, "lanes-loser")
	require.NoError(t, err)
	f.requireRemoved(loser, "the due loser")

	for _, field := range []fields.FieldName{fields.Tx, fields.Inputs, fields.Outputs} {
		t.Run(field.String(), func(t *testing.T) {
			_, err := f.store.Get(f.ctx, loser.TxIDChainHash(), field)
			require.ErrorIs(t, err, errors.ErrTxNotFound)

			items := []*utxo.UnresolvedMetaData{{Hash: *loser.TxIDChainHash()}, {Hash: *other.TxIDChainHash(), Idx: 1}}

			// Twice, since a caller that retries passes the items back as the store left them.
			for range 2 {
				require.NoError(t, f.store.BatchDecorate(f.ctx, items, field))
				require.ErrorIs(t, items[0].Err, errors.ErrTxNotFound)
				require.Nil(t, items[0].Data)
				require.NoError(t, items[1].Err)
				require.NotNil(t, items[1].Data.Tx, "the transaction read beside it")
			}

			for _, marker := range []fields.FieldName{fields.Creating, fields.RollingBack} {
				data, err := f.store.Get(f.ctx, loser.TxIDChainHash(), field, marker)
				require.NoError(t, err)
				require.True(t, data.Creating && data.RollingBack && data.Hold, "asked for %s", marker)
				require.Nil(t, data.Tx)
			}
		})
	}

	data, err := f.store.Get(f.ctx, loser.TxIDChainHash(), fields.Hold)
	require.NoError(t, err)
	require.True(t, data.Hold, "asked for the hold itself")

	// Only the reversal of a loser counts a placeholder parent as gone. Any other unspend of one of
	// its outputs still fails with an error no caller reads as a spend never made.
	child := loserSpending(t, loser, 1)
	spends, err := utxo.GetSpends(child)
	require.NoError(t, err)

	err = f.store.Unspend(f.ctx, spends)
	require.Error(t, err)
	require.False(t, utxo.IsNeverSpentErr(err), "%v", err)

	// fields.TxInpoints asks for no body, so its read of a placeholder fails as it did, on the items
	// a first call leaves behind too.
	items := []*utxo.UnresolvedMetaData{{Hash: *loser.TxIDChainHash()}}
	for range 2 {
		require.NoError(t, f.store.BatchDecorate(f.ctx, items, fields.TxInpoints))
		require.ErrorIs(t, items[0].Err, errors.ErrStorageError)
		require.NotErrorIs(t, items[0].Err, errors.ErrTxNotFound)
		items[0].Err = nil
	}
}

// A counter the pruner removes between a reverse's choice of it and the read of its body refuses the
// reverse retryably, with the winner still holding the output.
func TestReverseWhoseCounterGoesBeforeItsReadAtLanes(t *testing.T) {
	f := newLanesLosers(t)
	parent, loser, winner, call := arrangeReversibleWinner(t, f)
	f.atPruneHeight(t)

	key, err := aerospike.NewKey(f.store.GetNamespace(), f.store.GetName(), loser.TxIDChainHash().CloneBytes())
	require.NoError(t, err)

	var (
		taken    atomic.Bool
		pruneErr error
	)

	f.store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
		for _, r := range records {
			read, ok := r.(*aerospike.BatchRead)
			if ok && read.Key.Equals(key) && slices.Contains(read.BinNames, fields.Outputs.String()) && taken.CompareAndSwap(false, true) {
				_, pruneErr = f.svc.Prune(f.ctx, loserPruneHeight, "lanes-loser")
			}
		}

		return f.client.Client.BatchOperate(policy, records)
	})
	t.Cleanup(func() { f.store.SetBatchOperateFn(nil) })

	runErr := call(f.store)
	f.store.SetBatchOperateFn(nil)

	require.True(t, taken.Load(), "the run read the counter's body")
	require.NoError(t, pruneErr)
	f.requireRemoved(loser, "the counter the pass took")
	require.True(t, errors.IsRetryableError(runErr), "%v", runErr)
	require.ErrorIs(t, runErr, errors.ErrStorageError)
	require.NotErrorIs(t, runErr, errors.ErrTxNotFound)

	spender := f.spenderOf(parent, 0)
	require.NotNil(t, spender)
	require.Equal(t, *winner.TxIDChainHash(), *spender)
	require.NotEqual(t, true, f.record(winner, 0)[fields.Conflicting.String()], "the winner is not demoted")
	f.agree("the refused reverse")
}

// A winner the pruner removed leaves the run nothing to apply: it is refused retryably, whether it
// was gone when the run read it or goes just before the run holds it, and nothing changes.
func TestConflictRunOnARemovedWinnerAtLanes(t *testing.T) {
	for _, beforeTheRead := range []bool{true, false} {
		t.Run(fmt.Sprintf("gone before it is read %v", beforeTheRead), func(t *testing.T) {
			f := newLanesLosers(t)
			parent := f.minedParent(1)
			loser := loserSpending(t, parent, 1)
			f.spend(loser)

			winner := loserSpending(t, parent, 2)
			_, _, err := f.store.SpendAndCreate(f.ctx, winner, 1000, utxo.WithConflicting(true), utxo.WithCreateOnly(),
				utxo.WithLanePosition(f.position()))
			require.NoError(t, err)
			f.copies.Add(winner)
			f.atPruneHeight(t)

			var pruneErr error

			prune := func() { _, pruneErr = f.svc.Prune(f.ctx, loserPruneHeight, "lanes-loser") }

			held := &atomic.Bool{}
			if beforeTheRead {
				prune()
				held.Store(true)
			} else {
				held = f.onFirstHold(winner, prune)
			}

			before := []aerospike.BinMap{f.record(parent, 0), f.record(loser, 0)}

			_, _, err = utxo.ProcessConflicting(f.ctx, f.store, 1001, chainhash.Hash{}, []chainhash.Hash{*winner.TxIDChainHash()},
				map[chainhash.Hash]struct{}{}, utxo.NoAncestryGuard)
			f.store.SetBatchOperateFn(nil)

			require.True(t, held.Load())
			require.NoError(t, pruneErr)
			f.requireRemoved(winner, "the winner the pass took")
			require.True(t, errors.IsRetryableError(err), "%v", err)
			require.ErrorIs(t, err, errors.ErrStorageError)
			require.NotErrorIs(t, err, errors.ErrTxNotFound, "no caller reads an absent transaction in it")

			parentBins, loserBins := f.record(parent, 0), f.record(loser, 0)
			require.Equal(t, before[0][fields.Utxos.String()], parentBins[fields.Utxos.String()], "the loser still holds the output")
			require.Equal(t, before[1], loserBins, "nothing changed")
			f.agree("the refused run")
		})
	}
}

// A conflict run that meets a record it lists stopped part way, unfinished or half removed, ends
// that record and is refused, so the next run finds it gone or final without waiting for the pruner.
func TestConflictRunEndsAStoppedRecordAtLanes(t *testing.T) {
	// requireRefused runs a conflict run that must be refused with a retryable error and no verdict.
	requireRefused := func(t *testing.T, f *lanesLosers, call conflictCall) {
		err := call(f.store)
		require.True(t, errors.IsRetryableError(err), "%v", err)
		require.ErrorIs(t, err, errors.ErrStorageError)
		require.NotErrorIs(t, err, errors.ErrTxNotFound)
		require.NotErrorIs(t, err, errors.ErrTxConflicting)
		f.agree("the refused run")
	}
	// won is a conflict a block has resolved: the winner holds the parent's output.
	won := func(t *testing.T, f *lanesLosers) (*bt.Tx, *bt.Tx, *bt.Tx, conflictCall) {
		parent, loser, winner, _ := arrangeContestedLoser(t, f)
		winDoubleSpend(t, f.ctx, f.store, winner, utxo.MinedBlockInfo{BlockID: 77, BlockHeight: 1001, OnLongestChain: true})
		f.agree("the block's winner")

		return parent, loser, winner, func(store utxo.Store, _ ...utxo.CurrentChainGuard) error {
			_, _, err := utxo.ReverseProcessConflicting(f.ctx, store, 1002, chainhash.Hash{}, []chainhash.Hash{*winner.TxIDChainHash()})

			return err
		}
	}

	for _, begun := range []bool{false, true} {
		t.Run(fmt.Sprintf("a loser's child whose creator died, finalize begun %v", begun), func(t *testing.T) {
			f := newLanesLosers(t)
			parent, loser, winner, call := arrangeContestedLoser(t, f)

			// enough outputs for a second record, so that a finalize has a point where it has begun
			outputs := 1
			if begun {
				outputs = f.s.UtxoStore.UtxoBatchSize + 1
			}

			child := loserSpending(t, loser, outputs)
			child.Outputs[0].Satoshis = 100
			if begun {
				f.deadFinalizer(child, f.lanePositionOf(loser))
			} else {
				f.deadCreator(child, f.lanePositionOf(loser))
			}

			f.requireListed(loser, child)

			requireRefused(t, f, call)

			if begun {
				require.Nil(t, f.record(child, 0)[fields.Creating.String()], "it is completed")
				require.Equal(t, true, f.record(child, 0)[fields.Conflicting.String()])
				f.copies.Add(child)
			} else {
				f.requireNotStored(child, "the ended child")
				f.requireNotListed(loser, child)
			}

			require.NoError(t, call(f.store), "the next run, with the placeholder still there")
			require.Equal(t, winner.TxIDChainHash(), f.spenderOf(parent, 0))
			require.NotEqual(t, true, f.record(winner, 0)[fields.Conflicting.String()])
			f.agree("the next run")
		})

		// A layer that hid the ending from a reverse would leave the record in its way for good: the
		// node's decorators, and the chain guard block assembly passes.
		for _, via := range []string{"the store", "the node's decorators", "the chain guard"} {
			t.Run(fmt.Sprintf("a counter whose creator died, finalize begun %v, through %s", begun, via), func(t *testing.T) {
				f := newLanesLosers(t)
				parent := f.minedParent(1)
				winner := loserSpending(t, parent, 1)
				_, _, err := f.store.SpendAndCreate(f.ctx, winner, 1000, utxo.WithConflicting(true), utxo.WithCreateOnly(),
					utxo.WithLanePosition(f.position()))
				require.NoError(t, err)
				f.copies.Add(winner)
				winDoubleSpend(t, f.ctx, f.store, winner, utxo.MinedBlockInfo{BlockID: 77, BlockHeight: 1001, OnLongestChain: true})

				outputs := 2
				if begun {
					outputs = f.s.UtxoStore.UtxoBatchSize + 1
				}

				counter := loserSpending(t, parent, outputs)
				if begun {
					f.deadFinalizer(counter, f.lanePositionOf(parent))
				} else {
					f.deadCreator(counter, f.lanePositionOf(parent))
				}

				call := func(store utxo.Store, _ ...utxo.CurrentChainGuard) error {
					var guards []utxo.CurrentChainGuard

					switch via {
					case "the node's decorators":
						store = f.wrappedStore()
					case "the chain guard":
						guards = append(guards, utxo.NewCurrentChainGuard(func(context.Context, []uint32) (bool, error) { return false, nil }))
					}

					_, _, err := utxo.ReverseProcessConflicting(f.ctx, store, 1002, chainhash.Hash{}, []chainhash.Hash{*winner.TxIDChainHash()}, guards...)

					return err
				}
				requireRefused(t, f, call)

				if begun {
					require.Nil(t, f.record(counter, 0)[fields.Creating.String()], "it is completed")
					f.copies.Add(counter)
				} else {
					f.requireNotStored(counter, "the ended counter")
					f.requireNotListed(parent, counter)
				}

				require.NoError(t, call(f.store), "the next run, with the placeholder still there")
				require.Equal(t, true, f.record(winner, 0)[fields.Conflicting.String()], "the winner is demoted")

				if begun {
					require.Equal(t, counter.TxIDChainHash(), f.spenderOf(parent, 0))
				} else {
					require.Nil(t, f.spenderOf(parent, 0), "a counter that never stored leaves no one to restore")
				}

				f.agree("the next run")
			})
		}
	}

	for _, stop := range []struct {
		name   string
		step   string // the write of the removal at which the pruner stops
		landed bool
	}{
		{name: "after the claim", step: "free"},
		{name: "after freeing", step: "free", landed: true},
		{name: "before the name is off", step: "name"},
	} {
		for _, arrange := range []struct {
			name    string
			arrange conflictRun
			forward bool
		}{
			{name: "forward", arrange: arrangeContestedLoser, forward: true},
			{name: "reverse", arrange: won},
		} {
			t.Run(fmt.Sprintf("%s on a loser the pruner left %s", arrange.name, stop.name), func(t *testing.T) {
				f := newLanesLosers(t)
				parent, loser, winner, call := arrange.arrange(t, f)
				f.atPruneHeight(t)

				f.store.SetShedWriteFn(func(step string, write func() aerospike.Error) aerospike.Error {
					if step != stop.step {
						return write()
					}

					if stop.landed {
						if writeErr := write(); writeErr != nil {
							return writeErr
						}
					}

					return aerospike.ErrNetwork
				})
				_, _ = f.svc.Prune(f.ctx, loserPruneHeight, "lanes-loser")
				f.store.SetShedWriteFn(nil)

				before := f.record(loser, 0)
				require.Equal(t, true, before[fields.RollingBack.String()], "precondition: the removal stopped part way")
				require.Nil(t, before[fields.Hold.String()])

				// A forward run reaches a loser only as the spender of one of the winner's inputs, which
				// it no longer is once freed: the run goes through and leaves the record to the pruner.
				if arrange.forward && (stop.landed || stop.step != "free") {
					require.NoError(t, call(f.store))
					require.Equal(t, winner.TxIDChainHash(), f.spenderOf(parent, 0))
					require.Equal(t, before, f.record(loser, 0), "untouched")

					f.expireClaim(loser)
					ended, err := utxo.FinishRollBackCreating(f.ctx, ulogger.NewErrorTestLogger(t), f.store, loser, before[fields.Attempt.String()].([]byte), false)
					require.NoError(t, err)
					require.True(t, ended)
					require.Equal(t, winner.TxIDChainHash(), f.spenderOf(parent, 0))
					f.requireNotListed(parent, loser)
					f.agree("the removal finished after the run")

					return
				}

				// while the pruner's claim is live the record is its own
				requireRefused(t, f, call)
				require.Equal(t, before, f.record(loser, 0), "untouched")

				f.expireClaim(loser)
				requireRefused(t, f, call)
				f.requireRemoved(loser, "the loser the run ended")

				require.NoError(t, call(f.store), "the next run")

				if arrange.forward {
					require.Equal(t, winner.TxIDChainHash(), f.spenderOf(parent, 0))
				} else {
					require.Nil(t, f.spenderOf(parent, 0))
					require.Equal(t, true, f.record(winner, 0)[fields.Conflicting.String()])
				}

				f.agree("the next run")
			})
		}
	}

	t.Run("a live lease leaves the record to its creator", func(t *testing.T) {
		f := newLanesLosers(t)
		_, loser, _, call := arrangeContestedLoser(t, f)
		child := loserSpending(t, loser, 1)
		attempt := f.deadCreator(child, f.lanePositionOf(loser))
		_, took, err := f.store.TakeSpendLease(f.ctx, child.TxIDChainHash(), attempt)
		require.NoError(t, err)
		require.True(t, took)

		before := f.record(child, 0)
		requireRefused(t, f, call)
		require.Equal(t, before, f.record(child, 0), "untouched")
		f.requireListed(loser, child)
	})

	t.Run("an unfinished winner is left as it is", func(t *testing.T) {
		f := newLanesLosers(t)
		parent := f.minedParent(1)
		loser := loserSpending(t, parent, 1)
		f.spend(loser)
		winner := loserSpending(t, parent, 2)
		f.deadCreator(winner, f.lanePositionOf(parent))
		before := f.record(winner, 0)

		requireRefused(t, f, func(store utxo.Store, _ ...utxo.CurrentChainGuard) error {
			_, _, err := utxo.ProcessConflicting(f.ctx, store, 1001, chainhash.Hash{}, []chainhash.Hash{*winner.TxIDChainHash()},
				map[chainhash.Hash]struct{}{}, utxo.NoAncestryGuard)

			return err
		})
		require.Equal(t, before, f.record(winner, 0), "untouched")
	})
}

// deadFinalizer stores child, whose outputs need more than one record, as a conflicting record
// whose creator named its parents, began its finalize and was never heard from again.
func (f *lanesLosers) deadFinalizer(child *bt.Tx, parentPositions ...uint64) {
	f.t.Helper()

	page, err := aerospike.NewKey(f.store.GetNamespace(), f.store.GetName(), uaerospike.CalculateKeySourceInternal(child.TxIDChainHash(), 1))
	require.NoError(f.t, err)

	var stopped atomic.Bool

	f.store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
		for _, r := range records {
			write, ok := r.(*aerospike.BatchWrite)
			if ok && write.Key.Equals(page) && (write.Policy == nil || write.Policy.RecordExistsAction != aerospike.CREATE_ONLY) {
				stopped.Store(true)
			}
		}

		if stopped.Load() {
			return &aerospike.AerospikeError{ResultCode: types.TIMEOUT}
		}

		return f.client.Client.BatchOperate(policy, records)
	})
	_, _, createErr := f.store.SpendAndCreate(f.ctx, child, 1001, utxo.WithConflicting(true), utxo.WithCreateOnly(),
		utxo.WithLanePosition(f.position()), utxo.WithParentLanePositions(parentPositions))
	f.store.SetBatchOperateFn(nil)
	require.Error(f.t, createErr)

	bins := f.record(child, 0)
	require.NotNil(f.t, bins[fields.Creating.String()], "precondition: the record is unfinished")
	require.NotNil(f.t, bins[fields.Finalizing.String()], "precondition: its finalize has begun")

	if bins[fields.Spenders.String()] != nil {
		f.expireLeases(child)
	}
}
