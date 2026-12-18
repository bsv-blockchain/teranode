package subtreevalidation

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/lanereader/lanetest"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// parentsBatch builds a batchState over txs with every transaction missing,
// as processTransactionsBatched does before resolveFromMemory.
func parentsBatch(txs []*bt.Tx) *batchState {
	b := &batchState{
		txs:      txs,
		hashes:   make([]chainhash.Hash, len(txs)),
		position: make(map[chainhash.Hash]int, len(txs)),
		heights:  make([][]uint32, len(txs)),
		parents:  make([][]int, len(txs)),
		fallback: make([]bool, len(txs)),
	}

	for i, tx := range txs {
		b.hashes[i] = *tx.TxIDChainHash()
		b.position[b.hashes[i]] = i
		b.missing = append(b.missing, i)
	}

	return b
}

// spendOf builds a transaction spending the given outputs of the given
// parents, with one OP_TRUE output.
func spendOf(tb testing.TB, lockTime uint32, parents []*bt.Tx, vouts []uint32) *bt.Tx {
	tb.Helper()

	tx := bt.NewTx()
	tx.LockTime = lockTime

	for n, p := range parents {
		in := &bt.Input{PreviousTxOutIndex: vouts[n], UnlockingScript: bscript.NewFromBytes([]byte{}), SequenceNumber: 0xffffffff}
		require.NoError(tb, in.PreviousTxIDAdd(p.TxIDChainHash()))
		tx.Inputs = append(tx.Inputs, in)
	}

	tx.AddOutput(&bt.Output{Satoshis: 1000, LockingScript: opTrue})

	return tx
}

// outsideTx builds a transaction with nOutputs OP_TRUE outputs spending an
// outpoint outside the batch.
func outsideTx(tb testing.TB, seed uint32, nOutputs int) *bt.Tx {
	tb.Helper()

	tx := bt.NewTx()
	tx.LockTime = seed

	in := &bt.Input{PreviousTxOutIndex: 0, UnlockingScript: bscript.NewFromBytes([]byte{0x00}), SequenceNumber: 0xffffffff}
	require.NoError(tb, in.PreviousTxIDAdd(&chainhash.Hash{0xaa, byte(seed), byte(seed >> 8), byte(seed >> 16)}))
	tx.Inputs = append(tx.Inputs, in)

	for i := 0; i < nOutputs; i++ {
		tx.AddOutput(&bt.Output{Satoshis: 1000, LockingScript: opTrue})
	}

	return tx
}

// A transaction spending several outputs of one same-batch parent records that
// parent once, and its distinct parents appear in the order its inputs name
// them.
func TestResolveFromMemory_ParentsDeduplicatedInOrder(t *testing.T) {
	a := outsideTx(t, 1, 3)
	b := outsideTx(t, 2, 2)
	c := outsideTx(t, 3, 1)
	child := spendOf(t, 4, []*bt.Tx{b, a, b, a, c, a}, []uint32{0, 0, 1, 2, 0, 1})
	grandchild := spendOf(t, 5, []*bt.Tx{child}, []uint32{0})

	batch := parentsBatch([]*bt.Tx{a, b, c, child, grandchild})

	_, _, err := resolveFromMemory(batch, batchedTestHeight)
	require.NoError(t, err)
	require.Equal(t, [][]int{nil, nil, nil, {1, 0, 2}, {3}}, batch.parents)
}

func BenchmarkResolveFromMemory_FanIn(b *testing.B) {
	for _, n := range []int{80_000, 160_000} {
		b.Run(fmt.Sprintf("parents=%d", n), func(b *testing.B) {
			txs := make([]*bt.Tx, 0, n+1)
			vouts := make([]uint32, n)

			for i := 0; i < n; i++ {
				txs = append(txs, outsideTx(b, uint32(i), 1)) //nolint:gosec // test data
			}

			txs = append(txs, spendOf(b, 0xffffffff, txs, vouts))
			batch := parentsBatch(txs)

			b.ResetTimer()

			for i := 0; i < b.N; i++ {
				for j := range batch.parents {
					batch.parents[j] = nil
				}

				if _, _, err := resolveFromMemory(batch, batchedTestHeight); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// A block whose transaction spends several outputs of the same in-block parents,
// in an interleaved order, is checked and written whole on the batch path: every
// record is created and every one of those outputs is spent by the right input.
func TestCheckBlockSubtreesBatched_RepeatedInBlockParents(t *testing.T) {
	f := newBatchedFixture(t, blockchain.FSMStateCATCHINGBLOCKS)

	roots := []*bt.Tx{storedRoot(t, f, 1, opTrue), storedRoot(t, f, 2, opTrue), storedRoot(t, f, 3, opTrue)}
	a := opTrueTx(t, 11, []*bt.Tx{roots[0]}, []uint32{0})
	b := opTrueTx(t, 12, []*bt.Tx{roots[1]}, []uint32{0})
	c := opTrueTx(t, 13, []*bt.Tx{roots[2]}, []uint32{0})
	child := opTrueTx(t, 14, []*bt.Tx{b, a, b, c, a}, []uint32{0, 0, 1, 0, 1})
	grandchild := opTrueTx(t, 15, []*bt.Tx{child}, []uint32{0})
	txs := []*bt.Tx{a, b, c, child, grandchild}

	require.NoError(t, checkBlock(t, f, storeBlock(t, f, txs, false)))
	require.Positive(t, f.store.multiCalls.Load(), "catch-up above the checkpoint must take the batch path")

	requireCreatedUnmined(t, f, txs)

	for _, s := range []struct {
		parent *bt.Tx
		vout   uint32
		child  *bt.Tx
		vin    int
	}{{b, 0, child, 0}, {a, 0, child, 1}, {b, 1, child, 2}, {c, 0, child, 3}, {a, 1, child, 4}, {child, 0, grandchild, 0}} {
		utxoHash, err := util.UTXOHashFromOutput(s.parent.TxIDChainHash(), s.parent.Outputs[s.vout], s.vout)
		require.NoError(t, err)

		resp, err := f.store.GetSpend(context.Background(), &utxo.Spend{TxID: s.parent.TxIDChainHash(), Vout: s.vout, UTXOHash: utxoHash})
		require.NoError(t, err)
		require.NotNil(t, resp.SpendingData, "%s:%d is unspent", s.parent.TxIDChainHash(), s.vout)
		require.Equal(t, *s.child.TxIDChainHash(), *resp.SpendingData.TxID)
		require.Equal(t, s.vin, resp.SpendingData.Vin)
	}
}

// When a parent spent several times by one child falls back to the
// per-transaction path, the child falls back with it, however many of its inputs
// name that parent, and ends up exactly as the per-transaction path leaves it.
// Lists of two put the child in a list after its parent's, so it is the batch
// path's own parent bookkeeping, not the store's, that has to send it back.
func TestProcessTransactionsBatched_RepeatedParentFallsBackWithChild(t *testing.T) {
	f := newBatchedFixture(t, blockchain.FSMStateCATCHINGBLOCKS)
	f.server.settings.SubtreeValidation.SpendAndCreateMultiMaxTxs = 2

	checker, ok := f.server.batchChecker(blockchain.FSMStateCATCHINGBLOCKS, batchedTestHeight)
	require.True(t, ok)

	roots := []*bt.Tx{storedRoot(t, f, 1, opTrue), storedRoot(t, f, 2, opTrue)}

	// An unmined transaction spends root 0's output 0 first, so loser's spend
	// fails on the batch path and it goes through the per-transaction path.
	thief := opTrueTx(t, 99, []*bt.Tx{roots[0]}, []uint32{0})
	_, err := f.validator.Validate(context.Background(), thief, batchedTestHeight)
	require.NoError(t, err)

	loser := opTrueTx(t, 1, []*bt.Tx{roots[0]}, []uint32{0})
	winner := opTrueTx(t, 2, []*bt.Tx{roots[1]}, []uint32{0})
	child := opTrueTx(t, 3, []*bt.Tx{loser, winner, loser}, []uint32{0, 0, 1})

	err = f.server.processTransactionsBatched(context.Background(), checker, []*bt.Tx{loser, winner, child}, chainhash.Hash{}, batchedTestHeight, 0, 0, candidateForkMTPs{}, map[uint32]bool{}, nil)
	require.NoError(t, err)
	require.Equal(t, int64(1), f.store.multiCalls.Load(), "the child's list is never sent: the child falls back before it")

	requireCreatedUnmined(t, f, []*bt.Tx{winner})

	for _, tx := range []*bt.Tx{loser, child} {
		md, err := f.store.Get(context.Background(), tx.TxIDChainHash())
		require.NoError(t, err)
		require.True(t, md.Conflicting, "%s went through the per-transaction path, which creates it conflicting", tx.TxIDChainHash())
	}
}

// On the level path, which RUNNING takes and whose parents are prefetched, a spend of an
// output its parent does not have is invalid, as on the store and batch paths; a processing
// error there would retry the block for ever.
func TestCheckBlockSubtrees_LevelPathRejectsSpendOfMissingOutput(t *testing.T) {
	f := newBatchedFixture(t, blockchain.FSMStateRUNNING)

	root := storedRoot(t, f, 1, opTrue)
	child := opTrueTx(t, 1, []*bt.Tx{root}, []uint32{0})
	child.Inputs[0].PreviousTxOutIndex = uint32(len(root.Outputs)) //nolint:gosec // test data

	err := checkBlock(t, f, storeBlock(t, f, []*bt.Tx{child}, false))
	require.Error(t, err)
	require.ErrorIs(t, errors.UnwrapGRPC(err), errors.ErrTxInvalid, "a spend of a nonexistent output is a verdict on the block, not a retry: %v", err)
	require.Zero(t, f.store.multiCalls.Load(), "RUNNING takes the level path")
	requireAbsent(t, f, []*bt.Tx{child})
}

// oneInputBatch is a batch of one missing transaction with one input whose parent is outside it, for
// applyParentOutput to fill: the batch, that input's outpoint, and the batch's sent-back flags.
func oneInputBatch(t *testing.T) (*batchState, utxo.Outpoint, []atomic.Bool) {
	t.Helper()

	child := outsideTx(t, 7, 1)
	b := parentsBatch([]*bt.Tx{child})
	b.heights[0] = make([]uint32, len(child.Inputs))

	return b, utxo.Outpoint{TxID: *child.Inputs[0].PreviousTxIDChainHash(), Vout: 0}, make([]atomic.Bool, 1)
}

// Under strict lane input a store answer without a lane position sends its transaction to the
// per-transaction path, whose parent read refuses it; a position, or non-strict input, keeps it here.
func TestApplyParentOutput_StrictLaneInputSendsBackAParentWithoutAPosition(t *testing.T) {
	for _, tc := range []struct {
		name         string
		strict       bool
		position     uint64
		wantSentBack bool
	}{
		{name: "strict, no position", strict: true, position: lane.None, wantSentBack: true},
		{name: "strict, a position", strict: true, position: lane.Pack(4, 9)},
		{name: "not strict, no position", position: lane.None},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, op, sentBack := oneInputBatch(t)
			answer := utxo.ParentOutput{Status: utxo.ParentOutputMined, Height: 5, Satoshis: 1000, LockingScript: opTrue, LanePosition: tc.position}

			require.NoError(t, applyParentOutput(b, storeInputRef{tx: 0, input: 0}, op, answer, sentBack, tc.strict))
			require.Equal(t, tc.wantSentBack, sentBack[0].Load())

			// With lane positions on, a parent the input keeps is kept with its position.
			b.storeLanes = [][]uint64{make([]uint64, len(b.txs[0].Inputs))}
			sentBack[0].Store(false)

			require.NoError(t, applyParentOutput(b, storeInputRef{tx: 0, input: 0}, op, answer, sentBack, tc.strict))

			if tc.wantSentBack {
				require.Equal(t, lane.None, b.storeLanes[0][0])
			} else {
				require.Equal(t, tc.position, b.storeLanes[0][0])
			}
		})
	}
}

// At lanes the batch path takes each parent's height from the lane rows of the candidate's parent's
// chain, by the per-transaction path's rule, and sends back a position the index cannot judge; at off
// it keeps the record's height.
func TestApplyParentOutput_LaneHeights(t *testing.T) {
	r := lanetest.Install(t, lanetest.Options{})

	atLanes := test.CreateBaseTestSettings(t)
	atLanes.UtxoStore.LaneMigration = settings.LaneMigrationLanes

	mainChain := r.ParentJudge(context.Background(), lanetest.Hash(lanetest.Tip))
	forkChain := r.ParentJudge(context.Background(), lanetest.Hash(lanetest.ForkBlock))
	unloadable := r.ParentJudge(context.Background(), lanetest.Hash(9_999))
	rowlessChain := lanetest.Install(t, lanetest.Options{RowlessTip: true}).ParentJudge(context.Background(), lanetest.Hash(lanetest.Tip+1))

	mined := func(pos uint64, height uint32) utxo.ParentOutput {
		return utxo.ParentOutput{Status: utxo.ParentOutputMined, Height: height, LanePosition: pos, Satoshis: 1000, LockingScript: opTrue}
	}
	unmined := func(pos uint64) utxo.ParentOutput {
		return utxo.ParentOutput{Status: utxo.ParentOutputNotMined, LanePosition: pos, Satoshis: 1000, LockingScript: opTrue}
	}

	for _, tc := range []struct {
		name         string
		lanes        bool
		chain        *lanereader.ParentJudge
		answer       utxo.ParentOutput
		want         uint32
		wantSentBack bool
		wantErr      bool
	}{
		{name: "a row gives its block's height", lanes: true, chain: mainChain, answer: unmined(lanetest.RowPos), want: lanetest.RowHeight},
		{name: "a higher recorded height loses to the row", lanes: true, chain: mainChain, answer: mined(lanetest.RowPos, lanetest.Tip), want: lanetest.RowHeight},
		{name: "a fork block on the candidate's chain gives its height", lanes: true, chain: forkChain, answer: unmined(lanetest.ForkPos), want: lanetest.ForkHeight},
		{name: "a fork block's position is unconfirmed on main", lanes: true, chain: mainChain, answer: unmined(lanetest.ForkPos), want: unconfirmedParentHeight},
		{name: "a floor with no recorded height stands in the anchor", lanes: true, chain: mainChain, answer: unmined(lanetest.FloorPos), want: lanetest.Anchor},
		{name: "not mined with no record is the unconfirmed sentinel", lanes: true, chain: mainChain, answer: unmined(lanetest.UnminedPos), want: unconfirmedParentHeight},
		{name: "a position the index cannot judge is sent back", lanes: true, chain: mainChain, answer: unmined(lanetest.UnloadedPos), wantSentBack: true},
		{name: "not mined while a block of the chain holds no rows is sent back", lanes: true, chain: rowlessChain, answer: unmined(lanetest.UnminedPos), wantSentBack: true},
		{name: "a candidate chain that failed to load fails the batch", lanes: true, chain: unloadable, answer: unmined(lanetest.RowPos), wantErr: true},
		{name: "at off the record's height stands", chain: mainChain, answer: mined(lanetest.RowPos, lanetest.Tip), want: lanetest.Tip},
		{name: "at off not mined is the unconfirmed sentinel", chain: mainChain, answer: unmined(lanetest.RowPos), want: unconfirmedParentHeight},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, op, sentBack := oneInputBatch(t)
			if tc.lanes {
				b.laneHeights, b.laneChain, b.settings = true, tc.chain, atLanes
			}

			err := applyParentOutput(b, storeInputRef{tx: 0, input: 0}, op, tc.answer, sentBack, false)
			if tc.wantErr {
				require.ErrorIs(t, err, errors.ErrProcessing)
				require.False(t, sentBack[0].Load(), "the batch fails rather than sending it back")

				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.wantSentBack, sentBack[0].Load())

			if !tc.wantSentBack {
				require.Equal(t, tc.want, b.heights[0][0])
			}
		})
	}
}

// A created transaction's txmeta names each distinct parent's position in the order its inputs first
// name them: the one its spend answered, from which the store writes the child's copy, else the store
// read's answer for a parent outside the batch, or the own position of a parent in it, else none.
func TestBatchState_ParentLanes(t *testing.T) {
	outside := outsideTx(t, 1, 3)
	other := outsideTx(t, 2, 1)
	parent := outsideTx(t, 3, 2)
	child := spendOf(t, 4, []*bt.Tx{outside, parent, outside, other, parent}, []uint32{0, 0, 1, 0, 1})

	answered := func(positions ...uint64) []*utxo.Spend {
		spends := make([]*utxo.Spend, len(positions))
		for i, p := range positions {
			spends[i] = &utxo.Spend{ParentLanePosition: p}
		}

		return spends
	}

	for _, tc := range []struct {
		name   string
		spends []*utxo.Spend
		// read is the store read's answer per input of child; own is parent's own position.
		read []uint64
		own  uint64
		want []uint64
	}{
		{
			name:   "each spend answered: its answers win over what the path holds",
			spends: answered(lane.Pack(1, 1), lane.Pack(1, 2), lane.Pack(1, 1), lane.Pack(1, 3), lane.Pack(1, 2)),
			read:   []uint64{lane.Pack(9, 1), 0, lane.Pack(9, 1), lane.Pack(9, 3), 0},
			own:    lane.Pack(9, 2),
			want:   []uint64{lane.Pack(1, 1), lane.Pack(1, 2), lane.Pack(1, 3)},
		},
		{
			name: "no spend answered: the read's answer and the batch parent's own position",
			read: []uint64{lane.Pack(9, 1), 0, lane.Pack(9, 1), lane.Pack(9, 3), 0},
			own:  lane.Pack(9, 2),
			want: []uint64{lane.Pack(9, 1), lane.Pack(9, 2), lane.Pack(9, 3)},
		},
		{
			name:   "a nil spend and one with no position fall back per input",
			spends: []*utxo.Spend{nil, {}, nil, {ParentLanePosition: lane.Pack(1, 3)}, nil},
			read:   []uint64{lane.Pack(9, 1), 0, lane.Pack(9, 1), lane.Pack(9, 3), 0},
			own:    lane.Pack(9, 2),
			want:   []uint64{lane.Pack(9, 1), lane.Pack(9, 2), lane.Pack(1, 3)},
		},
		{
			name:   "a parent spent twice takes a later input's spend answer",
			spends: []*utxo.Spend{nil, {}, nil, nil, {ParentLanePosition: lane.Pack(1, 2)}},
			read:   []uint64{lane.Pack(9, 1), 0, lane.Pack(9, 1), lane.Pack(9, 3), 0},
			want:   []uint64{lane.Pack(9, 1), lane.Pack(1, 2), lane.Pack(9, 3)},
		},
		{
			name:   "a later input's spend answer beats an earlier input's fallback",
			spends: []*utxo.Spend{nil, nil, nil, nil, {ParentLanePosition: lane.Pack(1, 2)}},
			read:   []uint64{lane.Pack(9, 1), 0, lane.Pack(9, 1), lane.Pack(9, 3), 0},
			own:    lane.Pack(9, 2),
			want:   []uint64{lane.Pack(9, 1), lane.Pack(1, 2), lane.Pack(9, 3)},
		},
		{
			name: "nothing known for a parent leaves it at none",
			read: []uint64{lane.Pack(9, 1), 0, lane.Pack(9, 1), 0, 0},
			want: []uint64{lane.Pack(9, 1), lane.None, lane.None},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := parentsBatch([]*bt.Tx{parent, child})
			b.own = []uint64{tc.own, 0}
			b.storeLanes = [][]uint64{nil, tc.read}

			require.Equal(t, tc.want, b.parentLanes(1, tc.spends))
		})
	}

	t.Run("lane positions off", func(t *testing.T) {
		require.Nil(t, parentsBatch([]*bt.Tx{parent, child}).parentLanes(1, answered(lane.Pack(1, 1))))
	})

	t.Run("a wide transaction takes a later input's spend answer too", func(t *testing.T) {
		wide := outsideTx(t, 5, parentLanesLinearMax+2)
		fromWide := parentLanesLinearMax + 2
		ins := make([]*bt.Tx, 0, fromWide+1)
		vouts := make([]uint32, 0, fromWide+1)

		for k := range fromWide {
			ins = append(ins, wide)
			vouts = append(vouts, uint32(k)) //nolint:gosec // k is small
		}

		consolidation := spendOf(t, 6, append(ins, other), append(vouts, 0))
		spends := make([]*utxo.Spend, len(consolidation.Inputs))
		spends[fromWide-1] = &utxo.Spend{ParentLanePosition: lane.Pack(1, 5)}
		spends[fromWide] = &utxo.Spend{ParentLanePosition: lane.Pack(1, 3)}

		b := parentsBatch([]*bt.Tx{consolidation})
		b.own = []uint64{0}
		b.storeLanes = [][]uint64{make([]uint64, len(consolidation.Inputs))}

		require.Equal(t, []uint64{lane.Pack(1, 5), lane.Pack(1, 3)}, b.parentLanes(0, spends))
	})
}
