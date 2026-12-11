package utxoset

import (
	"context"
	"strings"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/stretchr/testify/require"
)

// TestSpendGivesEachFailedInputAnErrorOfItsOwn is a transaction with one spent input and one
// frozen input. The validator joins its input errors into one chain, so if the store handed
// out the package-level error values, that join would chain ErrFrozen onto the global ErrSpent
// and every later double spend in the process would also read as frozen.
func TestSpendGivesEachFailedInputAnErrorOfItsOwn(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)
	require.NoError(t, s.SetBlockHeight(100))

	parent := mkTx(t, 3, 8_000)
	_, err := s.Create(ctx, parent, 100)
	require.NoError(t, err)

	_, _, err = s.SpendAndCreate(ctx, spendParentTx(t, parent, nil, 1_000, 0), 100)
	require.NoError(t, err)

	require.NoError(t, s.FreezeUTXOs(ctx, []*utxo.Spend{{TxID: parent.TxIDChainHash(), Vout: 1}}, settings.NewSettings()))

	_, spends, err := s.SpendAndCreate(ctx, spendParentTx(t, parent, nil, 2_000, 0, 1), 100)
	require.Error(t, err)
	require.Len(t, spends, 2)
	require.True(t, errors.Is(spends[0].Err, errors.ErrSpent), "got %v", spends[0].Err)
	require.True(t, errors.Is(spends[1].Err, errors.ErrFrozen), "got %v", spends[1].Err)
	require.NotSame(t, errors.ErrSpent, spends[0].Err)
	require.NotSame(t, errors.ErrFrozen, spends[1].Err)

	// What the validator does with them.
	_ = errors.JoinCapped(10, spends[0].Err, spends[1].Err)

	require.False(t, errors.Is(errors.ErrSpent, errors.ErrFrozen), "the join reached the global ErrSpent")

	_, spends, err = s.SpendAndCreate(ctx, spendParentTx(t, parent, nil, 3_000, 0), 100)
	require.Error(t, err)
	require.True(t, errors.Is(spends[0].Err, errors.ErrSpent), "got %v", spends[0].Err)
	require.False(t, errors.Is(spends[0].Err, errors.ErrFrozen), "a later double spend reads as frozen: %v", spends[0].Err)
}

// TestSpendGivesAConflictingAndALockedInputEachAnErrorOfItsOwn is the same rule for the other two
// refusals the classifier hands out: a transaction with one input from a conflicting parent and
// one from a locked parent. Handing out the package-level ErrTxConflicting and ErrTxLocked would
// let the validator's join chain ErrTxLocked onto the global ErrTxConflicting, and every later
// conflicting spend in the process would also read as locked.
func TestSpendGivesAConflictingAndALockedInputEachAnErrorOfItsOwn(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)
	require.NoError(t, s.SetBlockHeight(100))

	conflicting := mkTx(t, 2, 8_000)
	_, err := s.Create(ctx, conflicting, 100)
	require.NoError(t, err)

	_, _, err = s.SetConflicting(ctx, []chainhash.Hash{*conflicting.TxIDChainHash()}, true)
	require.NoError(t, err)

	locked := mkTx(t, 2, 9_000)
	_, err = s.Create(ctx, locked, 100, utxo.WithLocked(true))
	require.NoError(t, err)

	child := bt.NewTx()

	for _, parent := range []*bt.Tx{conflicting, locked} {
		require.NoError(t, child.FromUTXOs(&bt.UTXO{
			TxIDHash:      parent.TxIDChainHash(),
			Vout:          0,
			LockingScript: parent.Outputs[0].LockingScript,
			Satoshis:      parent.Outputs[0].Satoshis,
		}))
		child.Inputs[len(child.Inputs)-1].UnlockingScript = bscript.NewFromBytes([]byte{bscript.OpTRUE})
	}

	child.AddOutput(&bt.Output{Satoshis: 1_000, LockingScript: conflicting.Outputs[1].LockingScript})

	_, spends, err := s.SpendAndCreate(ctx, child, 100)
	require.Error(t, err)
	require.Len(t, spends, 2)
	require.True(t, errors.Is(spends[0].Err, errors.ErrTxConflicting), "got %v", spends[0].Err)
	require.True(t, errors.Is(spends[1].Err, errors.ErrTxLocked), "got %v", spends[1].Err)
	require.NotSame(t, errors.ErrTxConflicting, spends[0].Err)
	require.NotSame(t, errors.ErrTxLocked, spends[1].Err)

	// What the validator does with them.
	_ = errors.JoinCapped(10, spends[0].Err, spends[1].Err)

	require.False(t, errors.Is(errors.ErrTxConflicting, errors.ErrTxLocked), "the join reached the global ErrTxConflicting")

	_, spends, err = s.SpendAndCreate(ctx, spendParentTx(t, conflicting, nil, 2_000, 1), 100)
	require.Error(t, err)
	require.True(t, errors.Is(spends[0].Err, errors.ErrTxConflicting), "got %v", spends[0].Err)
	require.False(t, errors.Is(spends[0].Err, errors.ErrTxLocked), "a later conflicting spend reads as locked: %v", spends[0].Err)
}

// TestCreateLockedParentIsRefusedAsLockedUntilReleased: a mempool create keeps its lock on the
// identity row and writes its coins without it. A spend must still be refused, every time while
// the lock holds, with ErrTxLocked, which callers retry; GetSpend must say LOCKED; the release frees it.
func TestCreateLockedParentIsRefusedAsLockedUntilReleased(t *testing.T) {
	parallelOnOwnDatabase(t)

	for name, open := range map[string]func(*testing.T) (*Store, context.Context){
		"lane positions off": newTestStore,
		"lane positions on":  newLaneStore,
		"lane columns prepared": func(t *testing.T) (*Store, context.Context) {
			s, ctx := newLaneStore(t)
			full := prepareLaneColumns(t, s, ctx)

			return full, ctx
		},
	} {
		t.Run(name, func(t *testing.T) { refusedAsLockedUntilReleased(t, open) })
	}
}

func refusedAsLockedUntilReleased(t *testing.T, open func(*testing.T) (*Store, context.Context)) {
	s, ctx := open(t)
	require.NoError(t, s.SetBlockHeight(100))

	parent := mkTx(t, 2, 31_000)
	_, err := s.Create(ctx, parent, 100, utxo.WithLocked(true))
	require.NoError(t, err)
	require.Zero(t, utxoFlagsOf(t, s, ctx, parent, 0)&FlagLocked, "the coin must not carry the create-time lock")

	child := spendParentTx(t, parent, nil, 1_000, 0)

	for attempt := 0; attempt < 2; attempt++ {
		_, err = spendOnly(ctx, s, child, 101)
		require.ErrorIs(t, err, errors.ErrTxLocked, "attempt %d", attempt)
	}

	utxoHash, err := util.UTXOHashFromOutput(parent.TxIDChainHash(), parent.Outputs[0], 0)
	require.NoError(t, err)

	resp, err := s.GetSpend(ctx, &utxo.Spend{TxID: parent.TxIDChainHash(), Vout: 0, UTXOHash: utxoHash})
	require.NoError(t, err)
	require.Equal(t, int(utxo.Status_LOCKED), resp.Status)

	require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{*parent.TxIDChainHash()}, false))

	_, err = spendOnly(ctx, s, child, 101)
	require.NoError(t, err)
}

// A create that carries its block and is never released keeps its lock on the identity row and the
// containment row. Once the stamp deletes the identity row the spend no longer sees the lock; Get
// reports it until the lookup floor passes the containment row, then answers from the coins.
func TestNeverReleasedCreateIsSpendableOnceStamped(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newUncheckpointedStore(t)
	require.NoError(t, s.SetBlockHeight(100))

	parent := mkTx(t, 2, 12_000)
	_, err := s.Create(ctx, parent, 100, utxo.WithLocked(true),
		utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 100, OnLongestChain: true}))
	require.NoError(t, err)

	require.True(t, identExists(t, s, ctx, parent), "the create took the identity route")
	require.Zero(t, utxoFlagsOf(t, s, ctx, parent, 0)&FlagLocked, "the coin does not carry the create-time lock")

	child := spendParentTx(t, parent, nil, 1_000, 0)
	_, err = spendOnly(ctx, s, child, 101)
	require.ErrorIs(t, err, errors.ErrTxLocked, "before the stamp the identity row refuses the spend")

	tip := stampThrough(t, s, ctx, 0, map[uint32]uint32{100: 7})
	require.False(t, identExists(t, s, ctx, parent), "the stamp deleted the identity row")

	data, err := s.Get(ctx, parent.TxIDChainHash())
	require.NoError(t, err)
	require.True(t, data.Locked, "the containment row still carries the lock")

	require.NoError(t, s.SetBlockHeight(tip+1))
	_, err = spendOnly(ctx, s, child, tip+1)
	require.NoError(t, err, "no row the spend reads carries the lock any more")

	require.NoError(t, s.SetBlockHeight(864))
	data, err = s.Get(ctx, parent.TxIDChainHash())
	require.NoError(t, err)
	require.False(t, data.Locked, "below the lookup floor Get answers from the coins, which never carried the lock")
}

// The identity lock probe sits under an OR, so it cannot become an anti-join. Unfenced, the planner
// may hash every tx_ident partition once per statement; at batcher width each spend and netted
// delete form must probe tx_ident per key.
func TestIdentityLockProbeIsNotAHashedSubPlanAtBatcherWidth(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newLaneStore(t)
	full := prepareLaneColumns(t, s, ctx)

	const width = 2_048

	leaves := make([]int16, width)
	ukeys := make([][16]byte, width)
	txids := make([][]byte, width)
	idx := make([]int32, width)
	heights := make([]int32, width)
	masks := make([]int16, width)
	vins := make([]int32, width)

	for i := range width {
		h := chainhash.DoubleHashH([]byte{byte(i), byte(i >> 8)})
		copy(ukeys[i][:], h[:16])
		txids[i] = h[:]
		idx[i] = int32(i) //nolint:gosec // i < width
		heights[i] = 100
		masks[i] = spendGuardMask(utxo.IgnoreFlags{})
	}

	spendArgs := []any{leaves, ukeys, txids, idx, heights, txids, masks, vins}
	nettedArgs := []any{leaves, ukeys, txids, idx, heights, masks}

	for name, tc := range map[string]struct {
		sql  string
		args []any
	}{
		"spend":             {spendJournalSQL, spendArgs},
		"spend, lane form":  {spendJournalLaneSQL, spendArgs},
		"netted":            {nettedDeleteSQL, nettedArgs},
		"netted, lane form": {nettedDeleteLaneSQL, nettedArgs},
	} {
		t.Run(name, func(t *testing.T) {
			rows, err := full.pool.Query(ctx, "EXPLAIN (COSTS OFF) "+tc.sql, tc.args...)
			require.NoError(t, err)

			var plan strings.Builder

			for rows.Next() {
				var line string
				require.NoError(t, rows.Scan(&line))
				plan.WriteString(line + "\n")
			}

			require.NoError(t, rows.Err())
			require.Contains(t, plan.String(), "tx_ident", "the plan probes the identity row")
			require.NotContains(t, plan.String(), "hashed SubPlan", plan.String())
		})
	}
}
