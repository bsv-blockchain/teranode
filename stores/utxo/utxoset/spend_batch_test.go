package utxoset

import (
	"fmt"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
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

// TestARecreateOfATransactionTheStoreNoLongerHoldsIsRefused: a spend replayed at least half the
// retention later by a transaction the store holds nothing of is refused on every create route; a
// younger one is an earlier attempt and is created, as on the Aerospike and Sql stores.
func TestARecreateOfATransactionTheStoreNoLongerHoldsIsRefused(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	routes := []struct {
		name  string
		offer func(t *testing.T, c *bt.Tx, height uint32) error
	}{
		{"single", func(t *testing.T, c *bt.Tx, height uint32) error {
			_, _, err := s.spendAndCreateOne(ctx, c, height, &utxo.CreateOptions{})
			return err
		}},
		{"batch", func(t *testing.T, c *bt.Tx, height uint32) error {
			return flush(t, s, batchItem(c, height))[0].err
		}},
		{"block", func(t *testing.T, c *bt.Tx, height uint32) error {
			_, _, err := s.SpendAndCreate(ctx, c, height, utxo.WithIgnoreLocked(true),
				utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 7, BlockHeight: height}))
			return err
		}},
		{"list", func(t *testing.T, c *bt.Tx, height uint32) error {
			res, err := s.SpendAndCreateMulti(ctx, []*bt.Tx{c}, height, utxo.WithIgnoreLocked(true))
			if err != nil {
				return err
			}

			require.Len(t, res, 1)

			return res[0].Err
		}},
	}

	require.NotZero(t, s.replayRetention())
	old := 101 + utxo.HistoricalSpendAge(s.replayRetention())

	for _, rt := range routes {
		t.Run(rt.name, func(t *testing.T) {
			p := parents(t, s, ctx, 1, 100)[0]
			c := spendOutput(t, p, 0, 2)

			_, err := spendOnly(ctx, s, c, 101)
			require.NoError(t, err)

			_, err = spendOnly(ctx, s, c, old)
			require.NoError(t, err, "a spend-only replay creates nothing, so it passes")

			err = rt.offer(t, c, old)
			require.ErrorIs(t, err, errors.ErrUtxoSpendingTxPruned)

			require.Zero(t, identityCount(t, s, ctx, c), "no identity row")
			require.Zero(t, utxoCount(t, s, ctx, c), "no outputs")
			require.Zero(t, utxoCount(t, s, ctx, p), "the parent's output stays spent")
		})

		// The conflict sits before the historical spend in one row and after it in the other, so the
		// refusal must reach the call's error whichever input failed first.
		for _, conflict := range []int{1, 0} {
			t.Run(fmt.Sprintf("%s with input %d spent elsewhere", rt.name, conflict), func(t *testing.T) {
				ps := parents(t, s, ctx, 2, 100)
				c := spendOutput(t, ps[0], 0, 2)
				require.NoError(t, c.FromUTXOs(&bt.UTXO{TxIDHash: ps[1].TxIDChainHash(), Vout: 0,
					LockingScript: ps[1].Outputs[0].LockingScript, Satoshis: ps[1].Outputs[0].Satoshis}))

				_, err := spendOnly(ctx, s, c, 101)
				require.NoError(t, err)

				// Free one input and let another transaction spend it, so the replay of c meets a
				// conflict there beside its historical spend of the other.
				spends, err := utxo.GetSpends(c)
				require.NoError(t, err)
				require.NoError(t, s.Unspend(ctx, spends[conflict:conflict+1]))

				_, err = spendOnly(ctx, s, spendOutput(t, ps[conflict], 0, 1), 102)
				require.NoError(t, err)

				err = rt.offer(t, c, old)
				require.ErrorIs(t, err, errors.ErrUtxoSpendingTxPruned, "refused as a pruned replay, so the caller cannot save it as conflicting")

				require.Zero(t, identityCount(t, s, ctx, c), "no identity row")
				require.Zero(t, utxoCount(t, s, ctx, c), "no outputs")
			})
		}

		t.Run(rt.name+" younger", func(t *testing.T) {
			p := parents(t, s, ctx, 1, 100)[0]
			c := spendOutput(t, p, 0, 2)

			_, err := spendOnly(ctx, s, c, 101)
			require.NoError(t, err)

			require.NoError(t, rt.offer(t, c, old-1), "an earlier attempt that spent and never created")
			require.Positive(t, utxoCount(t, s, ctx, c), "created")
			require.Zero(t, utxoCount(t, s, ctx, p), "the parent's output stays spent")
		})
	}

	// Per input, only the historical replay is refused; the route does not matter here.
	t.Run("a young replay beside the historical one", func(t *testing.T) {
		ps := parents(t, s, ctx, 2, 100)
		c := spendOutput(t, ps[0], 0, 2)
		require.NoError(t, c.FromUTXOs(&bt.UTXO{TxIDHash: ps[1].TxIDChainHash(), Vout: 0,
			LockingScript: ps[1].Outputs[0].LockingScript, Satoshis: ps[1].Outputs[0].Satoshis}))

		_, err := spendOnly(ctx, s, c, 101)
		require.NoError(t, err)

		// The second input is freed and spent again by c just below the offer, so only the first
		// spend is historical.
		spends, err := utxo.GetSpends(c)
		require.NoError(t, err)
		require.NoError(t, s.Unspend(ctx, spends[1:]))

		_, err = spendOnly(ctx, s, c, old-1)
		require.NoError(t, err)

		_, replays, err := s.SpendAndCreate(ctx, c, old)
		require.ErrorIs(t, err, errors.ErrUtxoSpendingTxPruned)
		require.Len(t, replays, 2)
		require.ErrorIs(t, replays[0].Err, errors.ErrUtxoSpendingTxPruned, "the historical replay is refused")
		require.NoError(t, replays[1].Err, "the young replay is not")

		require.Zero(t, identityCount(t, s, ctx, c), "no identity row")
	})
}

// The replay probe locks in leaf order, then txid, as the identity-row writers do, so the two cannot
// wait on each other in a cycle; txid order alone would put leaf 1 before leaf 0 here.
func TestProbeOrderIsLeafThenTxid(t *testing.T) {
	hash := func(first byte) *chainhash.Hash { var h chainhash.Hash; h[0] = first; return &h }
	ids := []*chainhash.Hash{hash(0x01), hash(0x10), hash(0x02), hash(0x08)} // leaves 1, 0, 2, 0

	items := []int{0, 1, 2, 3}
	probeOrder(items, ids)
	require.Equal(t, []int{3, 1, 0, 2}, items)
}
