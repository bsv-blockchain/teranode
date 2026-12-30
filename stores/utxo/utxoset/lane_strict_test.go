package utxoset

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

// prepareLaneColumns gives s's database every lane column and reopens it, as prepare-lane-schema
// and a restart do.
func prepareLaneColumns(t *testing.T, s *Store, ctx context.Context) *Store {
	t.Helper()

	require.NoError(t, s.PrepareLaneSchema(ctx))

	full := reopenWithFlag(t, s, true)
	require.True(t, full.laneCoinColumn)

	return full
}

// Under strict lane input a spend of a parent without a lane position is refused on the batched
// and the single spend route, and on a database without the coin rows' lane column every spend is.
func TestLaneStrictRefusesAParentWithoutAPosition(t *testing.T) {
	for _, tc := range []struct {
		name string
		open func(t *testing.T) (*Store, context.Context)
	}{
		{name: "batched", open: newLaneStore},
		{name: "unbatched", open: newUnbatchedLaneStore},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx := tc.open(t)
			full := prepareLaneColumns(t, s, ctx)

			tests.LaneStrictRefusesAParentWithoutAPosition(t, full, full.settings.UtxoStore.SetLaneConversionFinished)
		})
	}

	t.Run("a coin row whose position is not valid", func(t *testing.T) {
		s, ctx := newLaneStore(t)
		full := prepareLaneColumns(t, s, ctx)

		parent := tests.BuildMultiWorkload(t, 0xfa, 1, 1).Roots[0]
		_, _, err := full.SpendAndCreate(ctx, parent, 900, utxo.WithCreateOnly(), utxo.WithLanePosition(lane.Pack(5, 62_100)))
		require.NoError(t, err)

		// Lane 5 at position 0: not NULL, and not a valid position either.
		pool, err := pgxpool.New(ctx, storeDSN(t, full))
		require.NoError(t, err)
		t.Cleanup(pool.Close)

		_, err = pool.Exec(ctx, `UPDATE utxo SET lane_position = $1 WHERE txid = $2`, lane.ToSigned(lane.Pack(5, 0)), parent.TxIDChainHash()[:])
		require.NoError(t, err)

		full.settings.UtxoStore.SetLaneConversionFinished(true)
		t.Cleanup(func() { full.settings.UtxoStore.SetLaneConversionFinished(false) })

		_, _, err = full.SpendAndCreate(ctx, childOf(t, parent, 0), 901, utxo.WithLanePosition(lane.Pack(5, 62_101)))
		require.True(t, utxo.IsLaneParentMissing(err), "%v", err)
	})

	t.Run("conflict processing whose winner's coin holds no valid position", func(t *testing.T) {
		s, ctx := newLaneStore(t)
		full := prepareLaneColumns(t, s, ctx)

		parent := tests.BuildMultiWorkload(t, 0xfb, 1, 1).Roots[0]
		_, _, err := full.SpendAndCreate(ctx, parent, 900, utxo.WithCreateOnly(), utxo.WithLanePosition(lane.Pack(5, 62_200)))
		require.NoError(t, err)

		loser, winner := childOf(t, parent, 0), childOf(t, parent, 0)
		winner.Outputs[0].Satoshis--

		_, _, err = full.SpendAndCreate(ctx, loser, 901, utxo.WithLanePosition(lane.Pack(5, 62_201)))
		require.NoError(t, err)
		_, _, err = full.SpendAndCreate(ctx, winner, 901, utxo.WithCreateOnly(), utxo.WithConflicting(true), utxo.WithLanePosition(lane.Pack(5, 62_202)))
		require.NoError(t, err)

		// The parent's own row keeps its position; the spent coin, in the journal, holds none valid.
		pool, err := pgxpool.New(ctx, storeDSN(t, full))
		require.NoError(t, err)
		t.Cleanup(pool.Close)

		tag, err := pool.Exec(ctx, `UPDATE spend_journal SET lane_position = $1 WHERE txid = $2`, lane.ToSigned(lane.Pack(5, 0)), parent.TxIDChainHash()[:])
		require.NoError(t, err)
		require.EqualValues(t, 1, tag.RowsAffected())

		full.settings.UtxoStore.SetLaneConversionFinished(true)
		t.Cleanup(func() { full.settings.UtxoStore.SetLaneConversionFinished(false) })

		_, _, err = utxo.ProcessConflicting(ctx, full, 902, chainhash.Hash{}, []chainhash.Hash{*winner.TxIDChainHash()}, nil, utxo.NoAncestryGuard)
		require.True(t, utxo.IsLaneParentMissing(err), "%v", err)

		md, err := full.Get(ctx, parent.TxIDChainHash(), fields.Utxos)
		require.NoError(t, err)
		require.NotNil(t, md.SpendingDatas[0])
		require.Equal(t, loser.TxIDChainHash(), md.SpendingDatas[0].TxID, "the loser keeps the output")
	})

	t.Run("a netted list holding a child stored before, whose parent holds no position", func(t *testing.T) {
		s, ctx := newLaneStore(t)
		full := prepareLaneColumns(t, s, ctx)

		const height = 831

		parent := tests.BuildMultiWorkload(t, 0xfc, 1, 1).Roots[0]
		_, _, err := full.SpendAndCreate(ctx, parent, height-1, utxo.WithCreateOnly())
		require.NoError(t, err)

		// A stored parent without a position whose outputs a child in the list spends, below.
		own := tests.BuildMultiWorkload(t, 0xfd, 1, 1)
		ownParent, ownChild := own.Roots[0], own.Txs[0]
		_, _, err = full.SpendAndCreate(ctx, ownParent, height-1, utxo.WithCreateOnly())
		require.NoError(t, err)

		// Stored unmined while lane input was lenient: its spend took the parent's coin then.
		child := childOf(t, parent, 0)
		_, _, err = full.SpendAndCreate(ctx, child, height-1, utxo.WithLanePosition(lane.Pack(5, 62_301)))
		require.NoError(t, err)

		full.settings.UtxoStore.SetLaneConversionFinished(true)
		t.Cleanup(func() { full.settings.UtxoStore.SetLaneConversionFinished(false) })

		listPositions := make([]uint64, 16)
		for i := range listPositions {
			listPositions[i] = lane.Pack(5, uint64(62_320+i)) //nolint:gosec // a small test index
		}

		full.SetLanePositionSource(tests.NewScriptedLanePositions(listPositions...))
		t.Cleanup(func() { full.SetLanePositionSource(nil) })

		// With the parent in the list too, the child's input is netted against it.
		for _, list := range [][]*bt.Tx{{child}, {parent, child}} {
			for attempt := 0; attempt < 2; attempt++ {
				results, err := full.SpendAndCreateMulti(ctx, outpointOnly(list), height, belowCheckpointOptions(height)...)
				if err == nil {
					require.Len(t, results, len(list))
					err = results[len(list)-1].Err
				}

				require.True(t, utxo.IsLaneParentMissing(err), "list of %d, attempt %d: %v", len(list), attempt, err)
			}
		}

		// ownChild spends two outputs of ownParent, whose coins hold no position.
		results, err := full.SpendAndCreateMulti(ctx, outpointOnly([]*bt.Tx{ownParent, ownChild}), height, belowCheckpointOptions(height)...)
		if err == nil {
			err = results[0].Err
		}

		require.True(t, utxo.IsLaneParentMissing(err), "%v", err)

		// A list whose child spends an outside coin without a position (netBelowDeletes): refused,
		// and the chunk rolls back, so the child is not stored.
		outside := childOf(t, ownParent, 1)
		results, err = full.SpendAndCreateMulti(ctx, outpointOnly([]*bt.Tx{outside}), height, belowCheckpointOptions(height)...)
		if err == nil {
			err = results[0].Err
		}

		require.True(t, utxo.IsLaneParentMissing(err), "%v", err)
		require.Contains(t, err.Error(), ownParent.TxIDChainHash().String()+":1 ")

		_, err = full.Get(ctx, outside.TxIDChainHash())
		require.ErrorIs(t, err, errors.ErrTxNotFound, "the refused chunk rolled back")

		// The refusal names the output the list spends, not output 0.
		results, err = full.SpendAndCreateMulti(ctx, outpointOnly([]*bt.Tx{ownParent, childOf(t, ownParent, 1)}), height, belowCheckpointOptions(height)...)
		if err == nil {
			err = results[0].Err
		}

		require.True(t, utxo.IsLaneParentMissing(err), "%v", err)
		require.Contains(t, err.Error(), ownParent.TxIDChainHash().String()+":1 ")

		// A stored child whose parent holds a position is marked mined.
		positionedParent := tests.BuildMultiWorkload(t, 0xfe, 1, 1).Roots[0]
		_, _, err = full.SpendAndCreate(ctx, positionedParent, height-1, utxo.WithCreateOnly(), utxo.WithLanePosition(lane.Pack(5, 62_310)))
		require.NoError(t, err)

		full.settings.UtxoStore.SetLaneConversionFinished(false)

		storedChild := childOf(t, positionedParent, 0)
		_, _, err = full.SpendAndCreate(ctx, storedChild, height-1, utxo.WithLanePosition(lane.Pack(5, 62_311)))
		require.NoError(t, err)

		full.settings.UtxoStore.SetLaneConversionFinished(true)

		results, err = full.SpendAndCreateMulti(ctx, outpointOnly([]*bt.Tx{storedChild}), height, belowCheckpointOptions(height)...)
		require.NoError(t, err)
		require.NoError(t, results[0].Err)
	})

	t.Run("repeat of a netted child whose parent has no position", func(t *testing.T) {
		s, ctx := newLaneStore(t)
		full := prepareLaneColumns(t, s, ctx)

		const height = 831
		root := tests.BuildMultiWorkload(t, 0xee, 1, 1).Roots[0]
		_, _, err := full.SpendAndCreate(ctx, root, height-1, utxo.WithCreateOnly(), utxo.WithLanePosition(lane.Pack(5, 64_000)))
		require.NoError(t, err)

		parent := childOf(t, root, 0)
		child := childOf(t, parent, 0)
		list := outpointOnly([]*bt.Tx{parent, child})
		results, err := full.SpendAndCreateMulti(ctx, list, height, belowCheckpointOptions(height)...)
		require.NoError(t, err)
		for _, result := range results {
			require.NoError(t, result.Err)
			require.Equal(t, utxo.MultiTxCreated, result.Status)
		}

		full.settings.UtxoStore.SetLaneConversionFinished(true)
		t.Cleanup(func() { full.settings.UtxoStore.SetLaneConversionFinished(false) })

		results, err = full.SpendAndCreateMulti(ctx, list, height, belowCheckpointOptions(height)...)
		if err == nil {
			for _, result := range results {
				if result.Err != nil {
					err = result.Err
					break
				}
			}
		}
		require.True(t, utxo.IsLaneParentMissing(err), "strict repeat accepted a spend of a netted parent without a position: results=%+v err=%v", results, err)
		require.Contains(t, err.Error(), parent.TxIDChainHash().String()+":0 ")

		tag, err := full.pool.Exec(ctx, `UPDATE tx_mined SET lane_position = $1 WHERE txid = $2`,
			lane.ToSigned(lane.Pack(5, 64_001)), parent.TxIDChainHash()[:])
		require.NoError(t, err)
		require.EqualValues(t, 1, tag.RowsAffected())

		// An outside parent whose record has aged out passes: no row is left that says it holds none.
		for _, table := range []string{"tx_ident", "tx_mined"} {
			_, err = full.pool.Exec(ctx, "DELETE FROM "+table+" WHERE txid = $1", root.TxIDChainHash()[:])
			require.NoError(t, err, table)
		}

		results, err = full.SpendAndCreateMulti(ctx, list, height, belowCheckpointOptions(height)...)
		require.NoError(t, err)
		for _, result := range results {
			require.NoError(t, result.Err)
			require.Equal(t, utxo.MultiTxExisted, result.Status)
		}
	})

	t.Run("repeat of a netted child whose outside parent has no position", func(t *testing.T) {
		s, ctx := newLaneStore(t)
		full := prepareLaneColumns(t, s, ctx)

		const height = 833
		root := tests.BuildMultiWorkload(t, 0xef, 1, 1).Roots[0]
		_, _, err := full.SpendAndCreate(ctx, root, height-1, utxo.WithCreateOnly())
		require.NoError(t, err)

		// The netted write deletes root's coin and writes no journal row, so only root's record can say.
		list := outpointOnly([]*bt.Tx{childOf(t, root, 0)})
		results, err := full.SpendAndCreateMulti(ctx, list, height, belowCheckpointOptions(height)...)
		require.NoError(t, err)
		require.Equal(t, utxo.MultiTxCreated, results[0].Status)

		full.settings.UtxoStore.SetLaneConversionFinished(true)
		t.Cleanup(func() { full.settings.UtxoStore.SetLaneConversionFinished(false) })

		for attempt := 0; attempt < 2; attempt++ {
			results, err = full.SpendAndCreateMulti(ctx, list, height, belowCheckpointOptions(height)...)
			if err == nil {
				err = results[0].Err
			}

			require.True(t, utxo.IsLaneParentMissing(err), "attempt %d: results=%+v err=%v", attempt, results, err)
			require.Contains(t, err.Error(), root.TxIDChainHash().String()+":0 ")
		}
	})

	t.Run("no lane column on the coin rows", func(t *testing.T) {
		s, ctx := newLaneStore(t)
		require.False(t, s.laneCoinColumn)

		parent := tests.BuildMultiWorkload(t, 0xf9, 1, 1).Roots[0]
		_, _, err := s.SpendAndCreate(ctx, parent, 900, utxo.WithCreateOnly(), utxo.WithLanePosition(lane.Pack(5, 62_000)))
		require.NoError(t, err)

		s.settings.UtxoStore.SetLaneConversionFinished(true)
		t.Cleanup(func() { s.settings.UtxoStore.SetLaneConversionFinished(false) })

		_, _, err = s.SpendAndCreate(ctx, childOf(t, parent, 0), 901, utxo.WithLanePosition(lane.Pack(5, 62_001)))
		require.True(t, utxo.IsLaneParentMissing(err), "a coin row that cannot say is refused: %v", err)

		// The netted list refuses too: a transaction it spends for, and one stored before it.
		s.settings.UtxoStore.SetLaneConversionFinished(false)

		stored := childOf(t, parent, 1)
		_, _, err = s.SpendAndCreate(ctx, stored, 900, utxo.WithLanePosition(lane.Pack(5, 62_002)))
		require.NoError(t, err)

		s.settings.UtxoStore.SetLaneConversionFinished(true)
		s.SetLanePositionSource(tests.NewScriptedLanePositions(lane.Pack(5, 62_003), lane.Pack(5, 62_004)))
		t.Cleanup(func() { s.SetLanePositionSource(nil) })

		for _, tx := range []*bt.Tx{childOf(t, parent, 0), stored} {
			results, err := s.SpendAndCreateMulti(ctx, outpointOnly([]*bt.Tx{tx}), 901, belowCheckpointOptions(901)...)
			if err == nil {
				err = results[0].Err
			}

			require.True(t, utxo.IsLaneParentMissing(err), "%v", err)
		}
	})
}
