package utxoset

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/bsv-blockchain/teranode/util/lane"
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
	})
}
