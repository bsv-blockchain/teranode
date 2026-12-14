package aerospike_test

import (
	"cmp"
	"slices"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// The range query takes [from, before) with its height, on the server's inclusive range filter, and
// returns only creating records; the stale query still ranges [1, before).
func TestQueryCreatingTxsInRangeEdges(t *testing.T) {
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	client, store, ctx, deferFn := initAerospike(t, tSettings, logger)
	t.Cleanup(deferFn)
	cleanDB(t, client)

	parent := conflictingIndexParent(t, ctx, store, 8301, 4)

	created := map[uint32]chainhash.Hash{}

	for i, height := range []uint32{10, 11, 12} {
		tx := conflictingIndexTx(t, parent, []uint32{uint32(i)}, 1) //nolint:gosec // i is small

		_, err := store.Create(ctx, tx, height, utxo.WithCreating(true))
		require.NoError(t, err)

		created[height] = *tx.TxIDChainHash()
	}

	final := conflictingIndexTx(t, parent, []uint32{3}, 1)
	_, err := store.Create(ctx, final, 11)
	require.NoError(t, err)

	query := func(from, before uint32) []utxo.CreatingTx {
		got, err := store.QueryCreatingTxsInRange(ctx, from, before)
		require.NoError(t, err)

		slices.SortFunc(got, func(a, b utxo.CreatingTx) int { return cmp.Compare(a.UnminedSince, b.UnminedSince) })

		return got
	}

	at := func(heights ...uint32) []utxo.CreatingTx {
		want := make([]utxo.CreatingTx, 0, len(heights))
		for _, h := range heights {
			want = append(want, utxo.CreatingTx{Hash: created[h], UnminedSince: h})
		}

		return want
	}

	require.Equal(t, at(11), query(11, 12), "the top is exclusive and the final record at 11 is filtered out")
	require.Equal(t, at(10, 11, 12), query(10, 13))
	require.Equal(t, at(10), query(0, 11), "from 0 reads from 1")
	require.Equal(t, at(12), query(12, 13), "the bottom is inclusive")
	require.Empty(t, query(12, 12))
	require.Empty(t, query(13, 12))

	stale, err := store.QueryStaleCreatingTxs(ctx, 12, 0)
	require.NoError(t, err)
	require.ElementsMatch(t, []chainhash.Hash{created[10], created[11]}, stale)
}
