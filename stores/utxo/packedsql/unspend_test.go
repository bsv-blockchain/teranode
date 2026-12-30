package packedsql

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/stretchr/testify/require"
)

func TestUnspendPageSlot(t *testing.T) {
	store := newTestStore(t)

	parent := newExtendedTx(t, int(store.pageSize)+2, 910_000)
	_, err := createTx(context.Background(), store, parent, 100)
	require.NoError(t, err)

	pageVout := store.pageSize + 1

	spends, err := spendTx(context.Background(), store, newSpendingTx(t, parent, pageVout), 101)
	require.NoError(t, err)
	require.NoError(t, spends[0].Err)

	require.NoError(t, store.Unspend(context.Background(), spends))
	require.Equal(t, make([]byte, slotSpendSize), slotSpend(t, store, parent, pageVout))

	var pageSpent int
	require.NoError(t, store.pool.QueryRow(context.Background(),
		`SELECT spent_count FROM packed_tx_pages WHERE hash = $1 AND page = 1`,
		parent.TxIDChainHash()[:]).Scan(&pageSpent))
	require.Zero(t, pageSpent)
}

func TestUnspendOwnershipFence(t *testing.T) {
	store := newTestStore(t)
	parent := newExtendedTx(t, 1, 290_000)

	_, err := createTx(context.Background(), store, parent, 100,
		utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 100, OnLongestChain: true}))
	require.NoError(t, err)

	spenderA := newSpendingTx(t, parent, 0)

	spendsA, err := spendTx(context.Background(), store, spenderA, 101)
	require.NoError(t, err)

	other := newExtendedTx(t, 1, 291_000)
	wrong := spendsA[0].Clone()
	wrong.SpendingData.TxID = other.TxIDChainHash()

	require.NoError(t, store.Unspend(context.Background(), []*utxo.Spend{wrong}))
	require.NotEqual(t, make([]byte, slotSpendSize), slotSpend(t, store, parent, 0))

	require.NoError(t, store.Unspend(context.Background(), spendsA))
	require.Equal(t, make([]byte, slotSpendSize), slotSpend(t, store, parent, 0))

	var spentCount int

	var dah *int64
	require.NoError(t, store.pool.QueryRow(context.Background(),
		`SELECT spent_count, delete_at_height FROM packed_txs WHERE hash = $1`,
		parent.TxIDChainHash()[:]).Scan(&spentCount, &dah))
	require.Equal(t, 0, spentCount)
	require.Nil(t, dah)

	spendsB, err := spendTx(context.Background(), store, spenderA, 101)
	require.NoError(t, err)

	require.NoError(t, store.Unspend(context.Background(), spendsB, true))

	var flags int16
	require.NoError(t, store.pool.QueryRow(context.Background(),
		`SELECT flags FROM packed_txs WHERE hash = $1`, parent.TxIDChainHash()[:]).Scan(&flags))
	require.NotZero(t, flags&flagLocked)
}
