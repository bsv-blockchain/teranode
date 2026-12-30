package packedsql

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/stretchr/testify/require"
)

func TestSetMinedMulti(t *testing.T) {
	store := newTestStore(t)

	tx1 := newExtendedTx(t, 1, 400_000)
	tx2 := newExtendedTx(t, 1, 401_000)

	_, err := createTx(context.Background(), store, tx1, 100)
	require.NoError(t, err)
	_, err = createTx(context.Background(), store, tx2, 100)
	require.NoError(t, err)

	hashes := []*chainhash.Hash{tx1.TxIDChainHash(), tx2.TxIDChainHash()}

	result, err := store.SetMinedMulti(context.Background(), hashes,
		utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 100, SubtreeIdx: 1, OnLongestChain: true})
	require.NoError(t, err)
	require.Len(t, result, 2)
	require.Contains(t, result[*tx1.TxIDChainHash()], uint32(7))
	require.Contains(t, result[*tx2.TxIDChainHash()], uint32(7))

	var unminedSince *int64

	var blockRefs []byte
	require.NoError(t, store.pool.QueryRow(context.Background(),
		`SELECT unmined_since, block_refs FROM packed_txs WHERE hash = $1`, tx1.TxIDChainHash()[:]).
		Scan(&unminedSince, &blockRefs))
	require.Nil(t, unminedSince)

	ids, heights, subtrees := unpackBlockRefs(blockRefs)
	require.Equal(t, []uint32{7}, ids)
	require.Equal(t, []uint32{100}, heights)
	require.Equal(t, []int{1}, subtrees)
}

func TestSetMinedStampsDAHForFullySpent(t *testing.T) {
	store := newTestStore(t)
	parent := newExtendedTx(t, 1, 410_000)

	_, err := createTx(context.Background(), store, parent, 100)
	require.NoError(t, err)

	_, err = spendTx(context.Background(), store, newSpendingTx(t, parent, 0), 101)
	require.NoError(t, err)

	_, err = store.SetMinedMulti(context.Background(), []*chainhash.Hash{parent.TxIDChainHash()},
		utxo.MinedBlockInfo{BlockID: 3, BlockHeight: 105, OnLongestChain: true})
	require.NoError(t, err)

	var dah *int64
	require.NoError(t, store.pool.QueryRow(context.Background(),
		`SELECT delete_at_height FROM packed_txs WHERE hash = $1`, parent.TxIDChainHash()[:]).Scan(&dah))

	retention := int64(store.settings.GetUtxoStoreSpentDeleteRetention())
	require.NotNil(t, dah)
	require.Equal(t, 105+retention, *dah)
}

func TestUnsetMined(t *testing.T) {
	store := newTestStore(t)
	tx := newExtendedTx(t, 1, 420_000)

	_, err := createTx(context.Background(), store, tx, 100,
		utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 5, BlockHeight: 100, SubtreeIdx: 0, OnLongestChain: true}))
	require.NoError(t, err)

	require.NoError(t, store.SetBlockHeight(110))

	_, err = store.SetMinedMulti(context.Background(), []*chainhash.Hash{tx.TxIDChainHash()},
		utxo.MinedBlockInfo{BlockID: 5, UnsetMined: true})
	require.NoError(t, err)

	var unminedSince *int64

	var dah *int64

	var blockRefs []byte
	require.NoError(t, store.pool.QueryRow(context.Background(),
		`SELECT unmined_since, delete_at_height, block_refs FROM packed_txs WHERE hash = $1`,
		tx.TxIDChainHash()[:]).Scan(&unminedSince, &dah, &blockRefs))
	require.NotNil(t, unminedSince)
	require.Equal(t, int64(utxo.BackdatedUnminedSince(110, store.settings.UtxoStore.UnminedTxRetention)), *unminedSince)
	require.Nil(t, dah)
	require.Empty(t, blockRefs)

	missing := newExtendedTx(t, 1, 421_000)

	_, err = store.SetMinedMulti(context.Background(), []*chainhash.Hash{missing.TxIDChainHash()},
		utxo.MinedBlockInfo{BlockID: 5, UnsetMined: true})
	require.NoError(t, err)
}

func TestSetMinedMissingTxErrors(t *testing.T) {
	store := newTestStore(t)
	missing := newExtendedTx(t, 1, 430_000)

	_, err := store.SetMinedMulti(context.Background(), []*chainhash.Hash{missing.TxIDChainHash()},
		utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 100, OnLongestChain: true})
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.ErrTxNotFound))
}

func TestMarkTransactionsOnLongestChain(t *testing.T) {
	store := newTestStore(t)
	tx := newExtendedTx(t, 1, 440_000)

	_, err := createTx(context.Background(), store, tx, 100)
	require.NoError(t, err)

	require.NoError(t, store.MarkTransactionsOnLongestChain(context.Background(),
		[]chainhash.Hash{*tx.TxIDChainHash()}, true))

	var unminedSince *int64
	require.NoError(t, store.pool.QueryRow(context.Background(),
		`SELECT unmined_since FROM packed_txs WHERE hash = $1`, tx.TxIDChainHash()[:]).Scan(&unminedSince))
	require.Nil(t, unminedSince)

	require.NoError(t, store.SetBlockHeight(120))
	require.NoError(t, store.MarkTransactionsOnLongestChain(context.Background(),
		[]chainhash.Hash{*tx.TxIDChainHash()}, false))

	require.NoError(t, store.pool.QueryRow(context.Background(),
		`SELECT unmined_since FROM packed_txs WHERE hash = $1`, tx.TxIDChainHash()[:]).Scan(&unminedSince))
	require.NotNil(t, unminedSince)
	want := int64(utxo.BackdatedUnminedSince(120, store.settings.UtxoStore.UnminedTxRetention))
	require.Equal(t, want, *unminedSince)

	require.NoError(t, store.SetBlockHeight(500))
	require.NoError(t, store.MarkTransactionsOnLongestChain(context.Background(),
		[]chainhash.Hash{*tx.TxIDChainHash()}, false))

	require.NoError(t, store.pool.QueryRow(context.Background(),
		`SELECT unmined_since FROM packed_txs WHERE hash = $1`, tx.TxIDChainHash()[:]).Scan(&unminedSince))
	require.NotNil(t, unminedSince)
	require.Equal(t, want, *unminedSince, "an existing unmined_since must be kept")

	missing := newExtendedTx(t, 1, 441_000)
	err = store.MarkTransactionsOnLongestChain(context.Background(),
		[]chainhash.Hash{*missing.TxIDChainHash()}, true)
	require.Error(t, err)
}

func minedStateOf(t *testing.T, store *Store, tx interface{ TxIDChainHash() *chainhash.Hash }) (unminedSince, dah *int64) {
	t.Helper()

	require.NoError(t, store.pool.QueryRow(context.Background(),
		`SELECT unmined_since, delete_at_height FROM packed_txs WHERE hash = $1`,
		tx.TxIDChainHash()[:]).Scan(&unminedSince, &dah))

	return unminedSince, dah
}

func TestUnsetMinedKeepsExistingUnminedSince(t *testing.T) {
	store := newTestStore(t)
	tx := newExtendedTx(t, 1, 450_000)

	_, err := createTx(context.Background(), store, tx, 100)
	require.NoError(t, err)

	before, _ := minedStateOf(t, store, tx)
	require.NotNil(t, before)

	require.NoError(t, store.SetBlockHeight(900))

	_, err = store.SetMinedMulti(context.Background(), []*chainhash.Hash{tx.TxIDChainHash()},
		utxo.MinedBlockInfo{BlockID: 5, UnsetMined: true})
	require.NoError(t, err)

	after, _ := minedStateOf(t, store, tx)
	require.NotNil(t, after)
	require.Equal(t, *before, *after, "an existing unmined_since must be kept")
}

func TestSetMinedOffChainKeepsDAHWhileStillMined(t *testing.T) {
	store := newTestStore(t)
	tx := newExtendedTx(t, 1, 460_000)

	_, err := createTx(context.Background(), store, tx, 100,
		utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 100, OnLongestChain: true}))
	require.NoError(t, err)

	_, err = spendTx(context.Background(), store, newSpendingTx(t, tx, 0), 101)
	require.NoError(t, err)

	_, dahBefore := minedStateOf(t, store, tx)
	require.NotNil(t, dahBefore)

	_, err = store.SetMinedMulti(context.Background(), []*chainhash.Hash{tx.TxIDChainHash()},
		utxo.MinedBlockInfo{BlockID: 2, BlockHeight: 101, OnLongestChain: false})
	require.NoError(t, err)

	unmined, dahAfter := minedStateOf(t, store, tx)
	require.Nil(t, unmined)
	require.NotNil(t, dahAfter, "a tx still mined on the main chain keeps its DAH")
	require.Equal(t, *dahBefore, *dahAfter)

	_, err = store.SetMinedMulti(context.Background(), []*chainhash.Hash{tx.TxIDChainHash()},
		utxo.MinedBlockInfo{BlockID: 1, UnsetMined: true})
	require.NoError(t, err)

	_, err = store.SetMinedMulti(context.Background(), []*chainhash.Hash{tx.TxIDChainHash()},
		utxo.MinedBlockInfo{BlockID: 2, UnsetMined: true})
	require.NoError(t, err)

	unmined, dahAfter = minedStateOf(t, store, tx)
	require.NotNil(t, unmined)
	require.Nil(t, dahAfter, "a tx with no block left loses its DAH")
}

func TestMarkOnLongestChainRestampsDAHOfFullySpentTx(t *testing.T) {
	store := newTestStore(t)
	tx := newExtendedTx(t, 1, 470_000)

	_, err := createTx(context.Background(), store, tx, 100,
		utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 100, OnLongestChain: true}))
	require.NoError(t, err)

	_, err = spendTx(context.Background(), store, newSpendingTx(t, tx, 0), 101)
	require.NoError(t, err)

	hashes := []chainhash.Hash{*tx.TxIDChainHash()}

	require.NoError(t, store.SetBlockHeight(150))
	require.NoError(t, store.MarkTransactionsOnLongestChain(context.Background(), hashes, false))

	unmined, _ := minedStateOf(t, store, tx)
	require.NotNil(t, unmined)

	_, err = store.pool.Exec(context.Background(),
		`UPDATE packed_txs SET delete_at_height = NULL WHERE hash = $1`, tx.TxIDChainHash()[:])
	require.NoError(t, err)

	require.NoError(t, store.MarkTransactionsOnLongestChain(context.Background(), hashes, true))

	unmined, dah := minedStateOf(t, store, tx)
	require.Nil(t, unmined)
	require.NotNil(t, dah)
	require.Equal(t, int64(151)+int64(store.settings.GetUtxoStoreSpentDeleteRetention()), *dah)

	require.NoError(t, store.SetLocked(context.Background(), hashes, true))

	_, dah = minedStateOf(t, store, tx)
	require.Nil(t, dah, "a locked tx has no DAH")

	require.NoError(t, store.SetLocked(context.Background(), hashes, false))

	_, dah = minedStateOf(t, store, tx)
	require.NotNil(t, dah)
	require.Equal(t, int64(151)+int64(store.settings.GetUtxoStoreSpentDeleteRetention()), *dah, "the unlock stamps the same DAH")
}
