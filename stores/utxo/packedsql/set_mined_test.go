package packedsql

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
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

// TestSetMinedMissingTxErrors pins that a hash with no record is reported and does not stop the
// others: every record in the call, in later chunks too, is marked and returned.
func TestSetMinedMissingTxErrors(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	info := utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 100, OnLongestChain: true}

	first, last := newExtendedTx(t, 1, 430_000), newExtendedTx(t, 1, 431_000)

	for _, tx := range []*bt.Tx{first, last} {
		_, err := createTx(ctx, store, tx, 100)
		require.NoError(t, err)
	}

	hashes := []*chainhash.Hash{first.TxIDChainHash()}

	for i := 0; i < setMinedChunkSize; i++ {
		h := chainhash.HashH([]byte{byte(i), byte(i >> 8)})
		hashes = append(hashes, &h)
	}

	hashes = append(hashes, last.TxIDChainHash())

	marked, err := store.SetMinedMulti(ctx, hashes, info)
	require.ErrorIs(t, err, errors.ErrTxNotFound)
	require.True(t, utxo.SetMinedOnlyMissing(err))
	require.Equal(t, map[chainhash.Hash][]uint32{*first.TxIDChainHash(): {1}, *last.TxIDChainHash(): {1}}, marked)

	unmined, _ := minedStateOf(t, store, last)
	require.Nil(t, unmined)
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

	ctx := context.Background()
	hash := *tx.TxIDChainHash()
	missing := *newExtendedTx(t, 1, 441_000).TxIDChainHash()

	marked, _ := minedStateOf(t, store, tx)
	require.NotNil(t, marked)

	require.NoError(t, store.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{missing, hash, hash}, true),
		"a mined transaction may have been pruned")

	marked, _ = minedStateOf(t, store, tx)
	require.Nil(t, marked)

	require.ErrorIs(t, store.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{missing, hash, hash}, false), errors.ErrTxNotFound,
		"the caller would put a transaction with no record back into its templates")

	marked, _ = minedStateOf(t, store, tx)
	require.NotNil(t, marked, "a missing record must not stop the others")

	require.NoError(t, store.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{hash, hash}, false))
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

// TestSetMinedDeleteAtHeight pins the delete_at_height each mined-state change leaves. A conflicting
// row must always end with one, because nothing else gets it pruned.
func TestSetMinedDeleteAtHeight(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()

	require.NoError(t, store.SetBlockHeight(200))

	retention := int64(store.settings.GetUtxoStoreSpentDeleteRetention())
	height := func(h int64) *int64 { return &h }

	first := utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 100, OnLongestChain: true}
	onChain := utxo.MinedBlockInfo{BlockID: 2, BlockHeight: 150, OnLongestChain: true}
	offChain := utxo.MinedBlockInfo{BlockID: 2, BlockHeight: 150}
	unset := utxo.MinedBlockInfo{BlockID: 1, UnsetMined: true}

	cases := []struct {
		name        string
		info        utxo.MinedBlockInfo
		conflicting bool
		spent       bool
		preserved   bool
		before      *int64
		want        *int64
	}{
		{name: "on chain, spent, none", info: onChain, spent: true, want: height(150 + retention)},
		{name: "on chain, spent, lower", info: onChain, spent: true, before: height(110), want: height(150 + retention)},
		{name: "on chain, spent, higher", info: onChain, spent: true, before: height(9_000), want: height(9_000)},
		{name: "on chain, unspent, stale", info: onChain, before: height(110)},
		{name: "on chain, conflicting, lower", info: onChain, conflicting: true, before: height(110), want: height(150 + retention)},
		{name: "off chain, spent, still mined", info: offChain, spent: true, want: height(150 + retention)},
		{name: "off chain, conflicting, none", info: offChain, conflicting: true, want: height(150 + retention)},
		{name: "off chain, conflicting, kept", info: offChain, conflicting: true, before: height(9_000), want: height(9_000)},
		{name: "unset, spent", info: unset, spent: true, before: height(9_000)},
		{name: "unset, conflicting, none", info: unset, conflicting: true, want: height(200 + retention)},
		{name: "unset, conflicting, kept", info: unset, conflicting: true, before: height(9_000), want: height(9_000)},
		{name: "off chain, preserved", info: offChain, conflicting: true, preserved: true},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tx := newExtendedTx(t, 1, 480_000+uint64(i)*1000) //nolint:gosec

			_, err := createTx(ctx, store, tx, 100, utxo.WithMinedBlockInfo(first), utxo.WithConflicting(tc.conflicting))
			require.NoError(t, err)

			if tc.spent {
				_, err = spendTx(ctx, store, newSpendingTx(t, tx, 0), 101)
				require.NoError(t, err)
			}

			var preserveUntil *int64
			if tc.preserved {
				preserveUntil = height(9_000)
			}

			_, err = store.pool.Exec(ctx, `UPDATE packed_txs SET delete_at_height = $2, preserve_until = $3 WHERE hash = $1`,
				tx.TxIDChainHash()[:], tc.before, preserveUntil)
			require.NoError(t, err)

			_, err = store.SetMinedMulti(ctx, []*chainhash.Hash{tx.TxIDChainHash()}, tc.info)
			require.NoError(t, err)

			_, got := minedStateOf(t, store, tx)
			require.Equal(t, tc.want, got)
		})
	}
}
