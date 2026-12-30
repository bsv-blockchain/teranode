package packedsql

import (
	"context"
	"fmt"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/stretchr/testify/require"
)

func newSpendingTx(t testing.TB, parent *bt.Tx, vouts ...uint32) *bt.Tx {
	t.Helper()

	tx := bt.NewTx()

	for _, vout := range vouts {
		require.NoError(t, tx.FromUTXOs(&bt.UTXO{
			TxIDHash:      parent.TxIDChainHash(),
			Vout:          vout,
			LockingScript: parent.Outputs[vout].LockingScript,
			Satoshis:      parent.Outputs[vout].Satoshis,
		}))
	}

	for i := range tx.Inputs {
		tx.Inputs[i].UnlockingScript = bscript.NewFromBytes([]byte{0x00, 0x48, 0x30, 0x45})
	}

	require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1000))

	return tx
}

func setFlags(t *testing.T, store *Store, tx *bt.Tx, flags int16) {
	t.Helper()

	_, err := store.pool.Exec(context.Background(),
		`UPDATE packed_txs SET flags = flags | $2 WHERE hash = $1`, tx.TxIDChainHash()[:], flags)
	require.NoError(t, err)
}

func slotSpend(t *testing.T, store *Store, tx *bt.Tx, vout uint32) []byte {
	t.Helper()

	page := pageOfVout(vout, store.pageSize)
	slot := slotOfVout(vout, store.pageSize)

	var b []byte

	var err error
	if page == 0 {
		err = store.pool.QueryRow(context.Background(),
			`SELECT substring(spends FROM $2 FOR 40) FROM packed_txs WHERE hash = $1`,
			tx.TxIDChainHash()[:], int(slot)*slotSpendSize+1).Scan(&b)
	} else {
		err = store.pool.QueryRow(context.Background(),
			`SELECT substring(spends FROM $3 FOR 40) FROM packed_tx_pages WHERE hash = $1 AND page = $2`,
			tx.TxIDChainHash()[:], page, int(slot)*slotSpendSize+1).Scan(&b)
	}

	require.NoError(t, err)

	return b
}

func TestSpendTwoOutputsOneParent(t *testing.T) {
	store := newTestStore(t)
	parent := newExtendedTx(t, 2, 200_000)

	_, err := createTx(context.Background(), store, parent, 100)
	require.NoError(t, err)

	spender := newSpendingTx(t, parent, 0, 1)

	spends, err := spendTx(context.Background(), store, spender, 101)
	require.NoError(t, err)
	require.Len(t, spends, 2)

	for _, sp := range spends {
		require.NoError(t, sp.Err)
	}

	require.NotEqual(t, make([]byte, slotSpendSize), slotSpend(t, store, parent, 0))
	require.NotEqual(t, make([]byte, slotSpendSize), slotSpend(t, store, parent, 1))

	_, _, spentCount, _, _, _ := rowCounts(t, store, parent)
	require.Equal(t, 2, spentCount)
}

func TestSpendSetsDAHWhenFullySpentAndMined(t *testing.T) {
	store := newTestStore(t)

	mined := newExtendedTx(t, 1, 210_000)
	_, err := createTx(context.Background(), store, mined, 100,
		utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 100, OnLongestChain: true}))
	require.NoError(t, err)

	unmined := newExtendedTx(t, 1, 211_000)
	_, err = createTx(context.Background(), store, unmined, 100)
	require.NoError(t, err)

	_, err = spendTx(context.Background(), store, newSpendingTx(t, mined, 0), 101)
	require.NoError(t, err)

	_, err = spendTx(context.Background(), store, newSpendingTx(t, unmined, 0), 101)
	require.NoError(t, err)

	var minedDAH *int64

	var unminedDAH *int64
	require.NoError(t, store.pool.QueryRow(context.Background(),
		`SELECT delete_at_height FROM packed_txs WHERE hash = $1`, mined.TxIDChainHash()[:]).Scan(&minedDAH))
	require.NoError(t, store.pool.QueryRow(context.Background(),
		`SELECT delete_at_height FROM packed_txs WHERE hash = $1`, unmined.TxIDChainHash()[:]).Scan(&unminedDAH))

	retention := int64(store.settings.GetUtxoStoreSpentDeleteRetention())
	require.NotNil(t, minedDAH)
	require.Equal(t, 101+retention, *minedDAH)
	require.Nil(t, unminedDAH)
}

func TestDoubleSpendReturnsUtxoSpent(t *testing.T) {
	store := newTestStore(t)
	parent := newExtendedTx(t, 1, 220_000)

	_, err := createTx(context.Background(), store, parent, 100)
	require.NoError(t, err)

	spenderA := newSpendingTx(t, parent, 0)
	_, err = spendTx(context.Background(), store, spenderA, 101)
	require.NoError(t, err)

	spenderB := bt.NewTx()
	require.NoError(t, spenderB.FromUTXOs(&bt.UTXO{
		TxIDHash:      parent.TxIDChainHash(),
		Vout:          0,
		LockingScript: parent.Outputs[0].LockingScript,
		Satoshis:      parent.Outputs[0].Satoshis,
	}))
	spenderB.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x51})
	require.NoError(t, spenderB.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 999))

	spends, err := spendTx(context.Background(), store, spenderB, 101)
	require.Error(t, err)
	require.Len(t, spends, 1)
	require.Error(t, spends[0].Err)
	require.True(t, errors.Is(spends[0].Err, errors.ErrSpent))
	require.NotNil(t, spends[0].ConflictingTxID)
	require.Equal(t, spenderA.TxID(), spends[0].ConflictingTxID.String())
}

func TestSpendIdempotent(t *testing.T) {
	store := newTestStore(t)
	parent := newExtendedTx(t, 1, 230_000)

	_, err := createTx(context.Background(), store, parent, 100)
	require.NoError(t, err)

	spender := newSpendingTx(t, parent, 0)

	_, err = spendTx(context.Background(), store, spender, 101)
	require.NoError(t, err)

	spends, err := spendTx(context.Background(), store, spender, 101)
	require.NoError(t, err)
	require.NoError(t, spends[0].Err)
}

func TestSpendFlagGuards(t *testing.T) {
	cases := []struct {
		name    string
		flag    int16
		wantErr error
		ignore  utxo.IgnoreFlags
		ignored bool
	}{
		{"frozen", flagFrozen, errors.ErrFrozen, utxo.IgnoreFlags{IgnoreConflicting: true, IgnoreLocked: true}, false},
		{"conflicting", flagConflicting, errors.ErrTxConflicting, utxo.IgnoreFlags{IgnoreConflicting: true}, true},
		{"locked", flagLocked, errors.ErrTxLocked, utxo.IgnoreFlags{IgnoreLocked: true}, true},
	}

	store := newTestStore(t)

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			parent := newExtendedTx(t, 1, 240_000+uint64(i)*1000)

			_, err := createTx(context.Background(), store, parent, 100)
			require.NoError(t, err)

			setFlags(t, store, parent, tc.flag)

			spends, err := spendTx(context.Background(), store, newSpendingTx(t, parent, 0), 101)
			require.Error(t, err)
			require.True(t, errors.Is(spends[0].Err, tc.wantErr), "got %v", spends[0].Err)

			spends, err = spendTx(context.Background(), store, newSpendingTx(t, parent, 0), 101, tc.ignore)
			if tc.ignored {
				require.NoError(t, err)
				require.NoError(t, spends[0].Err)
			} else {
				require.Error(t, err)
				require.True(t, errors.Is(spends[0].Err, errors.ErrFrozen))
			}
		})
	}
}

// TestSpendCoinbaseImmature covers both spend paths: a frozen sibling output gives the coinbase an
// override, which sends every spend of it through the slow path.
func TestSpendCoinbaseImmature(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	maturity := uint32(store.settings.ChainCfgParams.CoinbaseMaturity)

	for i, withOverride := range []bool{false, true} {
		parent := newExtendedTx(t, 2, 250_000+uint64(i)*1000) //nolint:gosec

		_, err := createTx(ctx, store, parent, 200, utxo.WithSetCoinbase(true))
		require.NoError(t, err)

		if withOverride {
			utxoHash, err := util.UTXOHashFromOutput(parent.TxIDChainHash(), parent.Outputs[1], 1)
			require.NoError(t, err)

			require.NoError(t, store.FreezeUTXOs(ctx,
				[]*utxo.Spend{{TxID: parent.TxIDChainHash(), Vout: 1, UTXOHash: utxoHash}}, store.settings))
		}

		spends, err := spendTx(ctx, store, newSpendingTx(t, parent, 0), 200+maturity-1)
		require.Error(t, err)
		require.ErrorIs(t, spends[0].Err, errors.ErrTxCoinbaseImmature, "override=%t", withOverride)

		spends, err = spendTx(ctx, store, newSpendingTx(t, parent, 0), 200+maturity)
		require.NoError(t, err, "override=%t", withOverride)
		require.NoError(t, spends[0].Err)
	}
}

func TestSpendUtxoHashMismatch(t *testing.T) {
	store := newTestStore(t)
	parent := newExtendedTx(t, 2, 260_000)

	_, err := createTx(context.Background(), store, parent, 100)
	require.NoError(t, err)

	spender := bt.NewTx()
	require.NoError(t, spender.FromUTXOs(&bt.UTXO{
		TxIDHash:      parent.TxIDChainHash(),
		Vout:          0,
		LockingScript: parent.Outputs[1].LockingScript,
		Satoshis:      parent.Outputs[1].Satoshis + 42,
	}))
	spender.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x51})
	require.NoError(t, spender.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 999))

	spends, err := spendTx(context.Background(), store, spender, 101)
	require.Error(t, err)
	require.True(t, errors.Is(spends[0].Err, errors.ErrUtxoHashMismatch), "got %v", spends[0].Err)

	spends, err = spendTx(context.Background(), store, spender, 101, utxo.IgnoreFlags{SkipUTXOHashCheck: true})
	require.NoError(t, err)
	require.NoError(t, spends[0].Err)
}

func TestSpendMultiPage(t *testing.T) {
	store := newTestStore(t)
	parent := newExtendedTx(t, int(store.pageSize)+2, 270_000)

	_, err := createTx(context.Background(), store, parent, 100,
		utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 100, OnLongestChain: true}))
	require.NoError(t, err)

	spends, err := spendTx(context.Background(), store, newSpendingTx(t, parent, 0, store.pageSize), 101)
	require.NoError(t, err)
	require.NoError(t, spends[0].Err)
	require.NoError(t, spends[1].Err)

	var pageSpent int
	require.NoError(t, store.pool.QueryRow(context.Background(),
		`SELECT spent_count FROM packed_tx_pages WHERE hash = $1 AND page = 1`,
		parent.TxIDChainHash()[:]).Scan(&pageSpent))
	require.Equal(t, 1, pageSpent)

	remaining := make([]uint32, 0, store.pageSize+1)

	for v := uint32(1); v < store.pageSize; v++ {
		remaining = append(remaining, v)
	}

	remaining = append(remaining, store.pageSize+1)

	_, err = spendTx(context.Background(), store, newSpendingTx(t, parent, remaining...), 101)
	require.NoError(t, err)

	var pagesSpent int

	var dah *int64
	require.NoError(t, store.pool.QueryRow(context.Background(),
		`SELECT pages_spent, delete_at_height FROM packed_txs WHERE hash = $1`,
		parent.TxIDChainHash()[:]).Scan(&pagesSpent, &dah))
	require.Equal(t, 1, pagesSpent)
	require.NotNil(t, dah)
}

func TestSpendNotFoundParent(t *testing.T) {
	store := newTestStore(t)
	parent := newExtendedTx(t, 1, 280_000)

	spends, err := spendTx(context.Background(), store, newSpendingTx(t, parent, 0), 101)
	require.Error(t, err)
	require.True(t, errors.Is(spends[0].Err, errors.ErrTxNotFound), "got %v", spends[0].Err)
}

// TestPageCompletionCountsOnceUnderConcurrentSpends spends every output of an overflow page at once
// through both writers of spends. Exactly one of them completes the page: a page counted twice
// would tombstone a parent that still has unspent outputs on another page.
func TestPageCompletionCountsOnceUnderConcurrentSpends(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()

	const pageSpends = 16

	for round := 0; round < 5; round++ {
		parent := newExtendedTx(t, int(store.pageSize)+pageSpends, 280_000+uint64(round)*1000) //nolint:gosec

		_, err := createTx(ctx, store, parent, 100,
			utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 100, OnLongestChain: true}))
		require.NoError(t, err)

		start := make(chan struct{})
		errs := make(chan error, pageSpends)

		for j := uint32(0); j < pageSpends; j++ {
			child := newSpendingTx(t, parent, store.pageSize+j)

			spends, spendsErr := utxo.GetSpends(child)
			require.NoError(t, spendsErr)

			go func() {
				<-start

				if j%4 == 0 {
					_, _, spendErr := store.SpendAndCreate(ctx, child, 101, utxo.WithSpendOnly())
					errs <- spendErr

					return
				}

				errs <- store.RestoreConflictSpends(ctx, spends, 101)
			}()
		}

		close(start)

		for j := 0; j < pageSpends; j++ {
			require.NoError(t, awaitErr(t, errs))
		}

		var (
			pagesSpent int
			dah        *int64
		)

		require.NoError(t, store.pool.QueryRow(ctx, `SELECT pages_spent, delete_at_height FROM packed_txs WHERE hash = $1`,
			parent.TxIDChainHash()[:]).Scan(&pagesSpent, &dah))
		require.Equal(t, 1, pagesSpent, "the page is complete once")
		require.Nil(t, dah, "page 0 is unspent")
	}
}

// TestSpendReplayOfPrunedTransaction pins that an output which already records this spend, made long
// ago by a transaction with no record, refuses it: the pruner removed that transaction, and creating
// it again would hand out its outputs a second time. Every younger or stored spender is a retry.
func TestSpendReplayOfPrunedTransaction(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()

	const recordedAt = 1000

	store.settings.GlobalBlockHeightRetention = 288
	store.settings.UtxoStore.BlockHeightRetentionAdjustment = 0

	old := recordedAt + utxo.HistoricalSpendAge(store.settings.GetUtxoStoreBlockHeightRetention())

	cases := []struct {
		name        string
		incoming    uint32
		stored      bool
		noHeight    bool
		noRetention bool
		refused     bool
	}{
		{name: "old, spender pruned", incoming: old, refused: true},
		{name: "old, spender stored", incoming: old, stored: true},
		{name: "young, spender never stored", incoming: old - 1},
		{name: "below the recorded height", incoming: recordedAt - 100},
		{name: "no recorded height", incoming: old, noHeight: true},
		{name: "nothing is ever pruned", incoming: old, noRetention: true},
	}

	for i, tc := range cases {
		for _, vout := range []uint32{0, store.pageSize} {
			t.Run(fmt.Sprintf("%s, vout %d", tc.name, vout), func(t *testing.T) {
				parent := newExtendedTx(t, int(store.pageSize)+2, 750_000+uint64(i)*2000+uint64(vout)) //nolint:gosec

				_, err := createTx(ctx, store, parent, 100)
				require.NoError(t, err)

				child := newSpendingTx(t, parent, vout, vout+1)

				var opts []utxo.CreateOption
				if !tc.stored {
					opts = append(opts, utxo.WithSpendOnly())
				}

				height := uint32(recordedAt)
				if tc.noHeight {
					height = 0
				}

				_, spends, err := store.SpendAndCreate(ctx, child, height, opts...)
				require.NoError(t, err)

				recorded := slotSpend(t, store, parent, vout)

				require.NoError(t, store.Unspend(ctx, spends[1:]))
				require.Equal(t, make([]byte, slotSpendSize), slotSpend(t, store, parent, vout+1), "Unspend clears the height too")

				if tc.noRetention {
					store.settings.GlobalBlockHeightRetention = 0

					defer func() { store.settings.GlobalBlockHeightRetention = 288 }()
				}

				spends, err = spendTx(ctx, store, child, tc.incoming)
				require.Equal(t, recorded, slotSpend(t, store, parent, vout), "the recorded spend and its height stay")

				if !tc.refused {
					require.NoError(t, err)
					require.NotEqual(t, make([]byte, slotSpendSize), slotSpend(t, store, parent, vout+1))

					return
				}

				require.ErrorIs(t, err, errors.ErrUtxoSpendingTxPruned)
				require.ErrorIs(t, spends[0].Err, errors.ErrUtxoSpendingTxPruned)
				require.NotErrorIs(t, err, errors.ErrSpent, "a pruned replay is not a double spend")
				require.Equal(t, make([]byte, slotSpendSize), slotSpend(t, store, parent, vout+1), "the other input stays free")
			})
		}
	}
}

// TestOutpointOnlySpendRejectsNonUTXOOutput pins that an outpoint-only spend cannot spend
// an output that was never stored as a UTXO. Such a slot has a zeroed spend slot (so it
// looks unspent) and a zeroed hash slot, so without the non-zero-hash guard the UPDATE
// would succeed, inflate spent_count past page0_count and tombstone the row early.
func TestOutpointOnlySpendRejectsNonUTXOOutput(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()

	parent := newTxWithUnspendableFirstOutput(t, 2)

	_, err := createTx(ctx, store, parent, 100)
	require.NoError(t, err)

	var (
		page0Count int
		spendsLen  int
	)

	require.NoError(t, store.pool.QueryRow(ctx,
		`SELECT page0_count, octet_length(spends) FROM packed_txs WHERE hash = $1`,
		parent.TxIDChainHash()[:]).Scan(&page0Count, &spendsLen))

	// Three outputs, one slot each, but only two of them are UTXOs.
	require.Equal(t, 2, page0Count)
	require.Equal(t, 3*slotSpendSize, spendsLen)

	outpointOnly := utxo.IgnoreFlags{SkipUTXOHashCheck: true}

	spends, err := spendTx(ctx, store, newSpendingTx(t, parent, 0), 101, outpointOnly)
	require.Error(t, err)
	require.Len(t, spends, 1)
	require.Error(t, spends[0].Err)

	// The failed spend must not have been recorded anywhere.
	require.Equal(t, make([]byte, slotSpendSize), slotSpend(t, store, parent, 0))

	var (
		spentCount int
		dah        *int64
	)

	require.NoError(t, store.pool.QueryRow(ctx,
		`SELECT spent_count, delete_at_height FROM packed_txs WHERE hash = $1`,
		parent.TxIDChainHash()[:]).Scan(&spentCount, &dah))
	require.Zero(t, spentCount)
	require.Nil(t, dah)

	// A real UTXO on the same row is still spendable outpoint-only.
	spends, err = spendTx(ctx, store, newSpendingTx(t, parent, 1), 101, outpointOnly)
	require.NoError(t, err)
	require.NoError(t, spends[0].Err)
}

// TestSpendRejectsNonUTXOOutputWithHashCheck covers the same slot on the hash-checking
// path, where the zeroed hash slot can never match a real utxo hash.
func TestSpendRejectsNonUTXOOutputWithHashCheck(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()

	parent := newTxWithUnspendableFirstOutput(t, 1)

	_, err := createTx(ctx, store, parent, 100)
	require.NoError(t, err)

	spends, err := spendTx(ctx, store, newSpendingTx(t, parent, 0), 101)
	require.Error(t, err)
	require.Error(t, spends[0].Err)
	require.Equal(t, make([]byte, slotSpendSize), slotSpend(t, store, parent, 0))
}

// TestDeleteAtHeightWithEmptyOverflowPage pins that a transaction whose overflow page holds
// no spendable output still becomes prunable. Such a page can never be completed by a
// spend, so unless it is counted as complete at creation time pages_spent can never reach
// pages_total and the row leaks forever.
func TestDeleteAtHeightWithEmptyOverflowPage(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()

	pageSize := int(store.pageSize)

	tx := bt.NewTx()
	require.NoError(t, tx.FromUTXOs(&bt.UTXO{
		TxIDHash:      tests.Tx.TxIDChainHash(),
		Vout:          0,
		LockingScript: tests.Tx.Outputs[0].LockingScript,
		Satoshis:      tests.Tx.Outputs[0].Satoshis,
	}))
	tx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x00, 0x48, 0x30, 0x45})

	// Page 0 is entirely spendable; page 1 is entirely unspendable.
	for i := 0; i < pageSize; i++ {
		require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", uint64(3000+i)))
	}

	for i := 0; i < 3; i++ {
		tx.AddOutput(&bt.Output{Satoshis: 0, LockingScript: unspendableScript()})
	}

	_, err := createTx(ctx, store, tx, 100,
		utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 100, OnLongestChain: true}))
	require.NoError(t, err)

	var pagesTotal, pagesSpent int

	require.NoError(t, store.pool.QueryRow(ctx,
		`SELECT pages_total, pages_spent FROM packed_txs WHERE hash = $1`,
		tx.TxIDChainHash()[:]).Scan(&pagesTotal, &pagesSpent))
	require.Equal(t, 1, pagesTotal)
	require.Equal(t, 1, pagesSpent, "an overflow page with no spendable output must count as complete")

	vouts := make([]uint32, 0, pageSize)
	for i := 0; i < pageSize; i++ {
		vouts = append(vouts, uint32(i)) //nolint:gosec
	}

	_, err = spendTx(ctx, store, newSpendingTx(t, tx, vouts...), 101)
	require.NoError(t, err)

	var dah *int64

	require.NoError(t, store.pool.QueryRow(ctx,
		`SELECT delete_at_height FROM packed_txs WHERE hash = $1`,
		tx.TxIDChainHash()[:]).Scan(&dah))
	require.NotNil(t, dah, "fully spent transaction must be tombstoned")
}

// TestSpendOneOutputTwiceInOneCall pins that a transaction that names one output twice is refused
// and changes nothing. Counting the output twice would make a parent with a live output prunable.
func TestSpendOneOutputTwiceInOneCall(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()

	for i, vout := range []uint32{0, store.pageSize} {
		parent := newExtendedTx(t, int(store.pageSize)+2, 880_000+uint64(i)*1000) //nolint:gosec

		_, err := createTx(ctx, store, parent, 100,
			utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 100, OnLongestChain: true}))
		require.NoError(t, err)

		_, spends, err := store.SpendAndCreate(ctx, newSpendingTx(t, parent, vout, vout), 101)
		require.ErrorIs(t, err, errors.ErrSpent)
		require.NoError(t, spends[0].Err)
		require.ErrorIs(t, spends[1].Err, errors.ErrSpent)
		require.Equal(t, make([]byte, slotSpendSize), slotSpend(t, store, parent, vout))
	}
}

// TestDeleteAtHeightIsNotBelowTheMinedFloor pins that no writer stamps a mined record below its
// highest block plus the retention. The store's height lags the block in progress, and the pruner
// goes by the stamp alone.
func TestDeleteAtHeightIsNotBelowTheMinedFloor(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()

	const minedAt = 1000

	floor := minedAt + int64(store.settings.GetUtxoStoreSpentDeleteRetention())

	setDAH := func(tx *bt.Tx, column string, value any) error {
		_, err := store.pool.Exec(ctx, `UPDATE packed_txs SET `+column+` = $2 WHERE hash = $1`, tx.TxIDChainHash()[:], value)
		return err
	}

	cases := []struct {
		name  string
		write func(tx *bt.Tx, hashes []chainhash.Hash) error
	}{
		{"the last spend", func(*bt.Tx, []chainhash.Hash) error { return nil }},
		{"SetLocked, release", func(tx *bt.Tx, hashes []chainhash.Hash) error {
			require.NoError(t, setDAH(tx, "delete_at_height", nil))
			return store.SetLocked(ctx, hashes, false)
		}},
		{"SetLocked, release of a conflicting record", func(tx *bt.Tx, hashes []chainhash.Hash) error {
			setFlags(t, store, tx, flagConflicting)
			require.NoError(t, setDAH(tx, "delete_at_height", nil))

			return store.SetLocked(ctx, hashes, false)
		}},
		{"SetConflicting", func(tx *bt.Tx, hashes []chainhash.Hash) error {
			require.NoError(t, setDAH(tx, "delete_at_height", nil))
			_, _, err := store.SetConflicting(ctx, hashes, true)

			return err
		}},
		{"SetConflicting, a lower height", func(tx *bt.Tx, hashes []chainhash.Hash) error {
			require.NoError(t, setDAH(tx, "delete_at_height", 5))
			_, _, err := store.SetConflicting(ctx, hashes, true)

			return err
		}},
		{"ProcessExpiredPreservations", func(tx *bt.Tx, _ []chainhash.Hash) error {
			require.NoError(t, setDAH(tx, "preserve_until", 10))
			return store.ProcessExpiredPreservations(ctx, 11)
		}},
		{"ProcessExpiredPreservations of a conflicting record", func(tx *bt.Tx, _ []chainhash.Hash) error {
			setFlags(t, store, tx, flagConflicting)
			require.NoError(t, setDAH(tx, "preserve_until", 10))

			return store.ProcessExpiredPreservations(ctx, 11)
		}},
	}

	for i, tc := range cases {
		for _, outputs := range []int{1, int(store.pageSize) + 1} {
			t.Run(fmt.Sprintf("%s, %d outputs", tc.name, outputs), func(t *testing.T) {
				tx := newExtendedTx(t, outputs, 890_000+uint64(i)*1000) //nolint:gosec

				_, err := createTx(ctx, store, tx, 100,
					utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 1, BlockHeight: minedAt, OnLongestChain: true}))
				require.NoError(t, err)

				all := make([]uint32, outputs)
				for v := range all {
					all[v] = uint32(v) //nolint:gosec
				}

				_, err = spendTx(ctx, store, newSpendingTx(t, tx, all...), 101)
				require.NoError(t, err)
				require.NoError(t, tc.write(tx, []chainhash.Hash{*tx.TxIDChainHash()}))

				_, dah := minedStateOf(t, store, tx)
				require.NotNil(t, dah)
				require.Equal(t, floor, *dah)
			})
		}
	}
}
