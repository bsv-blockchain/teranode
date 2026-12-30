package utxoset

import (
	"context"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

// netState is what the store holds for a workload after a write: how many coin rows each
// output of the roots and of the list has, how many spend-journal rows were written at the
// list's height, and how many transactions of the list have a mined record.
type netState struct {
	coins   map[string]int
	journal int
	mined   int
}

func coinLabel(txid *chainhash.Hash, vout uint32) string {
	return fmt.Sprintf("%s:%d", txid.String()[:12], vout)
}

// readNetState reads the store's state for the roots and transactions of a workload.
func readNetState(t *testing.T, s *Store, ctx context.Context, roots, txs []*bt.Tx, height uint32) netState {
	t.Helper()

	st := netState{coins: map[string]int{}}

	for _, tx := range append(append([]*bt.Tx{}, roots...), txs...) {
		id := tx.TxIDChainHash()

		for vout := range tx.Outputs {
			var n int
			require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM utxo WHERE ukey = $1 AND txid = $2`,
				Pack(id[:], uint32(vout)), id[:]).Scan(&n)) //nolint:gosec // test sizes

			st.coins[coinLabel(id, uint32(vout))] = n //nolint:gosec // test sizes
		}
	}

	require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM spend_journal WHERE spent_height = $1`, int32(height)).Scan(&st.journal)) //nolint:gosec // test height

	for _, tx := range txs {
		var n int
		require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM tx_mined WHERE txid = $1 AND mined_height = $2`,
			tx.TxIDChainHash()[:], int32(height)).Scan(&n)) //nolint:gosec // test height

		st.mined += n
	}

	return st
}

// expectedNetState is the net effect of applying txs below the checkpoint, from the list alone:
// every output a transaction of the list or a root has is a coin unless something in the list
// spends it, no journal row, and one mined record per transaction.
func expectedNetState(roots, txs []*bt.Tx) netState {
	spent := map[string]bool{}

	for _, tx := range txs {
		for _, in := range tx.Inputs {
			spent[coinLabel(in.PreviousTxIDChainHash(), in.PreviousTxOutIndex)] = true
		}
	}

	st := netState{coins: map[string]int{}, mined: len(txs)}

	for _, tx := range append(append([]*bt.Tx{}, roots...), txs...) {
		id := tx.TxIDChainHash()

		for vout, out := range tx.Outputs {
			k := coinLabel(id, uint32(vout)) //nolint:gosec // test sizes

			switch {
			case spent[k], out.LockingScript.IsData():
				st.coins[k] = 0
			default:
				st.coins[k] = 1
			}
		}
	}

	return st
}

func withNettedBelowChunkTxs(t *testing.T, n int) {
	t.Helper()

	old := nettedBelowChunkTxs
	nettedBelowChunkTxs = n

	t.Cleanup(func() { nettedBelowChunkTxs = old })
}

// Below the checkpoint the netted write writes the net effect of the list and nothing else:
// no coin for an output the list spends, no spend-journal row at all, and one mined record per
// transaction.
func TestNettedBelowWritesTheNetEffectAndNoJournal(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	const height = 800

	w := tests.BuildMultiWorkload(t, 0x71, 4, 5)
	w.StoreRoots(t, s, height-1)

	list := outpointOnly(w.Txs)

	results, err := s.SpendAndCreateMulti(ctx, list, height, belowCheckpointOptions(height)...)
	require.NoError(t, err)

	for i, r := range results {
		require.Equal(t, utxo.MultiTxCreated, r.Status, "tx %d: %v", i, r.Err)
	}

	require.Equal(t, expectedNetState(w.Roots, list), readNetState(t, s, ctx, w.Roots, list, height))
}

// A crash can leave any subset of the chunks committed, in any order: a child without its
// parent, a parent without its child. Repeating the whole list must then leave exactly the net
// effect: no coin the list spends comes back, no coin is written twice, nothing is missing.
func TestNettedBelowRepeatAfterAnySubsetOfChunks(t *testing.T) {
	const height = 900

	withNettedBelowChunkTxs(t, 1)

	// Each mask is the set of chunks (one transaction each, in list order) that commit before
	// the crash. The workload's first transactions are parents of the later ones, so masks
	// with only late bits set leave children without parents, and the reverse.
	masks := []uint64{0, 1, 0b1111, 1 << 7, 1<<15 | 1<<3, 0xAAAA, 0x5555, 0xFFFF}

	for _, mask := range masks {
		t.Run(fmt.Sprintf("mask %#x", mask), func(t *testing.T) {
			s, ctx := newTestStore(t)

			w := tests.BuildMultiWorkload(t, 0x72, 4, 4)
			w.StoreRoots(t, s, height-1)

			list := outpointOnly(w.Txs)

			crash := errors.NewProcessingError("injected crash")
			nettedBelowFault = func(chunk []int) error {
				for _, pos := range chunk {
					if mask&(1<<uint(pos)) == 0 { //nolint:gosec // test positions
						return crash
					}
				}

				return nil
			}

			t.Cleanup(func() { nettedBelowFault = nil })

			_, err := s.SpendAndCreateMulti(ctx, list, height, belowCheckpointOptions(height)...)
			if mask != 0xFFFF {
				require.Error(t, err)
			}

			nettedBelowFault = nil

			results, err := s.SpendAndCreateMulti(ctx, outpointOnly(w.Txs), height, belowCheckpointOptions(height)...)
			require.NoError(t, err)

			for i, r := range results {
				require.Contains(t, []utxo.SpendAndCreateMultiStatus{utxo.MultiTxCreated, utxo.MultiTxExisted}, r.Status, "tx %d: %v", i, r.Err)
			}

			require.Equal(t, expectedNetState(w.Roots, list), readNetState(t, s, ctx, w.Roots, list, height))
		})
	}
}

// A transaction with no spendable output is in the list like any other: it gets a mined record,
// its inputs are spent, and it writes no coin.
func TestNettedBelowUnspendableTransactionInTheList(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	const height = 810

	w := tests.BuildMultiWorkload(t, 0x73, 1, 2)
	w.StoreRoots(t, s, height-1)

	data := bt.NewTx()
	require.NoError(t, data.From(w.Txs[0].TxIDChainHash().String(), 0, "76a914000000000000000000000000000000000000000088ac", 1000))

	script, err := bscript.NewFromASM("OP_FALSE OP_RETURN 74657374")
	require.NoError(t, err)

	data.AddOutput(&bt.Output{Satoshis: 0, LockingScript: script})

	list := outpointOnly(append(append([]*bt.Tx{}, w.Txs...), data))

	results, err := s.SpendAndCreateMulti(ctx, list, height, belowCheckpointOptions(height)...)
	require.NoError(t, err)

	for i, r := range results {
		require.Equal(t, utxo.MultiTxCreated, r.Status, "tx %d: %v", i, r.Err)
	}

	require.Equal(t, expectedNetState(w.Roots, list), readNetState(t, s, ctx, w.Roots, list, height))
}

// A transaction that reached the store unmined before its block holds real coins and has made
// its spends. In the list it is not written again, and its child in the list spends its coin
// for real rather than netting it.
func TestNettedBelowRebroadcastTransactionStoredBeforeItsBlock(t *testing.T) {
	const height = 820

	for _, lanes := range []bool{false, true} {
		t.Run(fmt.Sprintf("lanes %t", lanes), func(t *testing.T) {
			parallelOnOwnDatabase(t)

			var (
				s       *Store
				ctx     context.Context
				options = belowCheckpointOptions(height)
			)

			if lanes {
				s, ctx, _ = newBelowStore(t, 16)
				options = belowOptions(height, 1)
			} else {
				s, ctx = newTestStore(t)
			}

			w := tests.BuildMultiWorkload(t, 0x74, 2, 2)
			w.StoreRoots(t, s, height-1)

			parent := w.Txs[0]

			// The parent arrives unmined first: identity route, its own spends journalled.
			_, _, err := s.SpendAndCreate(ctx, parent, height-1)
			require.NoError(t, err)

			list := outpointOnly(w.Txs)

			results, err := s.SpendAndCreateMulti(ctx, list, height, options...)
			require.NoError(t, err)
			require.Equal(t, utxo.MultiTxExisted, results[0].Status, "the parent was already stored")

			for i, r := range results[1:] {
				require.Equal(t, utxo.MultiTxCreated, r.Status, "tx %d: %v", i+1, r.Err)
			}

			got := readNetState(t, s, ctx, w.Roots, list, height)
			want := expectedNetState(w.Roots, list)

			require.Equal(t, want.coins, got.coins, "the parent's coins its children spend are gone, the rest live once")

			// At lanes the identity row stays the parent's one record, and no block is written for it.
			if lanes {
				requireNoMined(t, s, ctx)
				require.Equal(t, 1, rowCount(t, s, ctx, "tx_ident", parent))
				require.Zero(t, rowCount(t, s, ctx, "tx_below", parent))
			}
		})
	}
}

// A coin the list spends from outside that is not in the store is a store fault below the
// checkpoint: the write fails and the failing chunk writes nothing.
func TestNettedBelowMissingOutsideCoinFails(t *testing.T) {
	s, ctx := newTestStore(t)

	const height = 830

	withNettedBelowChunkTxs(t, 256)

	w := tests.BuildMultiWorkload(t, 0x75, 2, 2) // roots never stored

	list := outpointOnly(w.Txs)

	_, err := s.SpendAndCreateMulti(ctx, list, height, belowCheckpointOptions(height)...)
	require.Error(t, err)
	require.False(t, utxo.IsSpendAndCreateMultiRefused(err), "a store fault, not a list the caller may apply another way")

	require.Zero(t, readNetState(t, s, ctx, nil, list, height).mined, "the failing chunk wrote nothing")
}

// lockedCoins counts the coin rows of the transactions that carry the locked flag, and all coin
// rows of them.
func lockedCoins(t *testing.T, s *Store, ctx context.Context, txs []*bt.Tx) (locked, all int) {
	t.Helper()

	for _, tx := range txs {
		id := tx.TxIDChainHash()

		var l, n int
		require.NoError(t, s.pool.QueryRow(ctx,
			`SELECT count(*) FILTER (WHERE (flags & $2::smallint) <> 0), count(*) FROM utxo WHERE txid = $1`,
			id[:], FlagLocked).Scan(&l, &n))

		locked += l
		all += n
	}

	return locked, all
}

// survivors are the coins of the list that nothing in it spends: the last level's outputs.
func nettedSurvivors(w *tests.MultiWorkload, width int) []*bt.Tx {
	return w.Txs[len(w.Txs)-width:]
}

// Below the checkpoint quick validation sends a list that asks for locked creates whenever
// blockvalidation_quick_validate_skip_utxo_lock is off, its default. The write applies it: the
// coins it writes are locked and a spend of one is refused as locked, and an output the list
// spends left no coin to lock.
func TestNettedBelowLockedCreatesWriteLockedCoins(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	const (
		height = 840
		levels = 3
		width  = 4
	)

	w := tests.BuildMultiWorkload(t, 0x76, levels, width)
	w.StoreRoots(t, s, height-1)

	list := outpointOnly(w.Txs)

	results, err := s.SpendAndCreateMulti(ctx, list, height, append(belowCheckpointOptions(height), utxo.WithLocked(true))...)
	require.NoError(t, err)

	for i, r := range results {
		require.Equal(t, utxo.MultiTxCreated, r.Status, "tx %d: %v", i, r.Err)
	}

	require.Equal(t, expectedNetState(w.Roots, list), readNetState(t, s, ctx, w.Roots, list, height),
		"netting is unchanged: a netted output left no coin")

	locked, all := lockedCoins(t, s, ctx, w.Txs)
	require.Positive(t, all)
	require.Equal(t, all, locked, "every coin the write made is locked")

	spender := payFrom(t, 9, []*bt.Tx{nettedSurvivors(w, width)[0]}, []uint32{0})
	_, _, err = s.SpendAndCreate(ctx, spender, height+1)
	require.ErrorIs(t, err, errors.ErrTxLocked, "a spend of a locked coin is refused")
}

// Quick validation unlocks a block's transactions, every one of them, with SetLocked once the
// block has committed. That clears the coins the netted write made, and the transactions that
// wrote no coin are no fault.
func TestNettedBelowLockedCreatesUnlockWithSetLocked(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	const (
		height = 841
		levels = 3
		width  = 4
	)

	w := tests.BuildMultiWorkload(t, 0x77, levels, width)
	w.StoreRoots(t, s, height-1)

	_, err := s.SpendAndCreateMulti(ctx, outpointOnly(w.Txs), height, append(belowCheckpointOptions(height), utxo.WithLocked(true))...)
	require.NoError(t, err)

	hashes := make([]chainhash.Hash, len(w.Txs))
	for i, tx := range w.Txs {
		hashes[i] = *tx.TxIDChainHash()
	}

	require.NoError(t, s.SetLocked(ctx, hashes, false))

	locked, all := lockedCoins(t, s, ctx, w.Txs)
	require.Positive(t, all)
	require.Zero(t, locked, "the unlock cleared every coin")

	got, err := s.Get(ctx, w.Txs[len(w.Txs)-1].TxIDChainHash(), fields.Locked)
	require.NoError(t, err)
	require.False(t, got.Locked, "and the transaction's record reports it unlocked")

	spender := payFrom(t, 9, []*bt.Tx{nettedSurvivors(w, width)[0]}, []uint32{0})
	_, _, err = s.SpendAndCreate(ctx, spender, height+1)
	require.NoError(t, err, "the coin is spendable after the unlock")
}

// Without the locked option the coins are written unlocked, as before.
func TestNettedBelowUnlockedCreatesWriteUnlockedCoins(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	const (
		height = 842
		levels = 3
		width  = 4
	)

	w := tests.BuildMultiWorkload(t, 0x78, levels, width)
	w.StoreRoots(t, s, height-1)

	_, err := s.SpendAndCreateMulti(ctx, outpointOnly(w.Txs), height, belowCheckpointOptions(height)...)
	require.NoError(t, err)

	locked, all := lockedCoins(t, s, ctx, w.Txs)
	require.Positive(t, all)
	require.Zero(t, locked)

	spender := payFrom(t, 9, []*bt.Tx{nettedSurvivors(w, width)[0]}, []uint32{0})
	_, _, err = s.SpendAndCreate(ctx, spender, height+1)
	require.NoError(t, err)
}

// Frozen and conflicting creates below the checkpoint are not modelled by
// the netted write (create-only and spend-only never reach it), and the store says so rather than writing the list another, slower way.
func TestNettedBelowRefusesWhatItDoesNotModel(t *testing.T) {
	parallelOnOwnDatabase(t)

	for name, opt := range map[string]utxo.CreateOption{
		"frozen":      utxo.WithFrozen(true),
		"conflicting": utxo.WithConflicting(true),
	} {
		t.Run(name, func(t *testing.T) {
			s, ctx := newTestStore(t)

			const height = 843

			w := tests.BuildMultiWorkload(t, 0x79, 1, 2)
			w.StoreRoots(t, s, height-1)

			_, err := s.SpendAndCreateMulti(ctx, outpointOnly(w.Txs), height, append(belowCheckpointOptions(height), opt)...)
			require.Error(t, err)
			require.Contains(t, err.Error(), "below the checkpoint")
		})
	}
}

// A coinbase never goes through the list: it keeps the create path that refuses the historic
// duplicate coinbases.
func TestNettedBelowRefusesACoinbase(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	const height = 850

	cb := bt.NewTx()
	require.NoError(t, cb.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0))
	cb.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, 0x52, 0x03, 0x00})

	script, err := bscript.NewFromHexString("76a914000000000000000000000000000000000000000088ac")
	require.NoError(t, err)

	cb.AddOutput(&bt.Output{Satoshis: 5000000000, LockingScript: script})

	_, err = s.SpendAndCreateMulti(ctx, []*bt.Tx{cb}, height, belowCheckpointOptions(height)...)
	require.Error(t, err)
	require.Contains(t, err.Error(), "coinbase")
}

// Each transaction's mined record carries the subtree index it sits in, from WithSubtreeIdxs,
// however the list is cut into chunks.
func TestNettedBelowKeepsEachSubtreeIdx(t *testing.T) {
	s, ctx := newTestStore(t)

	const height = 860

	withNettedBelowChunkTxs(t, 3)

	w := tests.BuildMultiWorkload(t, 0x77, 3, 3)
	w.StoreRoots(t, s, height-1)

	list := outpointOnly(w.Txs)

	idxs := make([]int, len(list))
	for i := range idxs {
		idxs[i] = 5 + i
	}

	_, err := s.SpendAndCreateMulti(ctx, list, height, append(belowCheckpointOptions(height), utxo.WithSubtreeIdxs(idxs))...)
	require.NoError(t, err)

	for i, tx := range list {
		var idx int32
		require.NoError(t, s.pool.QueryRow(ctx, `SELECT subtree_idx FROM tx_mined WHERE txid = $1 AND mined_height = $2`,
			tx.TxIDChainHash()[:], int32(height)).Scan(&idx))
		require.Equal(t, int32(idxs[i]), idx, "tx %d", i) //nolint:gosec // test sizes
	}
}

// A chunk can hold transactions that already exist and transactions that are new: a repeat whose
// chunks are cut differently from the first attempt's. Only the new transactions' coins are
// written, and nothing else is.
func TestNettedBelowRepeatWithChunksMixingNewAndExisting(t *testing.T) {
	s, ctx := newTestStore(t)

	const height = 960

	w := tests.BuildMultiWorkload(t, 0x7b, 4, 4)
	w.StoreRoots(t, s, height-1)

	list := outpointOnly(w.Txs)

	// First attempt: one transaction per chunk, one chunk at a time, and the crash comes at the
	// second chunk, so exactly the first transaction is written. Its output 1 is spent by no
	// transaction of the list, so on the repeat it is an existing transaction with a coin.
	withNettedBelowChunkTxs(t, 1)

	workers := s.settings.UtxoStore.NettedBelowWorkers
	s.settings.UtxoStore.NettedBelowWorkers = 1

	t.Cleanup(func() { s.settings.UtxoStore.NettedBelowWorkers = workers })

	crash := errors.NewProcessingError("injected crash")
	nettedBelowFault = func(chunk []int) error {
		if chunk[0] >= 1 {
			return crash
		}

		return nil
	}

	t.Cleanup(func() { nettedBelowFault = nil })

	_, err := s.SpendAndCreateMulti(ctx, list, height, belowCheckpointOptions(height)...)
	require.Error(t, err)

	var mined int
	require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM tx_mined WHERE mined_height = $1`, int32(height)).Scan(&mined))
	require.Equal(t, 1, mined, "exactly the first transaction was written before the crash")

	// Repeat with the whole list in one chunk, so the chunk mixes existing and new.
	nettedBelowFault = nil
	nettedBelowChunkTxs = len(list)

	results, err := s.SpendAndCreateMulti(ctx, outpointOnly(w.Txs), height, belowCheckpointOptions(height)...)
	require.NoError(t, err)

	for i, r := range results {
		require.Contains(t, []utxo.SpendAndCreateMultiStatus{utxo.MultiTxCreated, utxo.MultiTxExisted}, r.Status, "tx %d: %v", i, r.Err)
	}

	require.Equal(t, expectedNetState(w.Roots, list), readNetState(t, s, ctx, w.Roots, list, height))
}

// belowSource gives consecutive positions of one lane.
type belowSource struct {
	lane uint8
	n    atomic.Uint64
}

func (b *belowSource) Next(context.Context) (uint64, error) {
	return lane.Pack(b.lane, b.n.Add(1)), nil
}

// newBelowStore is a store at utxostore_laneMigration lanes, opened as a node opens it, with a
// position source on lane 5 and tx_below partitions of width positions.
func newBelowStore(t *testing.T, width uint64, tune ...func(*settings.Settings)) (*Store, context.Context, *belowSource) {
	t.Helper()

	shadow, ctx := newTestStoreWith(t, func(ts *settings.Settings) {
		ts.UtxoStore.LaneMigration = settings.LaneMigrationShadow

		for _, set := range tune {
			set(ts)
		}
	})
	require.NoError(t, shadow.PrepareLaneSchema(ctx))

	ts := *shadow.settings
	ts.UtxoStore.LaneMigration = settings.LaneMigrationLanes

	u, err := url.Parse(storeDSN(t, shadow))
	require.NoError(t, err)

	s, err := New(ctx, ulogger.TestLogger{}, &ts, u)
	require.NoError(t, err)
	closeOnCleanup(t, s)
	rememberDSN(t, s, storeDSN(t, shadow))

	s.belowWidth = width

	source := &belowSource{lane: 5}
	s.SetLanePositionSource(source)

	return s, ctx, source
}

// belowOptions is belowCheckpointOptions with the mark of one attempt at the block at height.
func belowOptions(height uint32, token byte) []utxo.CreateOption {
	return append(belowCheckpointOptions(height),
		utxo.WithBlockAttempt(chainhash.HashH([]byte(fmt.Sprintf("block %d", height))), [16]byte{token}))
}

// belowRecords is the lane positions of the tx_below rows of each of txs.
func belowRecords(t *testing.T, s *Store, ctx context.Context, txs []*bt.Tx) [][]uint64 {
	t.Helper()

	records := make([][]uint64, len(txs))

	for i, tx := range txs {
		rows, err := s.pool.Query(ctx, `SELECT lane_position FROM tx_below WHERE txid = $1`, tx.TxIDChainHash()[:])
		require.NoError(t, err)

		positions, err := pgx.CollectRows(rows, pgx.RowTo[int64])
		require.NoError(t, err)

		for _, p := range positions {
			records[i] = append(records[i], lane.FromSigned(p))
		}
	}

	return records
}

// requireNetBelow asserts the net effect of txs at lanes: the coins expectedNetState gives, one
// tx_below row per transaction, no tx_mined row, and no coin with a block or without its
// transaction's lane position.
func requireNetBelow(t *testing.T, s *Store, ctx context.Context, roots, txs []*bt.Tx, height uint32) [][]uint64 {
	t.Helper()

	require.Equal(t, expectedNetState(roots, txs).coins, readNetState(t, s, ctx, roots, txs, height).coins)

	records := belowRecords(t, s, ctx, txs)

	for i, tx := range txs {
		require.Len(t, records[i], 1, "tx %d", i)

		var wrong int
		require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM utxo
			 WHERE txid = $1 AND (mined_height <> 0 OR block_id <> 0 OR lane_position IS DISTINCT FROM $2)`,
			tx.TxIDChainHash()[:], lane.ToSigned(records[i][0])).Scan(&wrong))
		require.Zero(t, wrong, "coins of tx %d", i)
	}

	var mined int
	require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM tx_mined`).Scan(&mined))
	require.Zero(t, mined, "tx_mined rows")

	return records
}

// A retry under a new token writes only what the earlier attempt did not: each transaction keeps
// the one tx_below row and the position it was first written with, and no spent output returns.
func TestBelowRetryWritesOnlyWhatIsMissing(t *testing.T) {
	const height = 900

	withNettedBelowChunkTxs(t, 1)

	// Each mask is the set of chunks (one transaction each, in list order) that may commit.
	for _, mask := range []uint64{0, 1, 0b1111, 1 << 7, 0x5555, 0xFFFF} {
		t.Run(fmt.Sprintf("mask %#x", mask), func(t *testing.T) {
			s, ctx, _ := newBelowStore(t, 16)

			w := tests.BuildMultiWorkload(t, 0x74, 4, 4)
			w.StoreRoots(t, s, height-1)

			nettedBelowFault = func(chunk []int) error {
				if mask&(1<<uint(chunk[0])) == 0 { //nolint:gosec // test positions
					return errors.NewProcessingError("injected crash")
				}

				return nil
			}

			t.Cleanup(func() { nettedBelowFault = nil })

			_, err := s.SpendAndCreateMulti(ctx, outpointOnly(w.Txs), height, belowOptions(height, 1)...)
			if mask != 0xFFFF {
				require.Error(t, err)
			}

			nettedBelowFault = nil
			list := outpointOnly(w.Txs)
			first := belowRecords(t, s, ctx, list)

			results, err := s.SpendAndCreateMulti(ctx, list, height, belowOptions(height, 2)...)
			require.NoError(t, err)

			after := requireNetBelow(t, s, ctx, w.Roots, list, height)

			for i, r := range results {
				if len(first[i]) == 0 {
					require.Equal(t, utxo.MultiTxCreated, r.Status, "tx %d: %v", i, r.Err)
					continue
				}

				require.Equal(t, utxo.MultiTxExisted, r.Status, "tx %d: %v", i, r.Err)
				require.Equal(t, first[i], after[i], "tx %d keeps its first position", i)
				require.NotNil(t, r.Meta, "tx %d", i)
				require.Equal(t, first[i][0], r.Meta.LanePosition, "tx %d reports its first position", i)
			}
		})
	}
}

// An attempt held while another writes the whole list writes nothing twice, the chained transaction
// included, and answers that the other's records exist. Two processes write one block in a restart.
func TestBelowAttemptOvertakenByAnotherWritesNothingTwice(t *testing.T) {
	const height = 900

	for _, tc := range []struct {
		name string
		// chunkTxs is the transactions per chunk, 0 for the default, and held the list position
		// whose chunk the first attempt waits to start. first is what that attempt then answers.
		chunkTxs, held int
		first          []utxo.SpendAndCreateMultiStatus
	}{
		{name: "held before any chunk", first: []utxo.SpendAndCreateMultiStatus{utxo.MultiTxExisted, utxo.MultiTxExisted}},
		{name: "held before the chained transaction's chunk", chunkTxs: 1, held: 1,
			first: []utxo.SpendAndCreateMultiStatus{utxo.MultiTxCreated, utxo.MultiTxExisted}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withNettedBelowChunkTxs(t, tc.chunkTxs)

			s, ctx, _ := newBelowStore(t, 16, func(ts *settings.Settings) { ts.UtxoStore.SkipTxBodyBelowCheckpoint = true })

			root := mkTx(t, 1, 50_000)
			_, err := s.Create(ctx, root, height-1)
			require.NoError(t, err)

			parent := childOf(t, root, 0)
			parent.AddOutput(&bt.Output{Satoshis: 1, LockingScript: parent.Outputs[0].LockingScript})
			// Every input of chained is an output of the list.
			txs := []*bt.Tx{parent, childOf(t, parent, 0)}

			var arrived atomic.Bool

			held, release := make(chan struct{}), make(chan struct{})
			releaseOnce := sync.OnceFunc(func() { close(release) })
			t.Cleanup(releaseOnce)

			nettedBelowHold = func(chunk []int) {
				if slices.Contains(chunk, tc.held) && arrived.CompareAndSwap(false, true) {
					close(held)
					<-release
				}
			}

			t.Cleanup(func() { nettedBelowHold = nil })

			type outcome struct {
				results []utxo.SpendAndCreateMultiResult
				err     error
			}

			done := make(chan outcome, 1)

			go func() {
				results, err := s.SpendAndCreateMulti(ctx, outpointOnly(txs), height, belowOptions(height, 1)...)
				done <- outcome{results, err}
			}()

			<-held

			// The chunks before the held one commit first.
			require.Eventually(t, func() bool {
				for i := range tc.held {
					if len(belowRecords(t, s, ctx, txs)[i]) != 1 {
						return false
					}
				}

				return true
			}, 30*time.Second, 10*time.Millisecond)

			second, err := s.SpendAndCreateMulti(ctx, outpointOnly(txs), height, belowOptions(height, 2)...)
			require.NoError(t, err)

			releaseOnce()

			first := <-done
			require.NoError(t, first.err)

			records := requireNetBelow(t, s, ctx, []*bt.Tx{root}, txs, height)

			for i, r := range first.results {
				require.Equal(t, tc.first[i], r.Status, "tx %d: %v", i, r.Err)

				if r.Status == utxo.MultiTxExisted {
					require.Equal(t, utxo.MultiTxCreated, second[i].Status, "tx %d was written by the second attempt", i)
					require.NotNil(t, r.Meta, "tx %d", i)
					require.Equal(t, records[i][0], r.Meta.LanePosition, "tx %d reports the position on record", i)
				}
			}
		})
	}
}

// A list under the token already on record writes without looking, so a caller must take a new
// token for each attempt. A repeat under the old one writes a transaction whose inputs are all in
// the list again, and only a stored body's primary key stops it.
func TestBelowRepeatWithTheSameTokenWritesAgain(t *testing.T) {
	const height = 900

	withNettedBelowChunkTxs(t, 1)

	for _, tc := range []struct {
		name     string
		skipBody bool
		rows     int
		want     string
	}{
		{name: "bodies skipped below the checkpoint", skipBody: true, rows: 2, want: "not a spendable coin"},
		{name: "bodies stored", rows: 1, want: "tx_body"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx, _ := newBelowStore(t, 16, func(ts *settings.Settings) { ts.UtxoStore.SkipTxBodyBelowCheckpoint = tc.skipBody })

			w := tests.BuildMultiWorkload(t, 0x75, 2, 1)
			w.StoreRoots(t, s, height-1)

			_, err := s.SpendAndCreateMulti(ctx, outpointOnly(w.Txs), height, belowOptions(height, 1)...)
			require.NoError(t, err)

			// Holding the parent's lock keeps its chunk waiting while the child's runs to its end.
			held, err := s.pool.Begin(ctx)
			require.NoError(t, err)

			defer func() { _ = held.Rollback(ctx) }()

			require.NoError(t, s.lockTxids(ctx, held, [][]byte{w.Txs[0].TxIDChainHash()[:]}))

			childDone := make(chan struct{})

			nettedBelowFault = func(chunk []int) error {
				if chunk[0] == 1 {
					defer close(childDone)
				}

				return nil
			}

			t.Cleanup(func() { nettedBelowFault = nil })

			done := make(chan error, 1)

			go func() {
				_, err := s.SpendAndCreateMulti(ctx, outpointOnly(w.Txs), height, belowOptions(height, 1)...)
				done <- err
			}()

			// The child's chunk either reaches its commit or fails before it, ending the list.
			select {
			case <-childDone:
				require.Eventually(t, func() bool { return len(belowRecords(t, s, ctx, w.Txs)[1]) == tc.rows }, 30*time.Second, 10*time.Millisecond)
				require.NoError(t, held.Rollback(ctx))
				err = <-done
			case err = <-done:
			}

			require.ErrorContains(t, err, tc.want)

			records := belowRecords(t, s, ctx, w.Txs)
			require.Len(t, records[0], 1, "the parent's repeat rolled back on its missing input")
			require.Len(t, records[1], tc.rows)
			require.Equal(t, tc.rows, readNetState(t, s, ctx, w.Roots, w.Txs, height).coins[coinLabel(w.Txs[1].TxIDChainHash(), 0)])
		})
	}
}

func TestBelowRefusals(t *testing.T) {
	const height = 900

	for _, tc := range []struct {
		name    string
		plant   string
		options []utxo.CreateOption
		source  bool
		want    string
	}{
		{name: "a block at the refused height", plant: `UPDATE tx_below_state SET refused_height = 900`,
			options: belowOptions(height, 1), source: true, want: "have been dropped"},
		{name: "a block below the refused height", plant: `UPDATE tx_below_state SET refused_height = 901`,
			options: belowOptions(height, 1), source: true, want: "have been dropped"},
		{name: "a write into a dropped partition", plant: `INSERT INTO tx_below_lane (lane, dropped) VALUES (5, 1000)`,
			options: belowOptions(height, 1), source: true, want: "lane 5 has dropped every position below 1000"},
		{name: "a list without a mark", options: belowCheckpointOptions(height), source: true, want: "needs utxo.WithBlockAttempt"},
		{name: "a list without positions", options: belowOptions(height, 1), want: "needs a lane position"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx, _ := newBelowStore(t, 16)

			w := tests.BuildMultiWorkload(t, 0x76, 2, 2)
			w.StoreRoots(t, s, height-1)

			if tc.plant != "" {
				_, err := s.pool.Exec(ctx, tc.plant)
				require.NoError(t, err)
			}

			if !tc.source {
				s.SetLanePositionSource(nil)
			}

			before := readNetState(t, s, ctx, w.Roots, w.Txs, height)

			_, err := s.SpendAndCreateMulti(ctx, outpointOnly(w.Txs), height, tc.options...)
			require.ErrorContains(t, err, tc.want)
			require.ErrorIs(t, err, errors.ErrProcessing)

			require.Equal(t, before, readNetState(t, s, ctx, w.Roots, w.Txs, height))

			for i, records := range belowRecords(t, s, ctx, w.Txs) {
				require.Empty(t, records, "tx %d", i)
			}
		})
	}
}

// Lanes 128 to 255 are negative positions, and a lane's last partition ends at its last position.
func TestBelowPartitionsOfEveryLane(t *testing.T) {
	const height = 900

	for _, tc := range []struct {
		lane uint8
		from uint64
		part uint64
	}{
		{lane: 0, from: 0, part: 0},
		{lane: 127, from: 0, part: 0},
		{lane: 128, from: 0, part: 0},
		{lane: 255, from: 0, part: 0},
		{lane: 127, from: lane.MaxPosition - 100, part: lane.MaxPosition / 1024},
		{lane: 255, from: lane.MaxPosition - 100, part: lane.MaxPosition / 1024},
	} {
		t.Run(fmt.Sprintf("lane %d from %d", tc.lane, tc.from), func(t *testing.T) {
			s, ctx, source := newBelowStore(t, 1024)

			w := tests.BuildMultiWorkload(t, 0x77, 1, 2)
			w.StoreRoots(t, s, height-1)

			source.lane = tc.lane
			source.n.Store(tc.from)

			_, err := s.SpendAndCreateMulti(ctx, outpointOnly(w.Txs), height, belowOptions(height, 1)...)
			require.NoError(t, err)

			records := requireNetBelow(t, s, ctx, w.Roots, w.Txs, height)
			require.Equal(t, lane.Pack(tc.lane, tc.from+1), records[0][0])

			var in string
			require.NoError(t, s.pool.QueryRow(ctx, `SELECT tableoid::regclass::text FROM tx_below WHERE txid = $1`,
				w.Txs[0].TxIDChainHash()[:]).Scan(&in))
			require.Equal(t, fmt.Sprintf("tx_below_l%d_p%d", tc.lane, tc.part), in)
		})
	}
}

// At lanes SetLocked updates tx_below in place of tx_mined, and a closed partition refuses it with
// an error the caller can retry.
func TestBelowSetLocked(t *testing.T) {
	const height = 900

	s, ctx, _ := newBelowStore(t, 4)

	w := tests.BuildMultiWorkload(t, 0x7a, 3, 4)
	w.StoreRoots(t, s, height-1)

	_, err := s.SpendAndCreateMulti(ctx, outpointOnly(w.Txs), height, append(belowOptions(height, 1), utxo.WithLocked(true))...)
	require.NoError(t, err)

	lockedRows := func() (n int) {
		require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM tx_below WHERE flags & $1::smallint <> 0`, FlagLocked).Scan(&n))
		return n
	}

	hashes := make([]chainhash.Hash, len(w.Txs))
	for i, tx := range w.Txs {
		hashes[i] = *tx.TxIDChainHash()
	}

	require.Equal(t, len(w.Txs), lockedRows())

	var partition string
	require.NoError(t, s.pool.QueryRow(ctx, `SELECT tableoid::regclass::text FROM tx_below WHERE txid = $1`, hashes[0][:]).Scan(&partition))

	_, err = s.pool.Exec(ctx, fmt.Sprintf(`ALTER TABLE %[1]s ADD CONSTRAINT %[1]s_closed CHECK (false) NOT VALID`, partition))
	require.NoError(t, err)

	err = s.SetLocked(ctx, hashes, false)
	require.Error(t, err)
	require.True(t, errors.IsRetryableError(err), "%v", err)
	require.Equal(t, len(w.Txs), lockedRows(), "a refused unlock changes no record")

	_, err = s.pool.Exec(ctx, fmt.Sprintf(`ALTER TABLE %[1]s DROP CONSTRAINT %[1]s_closed`, partition))
	require.NoError(t, err)

	require.NoError(t, s.SetLocked(ctx, hashes, false))
	require.Zero(t, lockedRows())

	locked, all := lockedCoins(t, s, ctx, w.Txs)
	require.Positive(t, all)
	require.Zero(t, locked)

	require.NoError(t, s.SetLocked(ctx, hashes, true))
	require.Equal(t, len(w.Txs), lockedRows())

	t.Cleanup(func() { closedPartitionHook = nil })

	closed := func(add bool) {
		ddl := `ALTER TABLE %[1]s DROP CONSTRAINT %[1]s_closed`
		if add {
			ddl = `ALTER TABLE %[1]s ADD CONSTRAINT %[1]s_closed CHECK (false) NOT VALID`
		}

		_, err := s.pool.Exec(ctx, fmt.Sprintf(ddl, partition))
		require.NoError(t, err)
	}

	// Closed for good: each call runs its transaction again a bounded number of times.
	closed(true)

	runs := 0
	closedPartitionHook = func() { runs++ }

	for range 2 {
		err = s.SetLocked(ctx, hashes, false)
		require.ErrorIs(t, err, errors.ErrStorageError)
		require.ErrorContains(t, err, "SQLSTATE 23514")
	}

	require.Equal(t, 2*closedPartitionRetries, runs)
	require.Equal(t, len(w.Txs), lockedRows())

	// Reopened between two runs: the call succeeds.
	runs = 0
	closedPartitionHook = func() {
		if runs++; runs == 2 {
			closed(false)
		}
	}

	require.NoError(t, s.SetLocked(ctx, hashes, false))
	require.Equal(t, 2, runs)
	require.Zero(t, lockedRows())
}

// The lookup reaches tx_below by its primary key in every partition, on partitions with rows.
func TestBelowLookupProbesByKey(t *testing.T) {
	const (
		width = uint64(1 << 20)
		rows  = 40_000
	)

	s, ctx, _ := newBelowStore(t, width)

	require.NoError(t, s.ensureBelowPartitions(ctx, []uint64{lane.Pack(5, 1), lane.Pack(5, width+1)}))
	populateBelow(t, s, ctx, rows, width)

	_, err := s.pool.Exec(ctx, "ANALYZE")
	require.NoError(t, err)

	conn, err := s.pool.Acquire(ctx)
	require.NoError(t, err)

	defer conn.Release()

	// The generic plan the pool's connections make, which is the one the chunks run.
	root, raw := explainGeneric(t, ctx, conn, pinnedStatement{name: "belowHeldSQL", sql: belowHeldSQL})
	probed := map[string]bool{}

	walkPinPlan(root, func(n pinNode) {
		require.NotContains(t, []string{"Hash Join", "Merge Join"}, n.NodeType, raw)

		if strings.HasPrefix(n.RelationName, "tx_below") {
			require.Contains(t, []string{"Index Scan", "Index Only Scan"}, n.NodeType, raw)
			require.Contains(t, n.IndexCond, "txid", raw)
			probed[n.RelationName] = true
		}
	})

	require.Equal(t, map[string]bool{"tx_below_l5_p0": true, "tx_below_l5_p1": true}, probed)
}

// The mark and the lookup ride in statements the netted write already runs, so a list at lanes
// takes as many round trips as one below lanes, and a repeated list no more.
func TestBelowAddsNoStatementToAList(t *testing.T) {
	const height = 800

	withNettedBelowChunkTxs(t, 4)

	count := func(at settings.LaneMigration) (first, repeat int) {
		shadow, ctx := newLaneStore(t)
		require.NoError(t, shadow.PrepareLaneSchema(ctx))

		ts := *shadow.settings
		ts.UtxoStore.LaneMigration = at
		ts.UtxoStore.NettedBelowWorkers = 1

		u, err := url.Parse(storeDSN(t, shadow))
		require.NoError(t, err)

		tracer := &stmtTracer{}
		poolTracer = tracer
		s, err := New(ctx, ulogger.TestLogger{}, &ts, u)
		poolTracer = nil

		require.NoError(t, err)
		closeOnCleanup(t, s)
		s.SetLanePositionSource(&belowSource{lane: 5})

		warm := tests.BuildMultiWorkload(t, 0x78, 3, 4)
		warm.StoreRoots(t, s, height-1)
		w := tests.BuildMultiWorkload(t, 0x79, 3, 4)
		w.StoreRoots(t, s, height-1)

		statements := func(txs []*bt.Tx, token byte) int {
			tracer.begin()
			_, err := s.SpendAndCreateMulti(ctx, outpointOnly(txs), height, belowOptions(height, token)...)
			snap := tracer.end()
			require.NoError(t, err)
			t.Logf("%s: %d statements %v", at, snap.statements, snap.count)

			return snap.statements
		}

		statements(warm.Txs, 1)

		return statements(w.Txs, 1), statements(w.Txs, 2)
	}

	firstShadow, repeatShadow := count(settings.LaneMigrationShadow)
	firstLanes, repeatLanes := count(settings.LaneMigrationLanes)

	require.Equal(t, firstShadow, firstLanes, "a first attempt")
	require.LessOrEqual(t, repeatLanes, repeatShadow, "a repeated list")
}
