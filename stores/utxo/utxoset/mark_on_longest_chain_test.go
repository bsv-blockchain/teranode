package utxoset

import (
	"bytes"
	"context"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// TestMarkOnLongestChainClearsTheMempoolMarker is the repair block assembly runs at startup.
//
// It finds transactions that have main-chain containment while still marked as waiting to be
// mined, and this call is how it fixes them. Until it existed the node could not start
// at all once any such transaction was in the store.
func TestMarkOnLongestChainClearsTheMempoolMarker(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	txs := mkStoredTxs(t, s, 700_000, 1_000, 4)

	// Stored but not named, so a statement matching on the partition key alone would be caught.
	bystander := mkStoredTxs(t, s, 700_000, 8_000, 1)[0]

	hs := make([]chainhash.Hash, 0, len(txs))
	for _, h := range txHashes(txs) {
		hs = append(hs, *h)
	}

	require.NoError(t, s.MarkTransactionsOnLongestChain(ctx, hs, true))

	for _, tx := range txs {
		h := tx.TxIDChainHash()
		require.Nil(t, readIdent(t, s, ctx, h[:]).offChainSince,
			"a transaction on the longest chain is no longer waiting to be mined")
	}

	bh := bystander.TxIDChainHash()
	require.NotNil(t, readIdent(t, s, ctx, bh[:]).offChainSince,
		"a transaction the call did not name must keep its marker")
}

// TestMarkOffLongestChainGivesAFreshClock is the reverse, and it pins the same rule the
// un-mine path follows: the clock comes from the CURRENT tip, not from the height the
// transaction was created at.
func TestMarkOffLongestChainGivesAFreshClock(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	txs := mkStoredTxs(t, s, 100, 1_000, 3)

	hs := make([]chainhash.Hash, 0, len(txs))
	for _, h := range txHashes(txs) {
		hs = append(hs, *h)
	}

	require.NoError(t, s.MarkTransactionsOnLongestChain(ctx, hs, true))
	require.NoError(t, s.SetBlockHeight(5_000))
	require.NoError(t, s.MarkTransactionsOnLongestChain(ctx, hs, false))

	for _, tx := range txs {
		h := tx.TxIDChainHash()

		r := readIdent(t, s, ctx, h[:])
		require.NotNil(t, r.offChainSince, "off the longest chain means waiting again")
		require.Equal(t, int32(5_000), *r.offChainSince,
			"with a clock from the current tip, not from created_height")
	}
}

// TestMarkOnLongestChainSkipsATransactionItDoesNotHold. Marking on the longest chain skips a
// hash the store does not hold, as the sql and aerospike stores do since PR 1934: a mined
// transaction has no marker to clear, and block assembly makes this call after its reorg is
// committed, so an error cancels nothing. Marking off still reports it, because block assembly
// would put that transaction back with no record behind it.
func TestMarkOnLongestChainSkipsATransactionItDoesNotHold(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	known := mkStoredTxs(t, s, 700_000, 1_000, 1)[0]
	missing := mkTx(t, 1, 9_999)
	kh := known.TxIDChainHash()

	require.NoError(t, s.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*kh}, false))
	require.NotNil(t, readIdent(t, s, ctx, kh[:]).offChainSince, "off the longest chain first")

	require.NoError(t, s.MarkTransactionsOnLongestChain(ctx,
		[]chainhash.Hash{*missing.TxIDChainHash(), *kh}, true),
		"a hash the store does not hold is skipped on mark-on")

	// The transactions it DOES hold are still marked.
	require.Nil(t, readIdent(t, s, ctx, kh[:]).offChainSince)

	err := s.MarkTransactionsOnLongestChain(ctx,
		[]chainhash.Hash{*missing.TxIDChainHash(), *kh}, false)
	require.True(t, errors.Is(err, errors.ErrTxNotFound), "mark-off still reports it: %v", err)
	require.Contains(t, err.Error(), missing.TxIDChainHash().String())
}

// TestMarkOnLongestChainOnAnEmptyListIsANoOp, which is how block assembly calls it on the
// ordinary path where nothing needs repairing.
func TestMarkOnLongestChainOnAnEmptyListIsANoOp(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	require.NoError(t, s.MarkTransactionsOnLongestChain(ctx, nil, true))
	require.NoError(t, errors.Join())
}

// TestMarkOffLongestChainSetsTheMarkerAndLeavesContainmentAlone: the mark call with false
// carries no block, so it cannot say which containment row to doubt, and it does not try. It
// writes the marker and nothing else; the rows recording which blocks contain the transaction
// stay, because a chain switch cannot make "block 42 contains this transaction" false.
func TestMarkOffLongestChainSetsTheMarkerAndLeavesContainmentAlone(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)
	require.NoError(t, s.SetBlockHeight(700_150))

	tx := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, tx, 700_099)
	require.NoError(t, err)
	_, err = s.SetMinedMulti(ctx, hashes(tx), utxo.MinedBlockInfo{BlockID: 42, BlockHeight: 700_100, OnLongestChain: true})
	require.NoError(t, err)

	require.NoError(t, s.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*tx.TxIDChainHash()}, false))

	require.True(t, identExists(t, s, ctx, tx))
	require.Equal(t, 1, minedRows(t, s, ctx, tx), "containment is not a mark-off's business")

	got, err := s.Get(ctx, tx.TxIDChainHash())
	require.NoError(t, err)
	require.Equal(t, []uint32{42}, got.BlockIDs, "the block that contains it is still reported")
	require.Equal(t, uint32(700_150), got.UnminedSince)

	h, b := utxoFacts(t, s, ctx, tx)
	require.Equal(t, int32(0), h, "and no UTXO is touched")
	require.Equal(t, int32(0), b)
}

// TestMarkOnLongestChainOnlyClearsTheMarker: the mark call with true writes one nullable
// integer, whether the transaction is in one block or two. Nothing moves between tables any
// more, so there is no single-block special case.
func TestMarkOnLongestChainOnlyClearsTheMarker(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	one := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, one, 700_099)
	require.NoError(t, err)
	_, err = s.SetMinedMulti(ctx, hashes(one), utxo.MinedBlockInfo{BlockID: 42, BlockHeight: 700_100})
	require.NoError(t, err)

	require.NoError(t, s.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*one.TxIDChainHash()}, true))
	require.True(t, identExists(t, s, ctx, one), "the identity row stays until the stamp")
	require.Nil(t, markerOf(t, s, ctx, one))
	require.Equal(t, 1, minedRows(t, s, ctx, one))

	two := mkTx(t, 1, 6_000)
	_, err = s.Create(ctx, two, 700_099)
	require.NoError(t, err)
	_, err = s.SetMinedMulti(ctx, hashes(two), utxo.MinedBlockInfo{BlockID: 42, BlockHeight: 700_100})
	require.NoError(t, err)
	_, err = s.SetMinedMulti(ctx, hashes(two), utxo.MinedBlockInfo{BlockID: 44, BlockHeight: 700_101})
	require.NoError(t, err)

	require.NoError(t, s.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*two.TxIDChainHash()}, true))
	require.True(t, identExists(t, s, ctx, two))
	require.Nil(t, markerOf(t, s, ctx, two))
	require.Equal(t, 2, minedRows(t, s, ctx, two), "both rows stay; the call does not choose between them")
}

// TestMarkOnLongestChainCountsAContainedTransactionWithNoIdentityRowAsReached. A block-path
// transaction has containment and no identity row, and it is already in the state mark-on asks
// for, so the call must count it as reached rather than report it missing. Without this block
// assembly's startup repair could not be re-run after an interrupted one.
func TestMarkOnLongestChainCountsAContainedTransactionWithNoIdentityRowAsReached(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	tx := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, tx, 700_100, utxo.WithMinedBlockInfo(
		utxo.MinedBlockInfo{BlockID: 42, BlockHeight: 700_100, OnLongestChain: true}))
	require.NoError(t, err)
	require.False(t, identExists(t, s, ctx, tx))

	require.NoError(t, s.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*tx.TxIDChainHash()}, true))
	require.NoError(t, s.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*tx.TxIDChainHash()}, true),
		"and again, because the repair is re-run after an interrupted start")
}

// TestMarkOffLongestChainReportsAndCountsAContainedTransactionWithNoIdentityRow. A transaction
// with containment and no identity row was created through the block path at or below the
// checkpoint, is a coinbase, was seeded or has been stamped, and no reorg the node admits should
// mark any of them off. Mark-off has no row to write the marker on, so it reports the hash as
// not found, as it always has, and every non-coinbase one moves the guard counter, which the
// soak requires to stay at zero.
func TestMarkOffLongestChainReportsAndCountsAContainedTransactionWithNoIdentityRow(t *testing.T) {
	s, ctx := newTestStore(t)
	require.NoError(t, s.SetBlockHeight(700_150))

	tx := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, tx, 700_100, utxo.WithMinedBlockInfo(
		utxo.MinedBlockInfo{BlockID: 42, BlockHeight: 700_100, OnLongestChain: true}))
	require.NoError(t, err)

	// A real coinbase: the store reads the coinbase bit off the transaction itself.
	coinbase := mkCoinbase(t, 6_000)
	_, err = s.Create(ctx, coinbase, 700_100, utxo.WithMinedBlockInfo(
		utxo.MinedBlockInfo{BlockID: 42, BlockHeight: 700_100, OnLongestChain: true}))
	require.NoError(t, err)

	before := testutil.ToFloat64(noIdentityReached.WithLabelValues("mark_off"))

	err = s.MarkTransactionsOnLongestChain(ctx,
		[]chainhash.Hash{*tx.TxIDChainHash(), *coinbase.TxIDChainHash()}, false)
	require.True(t, errors.Is(err, errors.ErrTxNotFound), "no identity row to mark: %v", err)

	require.Equal(t, before+1, testutil.ToFloat64(noIdentityReached.WithLabelValues("mark_off")),
		"the ordinary transaction is counted, the coinbase is not")
	require.Equal(t, 1, minedRows(t, s, ctx, tx), "and containment is untouched either way")
}

// BenchmarkMarkOnLongestChain is a reorg-sized mark: 10,000 unmined transactions, none locked, put
// on the longest chain, with the running cap off (the marker only) and running (marker and locks).
func BenchmarkMarkOnLongestChain(b *testing.B) {
	s, ctx := benchStore(b)

	hashes := make([]chainhash.Hash, 10_000)

	for i := range hashes {
		tx := benchTx(2)
		_, err := s.Create(ctx, tx, 700_100)
		require.NoError(b, err)

		hashes[i] = *tx.TxIDChainHash()
	}

	for _, c := range []struct {
		name      string
		migration settings.LaneMigration
	}{
		{"cap off", settings.LaneMigrationOff},
		{"cap runs", settings.LaneMigrationShadow},
	} {
		b.Run(c.name, func(b *testing.B) {
			prev := s.settings.UtxoStore.LaneMigration
			s.settings.UtxoStore.LaneMigration = c.migration

			b.Cleanup(func() { s.settings.UtxoStore.LaneMigration = prev })

			for range b.N {
				b.StopTimer()
				require.NoError(b, s.MarkTransactionsOnLongestChain(ctx, hashes, false))
				b.StartTimer()

				require.NoError(b, s.MarkTransactionsOnLongestChain(ctx, hashes, true))
			}
		})
	}
}

// At lanes neither mark-on nor mark-off changes a marker: each keeps the height create gave
// it, as Aerospike's marker does, and a hash the store does not hold is not reported.
func TestMarkOnLongestChainKeepsTheMarkerAtLanes(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	txs := mkStoredTxs(t, s, 100, 1_000, 2)

	hs := make([]chainhash.Hash, 0, len(txs)+1)
	for _, h := range txHashes(txs) {
		hs = append(hs, *h)
	}

	before := make([]int32, 0, len(txs))
	for _, tx := range txs {
		before = append(before, *markerOf(t, s, ctx, tx))
	}

	// Not stored: mark-off reports it below lanes.
	hs = append(hs, *mkTx(t, 1, 9_000).TxIDChainHash())

	require.NoError(t, s.SetBlockHeight(5_000))
	atLanes(t, s)

	for _, on := range []bool{true, false} {
		require.NoError(t, s.MarkTransactionsOnLongestChain(ctx, hs, on), "on %t", on)

		for i, tx := range txs {
			got := markerOf(t, s, ctx, tx)
			require.NotNil(t, got, "on %t", on)
			require.Equal(t, before[i], *got, "on %t", on)
		}
	}
}

// A cap lock from strict shadow can survive the switch to lanes. Mark-on releases it so a
// child can spend the transaction once its fork becomes the best chain.
func TestMarkOnLongestChainAtLanesReleasesPreSwitchCapLock(t *testing.T) {
	s, ctx := newLaneCopyStore(t)
	s.settings.UtxoStore.SetLaneConversionFinished(true)

	parent := mkTx(t, 2, 5_000)
	_, err := s.Create(ctx, parent, 700_100, utxo.WithLanePosition(lane.Pack(7, 1)))
	require.NoError(t, err)
	_, err = s.SetMinedMulti(ctx, hashes(parent), utxo.MinedBlockInfo{
		BlockID: 42, BlockHeight: 700_101, OnLongestChain: false,
	})
	require.NoError(t, err)

	locked, forkMined, err := s.LockUnmined(ctx, []chainhash.Hash{*parent.TxIDChainHash()})
	require.NoError(t, err)
	require.Equal(t, []chainhash.Hash{*parent.TxIDChainHash()}, locked)
	require.Equal(t, locked, forkMined)

	before := markerOf(t, s, ctx, parent)
	require.NotNil(t, before)
	atLanes(t, s)
	require.NoError(t, s.MarkTransactionsOnLongestChain(ctx, locked, true))
	require.Equal(t, before, markerOf(t, s, ctx, parent), "lanes keeps the original marker")

	got, err := s.Get(ctx, parent.TxIDChainHash(), fields.Locked)
	require.NoError(t, err)
	require.False(t, got.Locked)

	child := mkSpender(t, parent, 0)
	_, err = s.Create(ctx, child, 700_102, utxo.WithLanePosition(lane.Pack(7, 2)))
	require.NoError(t, err)
	_, err = spendOnly(ctx, s, child, 700_102)
	require.NoError(t, err, "the best-chain parent's output is spendable")
}

// TestMarkOnLongestChainRetriesADeadlock: MarkBlockSeen locks several rows of a leaf, so the one
// statement of a mark over them can be a deadlock's victim. It runs again rather than failing.
func TestMarkOnLongestChainRetriesADeadlock(t *testing.T) {
	for name, onLongestChain := range map[string]bool{"mark on": true, "mark off": false} {
		t.Run(name, func(t *testing.T) {
			s, ctx := newTestStore(t)

			first, second := twoOnOneLeaf(t)

			// A third on a lower leaf, whose statement has run by the time the deadlock comes.
			earlier := first
			for sats := uint64(9_000); LeafFor(hashBytes(earlier)) >= LeafFor(hashBytes(first)); sats++ {
				require.Less(t, sats, uint64(10_000), "no lower leaf")
				earlier = mkTx(t, 1, sats)
			}

			for _, tx := range []*bt.Tx{earlier, first, second} {
				_, err := s.Create(ctx, tx, 100)
				require.NoError(t, err)
			}

			holder, err := s.pool.Begin(ctx)
			require.NoError(t, err)

			defer func() { _ = holder.Rollback(context.Background()) }()

			// Postgres looks for a deadlock once, in the waiter whose timer fires: the mark's, not the holder's.
			_, err = holder.Exec(ctx, `SET LOCAL deadlock_timeout = '30s'`)
			require.NoError(t, err)

			_, err = holder.Exec(ctx, `SELECT 1 FROM tx_ident WHERE txid = $1 FOR UPDATE`, hashBytes(second))
			require.NoError(t, err)

			before := testutil.ToFloat64(deadlockRetried.WithLabelValues("mark_on_longest_chain"))
			done := make(chan error, 1)
			mark := s.markOff
			if onLongestChain {
				mark = s.markOnOnly
			}

			var reached []chainhash.Hash

			go func() {
				var err error

				reached, err = mark(ctx, [][]byte{hashBytes(earlier), hashBytes(first), hashBytes(second)})
				done <- err
			}()

			waitForLockWait(t, s, ctx, "SET off_chain_since")

			_, err = holder.Exec(ctx, `SELECT 1 FROM tx_ident WHERE txid = $1 FOR UPDATE`, hashBytes(first))
			require.NoError(t, err, "the holder waits out the mark's deadlock check and gets the row")
			require.NoError(t, holder.Rollback(ctx))

			require.NoError(t, <-done, "a deadlock is retried, not returned")
			require.ElementsMatch(t, []chainhash.Hash{*earlier.TxIDChainHash(), *first.TxIDChainHash(), *second.TxIDChainHash()}, reached,
				"each row once, not once per attempt")
			require.Greater(t, testutil.ToFloat64(deadlockRetried.WithLabelValues("mark_on_longest_chain")), before)
		})
	}
}

// twoOnOneLeaf returns two transactions whose identity rows share a leaf, in txid order.
func twoOnOneLeaf(t *testing.T) (*bt.Tx, *bt.Tx) {
	t.Helper()

	first := mkTx(t, 1, 8_000)

	for sats := uint64(8_001); ; sats++ {
		second := mkTx(t, 1, sats)
		if LeafFor(hashBytes(second)) != LeafFor(hashBytes(first)) {
			continue
		}

		if bytes.Compare(hashBytes(first), hashBytes(second)) > 0 {
			return second, first
		}

		return first, second
	}
}
