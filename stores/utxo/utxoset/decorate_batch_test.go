package utxoset

import (
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/stretchr/testify/require"
)

// TestBatchDecorateFillsEveryEntryFromOneQuery is the read path that matters at volume.
//
// Subtree validation resolves thousands of transactions at a time, so asking one at a time
// would be one round trip each. Both other implementations of this interface funnel single
// reads into this call for exactly that reason.
func TestBatchDecorateFillsEveryEntryFromOneQuery(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	const n = 5

	unresolved := make([]*utxo.UnresolvedMetaData, 0, n)
	sizes := make([]uint64, 0, n)

	for i := 0; i < n; i++ {
		tx := mkTx(t, 1, uint64(1_000+i))
		_, err := s.Create(ctx, tx, 700_000)
		require.NoError(t, err)

		unresolved = append(unresolved, &utxo.UnresolvedMetaData{Hash: *tx.TxIDChainHash(), Idx: i})
		sizes = append(sizes, uint64(tx.Size()))
	}

	require.NoError(t, s.BatchDecorate(ctx, unresolved))

	for i, u := range unresolved {
		require.NoError(t, u.Err, "entry %d", i)
		require.NotNil(t, u.Data, "entry %d must be filled", i)
		require.Equal(t, sizes[i], u.Data.SizeInBytes, "entry %d", i)
		require.Equal(t, i, u.Idx, "the caller's index must survive, it is how results are matched back")
	}
}

// TestBatchDecorateReportsMissingEntriesIndividually.
//
// One absent transaction must not fail the whole batch. The validator turns a missing parent
// into a rejection for that transaction alone, and failing the batch would reject every
// transaction that happened to be resolved alongside it.
func TestBatchDecorateReportsMissingEntriesIndividually(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	known := mkTx(t, 1, 1_000)
	_, err := s.Create(ctx, known, 700_000)
	require.NoError(t, err)

	missing := mkTx(t, 1, 9_999)

	unresolved := []*utxo.UnresolvedMetaData{
		{Hash: *known.TxIDChainHash(), Idx: 0},
		{Hash: *missing.TxIDChainHash(), Idx: 1},
	}

	require.NoError(t, s.BatchDecorate(ctx, unresolved),
		"a missing entry is reported on that entry, not by failing the batch")

	require.NoError(t, unresolved[0].Err)
	require.NotNil(t, unresolved[0].Data)

	require.True(t, errors.Is(unresolved[1].Err, errors.ErrTxNotFound),
		"want ErrTxNotFound on the entry, got %v", unresolved[1].Err)
	require.Nil(t, unresolved[1].Data)
}

// TestSetLockedMarksAndClears covers the two-phase commit release.
//
// A transaction created for the mempool is locked, and unlocked once it is committed. That
// unlock is a single-hash call per transaction on the hot path, which is why the sql store
// batches it.
func TestSetLockedMarksAndClears(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	tx := mkTx(t, 1, 1_000)
	_, err := s.Create(ctx, tx, 700_000, utxo.WithLocked(true))
	require.NoError(t, err)

	h := *tx.TxIDChainHash()

	got, err := s.Get(ctx, &h)
	require.NoError(t, err)
	require.True(t, got.Locked, "created locked")

	require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{h}, false))

	got, err = s.Get(ctx, &h)
	require.NoError(t, err)
	require.False(t, got.Locked, "released at commit")

	require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{h}, true))

	got, err = s.Get(ctx, &h)
	require.NoError(t, err)
	require.True(t, got.Locked, "and it can be set again")
}

// TestSetLockedReachesTheUTXORowsToo.
//
// The flag lives on the transaction row AND on every UTXO the transaction created, because
// the spend path reads the UTXO row and never the transaction row. Setting only one of them
// would leave a transaction that reports itself locked while its UTXOs are spendable.
func TestSetLockedReachesTheUTXORowsToo(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	tx := mkTx(t, 3, 1_000)
	_, err := s.Create(ctx, tx, 700_000)
	require.NoError(t, err)

	h := *tx.TxIDChainHash()
	require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{h}, true))

	var lockedUTXOs int
	require.NoError(t, s.pool.QueryRow(ctx,
		`SELECT count(*) FROM utxo WHERE txid = $1 AND (flags & $2::smallint) <> 0`,
		h[:], FlagLocked).Scan(&lockedUTXOs))

	require.Equal(t, 3, lockedUTXOs,
		"every UTXO must carry it: the spend path reads the UTXO row, never the transaction row")
}

// TestSetLockedContainmentStatementNeverScansItsTable pins setLockedMinedSQL's plan with nested
// loops off, the stand-in for the estimates that pick a hash join. As a plain UPDATE ... FROM
// unnest join it planned a Hash Join over a Seq Scan of the containment partitions here.
func TestSetLockedContainmentStatementNeverScansItsTable(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	parent, _, _ := lockedStampedParentSpent(t, s, ctx)
	h := parent.TxIDChainHash()

	root := explainUnderNoNestloop(t, s, ctx, setLockedMinedSQL, [][]byte{h[:]}, false, FlagLocked, s.lookupFloor())

	walkPlan(root, func(n planNode) {
		if strings.HasPrefix(n.RelationName, "tx_mined") {
			require.NotEqual(t, "Seq Scan", n.NodeType, "seq scan of %s", n.RelationName)
			require.NotEqual(t, "Parallel Seq Scan", n.NodeType, "seq scan of %s", n.RelationName)
		}
	})
}

// LockUnmined locks a transaction only while its identity row carries the unmined marker. A mine
// clears the marker before it releases locks, so a lock racing it never leaves a mined transaction
// locked, whichever commits first.
func TestLockUnmined(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	create := func(t *testing.T) *bt.Tx {
		t.Helper()

		tx := mkTx(t, 2, 5_000+uint64(time.Now().UnixNano()%1_000)) //nolint:gosec // a distinct amount
		_, err := s.Create(ctx, tx, 700_100)
		require.NoError(t, err)

		return tx
	}

	mine := func(t *testing.T, tx *bt.Tx, longest bool) {
		t.Helper()

		_, err := s.SetMinedMulti(ctx, []*chainhash.Hash{tx.TxIDChainHash()},
			utxo.MinedBlockInfo{BlockID: 42, BlockHeight: 700_101, OnLongestChain: longest})
		require.NoError(t, err)
	}

	locked := func(t *testing.T, tx *bt.Tx) bool {
		t.Helper()

		got, err := s.Get(ctx, tx.TxIDChainHash(), fields.Locked)
		require.NoError(t, err)

		return got.Locked
	}

	lockUnmined := func(t *testing.T, tx *bt.Tx) []chainhash.Hash {
		t.Helper()

		got, err := s.LockUnmined(ctx, []chainhash.Hash{*tx.TxIDChainHash()})
		require.NoError(t, err)

		return got
	}

	t.Run("unmined is locked, then a mine releases it", func(t *testing.T) {
		tx := create(t)

		require.Equal(t, []chainhash.Hash{*tx.TxIDChainHash()}, lockUnmined(t, tx))
		require.True(t, locked(t, tx))

		mine(t, tx, true)
		require.False(t, locked(t, tx))
	})

	t.Run("mined on the longest chain is skipped", func(t *testing.T) {
		tx := create(t)
		mine(t, tx, true)

		require.Empty(t, lockUnmined(t, tx))
		require.False(t, locked(t, tx))
	})

	t.Run("mined on a fork only is locked", func(t *testing.T) {
		tx := create(t)
		mine(t, tx, false)

		require.Len(t, lockUnmined(t, tx), 1)
		require.True(t, locked(t, tx))
	})

	t.Run("not stored is skipped", func(t *testing.T) {
		got, err := s.LockUnmined(ctx, []chainhash.Hash{chainhash.HashH([]byte("absent"))})
		require.NoError(t, err)
		require.Empty(t, got)
	})

	t.Run("a lock during a mine waits for it and skips", func(t *testing.T) {
		tx := create(t)

		done := make(chan []chainhash.Hash, 1)

		s.minedReleaseHook = func() {
			go func() {
				got, err := s.LockUnmined(ctx, []chainhash.Hash{*tx.TxIDChainHash()})
				if err != nil {
					got = []chainhash.Hash{{}}
				}

				done <- got
			}()

			// the lock either waits on the row the mine holds, or finishes before the mine commits
			require.Eventually(t, func() bool {
				if len(done) != 0 {
					return true
				}

				var waiting int
				require.NoError(t, s.pool.QueryRow(ctx,
					`SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%off_chain_since IS NOT NULL%FOR UPDATE%'`).Scan(&waiting))

				return waiting != 0
			}, 5*time.Second, 5*time.Millisecond)
		}

		t.Cleanup(func() { s.minedReleaseHook = nil })

		mine(t, tx, true)
		s.minedReleaseHook = nil

		require.Empty(t, <-done, "the lock skips the transaction the mine cleared")
		require.False(t, locked(t, tx), "a mined transaction is not left locked")
	})
}

// BenchmarkLockUnmined compares the conditional lock with what it replaced: a lock, then a read of
// every record's mined state.
func BenchmarkLockUnmined(b *testing.B) {
	s, ctx := benchStore(b)

	hashes := make([]chainhash.Hash, 100)

	for i := range hashes {
		tx := benchTx(2)
		_, err := s.Create(ctx, tx, 700_100)
		require.NoError(b, err)

		hashes[i] = *tx.TxIDChainHash()
	}

	b.Run("lock then read", func(b *testing.B) {
		for b.Loop() {
			require.NoError(b, s.SetLocked(ctx, hashes, true))

			items := make([]*utxo.UnresolvedMetaData, len(hashes))
			for i := range hashes {
				items[i] = &utxo.UnresolvedMetaData{Hash: hashes[i], Idx: i}
			}

			require.NoError(b, s.BatchDecorate(ctx, items, fields.BlockIDs, fields.UnminedSince))
		}
	})

	b.Run("lock unmined", func(b *testing.B) {
		for b.Loop() {
			_, err := s.LockUnmined(ctx, hashes)
			require.NoError(b, err)
		}
	})
}
