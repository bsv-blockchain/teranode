package utxoset

import (
	"context"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

// A transaction still locked when a block records it, because the two-phase-commit release
// never ran (the validator crashed between delivery and unlock, or the create came from a path
// that never unlocks), is released by the mine, as both reference stores do: the sql store sets
// locked = false in setMined and the aerospike UDF clears the bin. Before this, the mine cleared
// only the unmined marker, so the transaction left unmined recovery, which is what would have
// unlocked it, and every child spending it kept getting TX_LOCKED.
func TestMiningReleasesTheLockSoChildrenCanSpend(t *testing.T) {
	parallelOnOwnDatabase(t)

	for _, onLongestChain := range []bool{true, false} {
		name := "longest chain"
		if !onLongestChain {
			name = "fork block"
		}

		t.Run(name, func(t *testing.T) {
			s, ctx := newUncheckpointedStore(t)

			const height = 1000

			parent := mkTx(t, 2, 5_000)
			_, err := s.Create(ctx, parent, height, utxo.WithLocked(true))
			require.NoError(t, err)

			// Locked as created: the spend path refuses a child.
			early := payFrom(t, 1, []*bt.Tx{parent}, []uint32{1})
			_, _, err = s.SpendAndCreate(ctx, early, height)
			require.ErrorIs(t, err, errors.ErrTxLocked)

			_, err = s.SetMinedMulti(ctx, []*chainhash.Hash{parent.TxIDChainHash()},
				utxo.MinedBlockInfo{BlockID: 7, BlockHeight: height + 1, SubtreeIdx: 0, OnLongestChain: onLongestChain})
			require.NoError(t, err)

			child := payFrom(t, 2, []*bt.Tx{parent}, []uint32{0})
			_, _, err = s.SpendAndCreate(ctx, child, height+2)
			require.NoError(t, err, "a child of a mined transaction was refused")

			got, err := s.Get(ctx, parent.TxIDChainHash(), fields.Locked)
			require.NoError(t, err)
			require.False(t, got.Locked, "a mined transaction still reports itself locked")
		})
	}
}

// A block below the lookup floor (a fork block found late, while the tip is far ahead) gets a
// containment row the release's floored probe cannot reach, so the row must be written unlocked.
func TestMiningAForkBlockBelowTheLookupFloorWritesAnUnlockedRow(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newUncheckpointedStore(t)

	const height = 1000

	parent := mkTx(t, 2, 5_000)
	_, err := s.Create(ctx, parent, height, utxo.WithLocked(true))
	require.NoError(t, err)

	require.NoError(t, s.SetBlockHeight(height+1+s.lookupReach()+2*TxMinedPartitionBlocks))
	require.Greater(t, s.lookupFloor(), int32(height+1), "the block must sit below the lookup floor")

	_, err = s.SetMinedMulti(ctx, []*chainhash.Hash{parent.TxIDChainHash()},
		utxo.MinedBlockInfo{BlockID: 7, BlockHeight: height + 1, OnLongestChain: false})
	require.NoError(t, err)

	var locked int
	require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM tx_mined WHERE txid = $1 AND (flags & $2::smallint) <> 0`,
		hashBytes(parent), FlagLocked).Scan(&locked))
	require.Zero(t, locked, "the mine wrote a locked containment row below the lookup floor")
}

// Below the checkpoint quick validation creates a block's transactions locked and with their
// block, so they have no identity row. A retry of that block inserts nothing, and a later block
// copies the locked containment row; either way the mine releases the lock everywhere.
func TestMiningReleasesTheLockOfABlockPathCreateWithNoIdentityRow(t *testing.T) {
	parallelOnOwnDatabase(t)

	const height = 700_100

	created := utxo.MinedBlockInfo{BlockID: 42, BlockHeight: height, OnLongestChain: true}

	for name, mined := range map[string]utxo.MinedBlockInfo{
		"a retry of its block": created,
		"a later block":        {BlockID: 43, BlockHeight: height + 1, OnLongestChain: true},
	} {
		t.Run(name, func(t *testing.T) {
			s, ctx := newTestStore(t)

			parent := mkTx(t, 2, 5_000)
			_, err := s.Create(ctx, parent, height, utxo.WithMinedBlockInfo(created), utxo.WithLocked(true))
			require.NoError(t, err)
			require.False(t, identExists(t, s, ctx, parent), "a block-path create below the checkpoint has no identity row")

			_, err = s.SetMinedMulti(ctx, []*chainhash.Hash{parent.TxIDChainHash()}, mined)
			require.NoError(t, err)

			var lockedRows int
			require.NoError(t, s.pool.QueryRow(ctx,
				`SELECT count(*) FROM tx_mined WHERE txid = $1 AND (flags & $2::smallint) <> 0`,
				parent.TxIDChainHash()[:], FlagLocked).Scan(&lockedRows))
			require.Zero(t, lockedRows, "a containment row of a mined transaction is still locked")

			child := payFrom(t, 2, []*bt.Tx{parent}, []uint32{0})
			_, _, err = s.SpendAndCreate(ctx, child, height+2)
			require.NoError(t, err, "a child of a mined transaction was refused")

			got, err := s.Get(ctx, parent.TxIDChainHash(), fields.Locked)
			require.NoError(t, err)
			require.False(t, got.Locked, "a mined transaction still reports itself locked")
		})
	}
}

// A lock set while a mine runs, and committed while the mine waits to clear the marker, is
// released by that mine: the decision to release must see the lock, not the insert's earlier read.
func TestMiningReleasesALockCommittedWhileItWaits(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newUncheckpointedStore(t)

	const height = 1000

	parent := mkTx(t, 2, 5_000)
	_, err := s.Create(ctx, parent, height)
	require.NoError(t, err)

	// SetLocked's own statements, in a transaction left open: identity, containment and UTXO rows.
	lockTx, err := s.pool.Begin(ctx)
	require.NoError(t, err)

	defer func() { _ = lockTx.Rollback(context.Background()) }()

	require.NoError(t, s.setLockedIn(ctx, lockTx, []chainhash.Hash{*parent.TxIDChainHash()}, true))

	done := make(chan error, 1)

	go func() {
		_, err := s.SetMinedMulti(ctx, []*chainhash.Hash{parent.TxIDChainHash()},
			utxo.MinedBlockInfo{BlockID: 7, BlockHeight: height + 1, OnLongestChain: true})
		done <- err
	}()

	watcher, err := pgx.Connect(ctx, testDSN(t))
	require.NoError(t, err)

	defer func() { _ = watcher.Close(context.Background()) }()

	require.Eventually(t, func() bool {
		var waiting int
		err := watcher.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
			WHERE wait_event_type = 'Lock' AND query LIKE '%off_chain_since = NULL%'`).Scan(&waiting)

		return err == nil && waiting > 0
	}, 10*time.Second, 10*time.Millisecond, "the mine never waited on the locked identity row")

	require.NoError(t, lockTx.Commit(ctx))
	require.NoError(t, <-done)

	got, err := s.Get(ctx, parent.TxIDChainHash(), fields.Locked)
	require.NoError(t, err)
	require.False(t, got.Locked, "a lock committed while the mine waited survived the mine")

	child := payFrom(t, 1, []*bt.Tx{parent}, []uint32{0})
	_, _, err = s.SpendAndCreate(ctx, child, height+2)
	require.NoError(t, err, "a child of the mined transaction was refused")
}
