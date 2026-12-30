package aerospike_test

import (
	"context"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	teranodeaerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// The window is every record last updated since its start: an older record is not read, an old
// parent a spend touched is, and a page record counts as not the transaction's own.
func TestReadLaneWindowFiltersOnLastUpdate(t *testing.T) {
	ctx := context.Background()
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	// A server of its own: the window read scans the whole set.
	_, store, _, deferFn := initAerospikeOwnServer(t, tSettings, ulogger.NewErrorTestLogger(t))
	t.Cleanup(deferFn)

	untouched := laneParent(t, 11, 2)
	_, err := store.Create(ctx, untouched, 100, utxo.WithLanePosition(lane.Pack(3, 1)))
	require.NoError(t, err)

	spentParent := laneParent(t, 12, 2)
	_, err = store.Create(ctx, spentParent, 100, utxo.WithLanePosition(lane.Pack(3, 2)))
	require.NoError(t, err)

	// Last-update times are kept to the millisecond; a second either side keeps the clocks clear.
	time.Sleep(time.Second)

	from := time.Now()

	time.Sleep(time.Second)

	fresh := laneParent(t, 13, 2)
	_, err = store.Create(ctx, fresh, 101, utxo.WithLanePosition(lane.Pack(4, 7)), utxo.WithSetCoinbase(true))
	require.NoError(t, err)

	child := laneChild(t, spentParent, 0)
	_, err = store.Create(ctx, child, 101, utxo.WithLanePosition(lane.Pack(4, 8)))
	require.NoError(t, err)

	_, err = store.Spend(ctx, child, 101)
	require.NoError(t, err)

	paged := laneParent(t, 14, tSettings.UtxoStore.UtxoBatchSize+2)
	_, err = store.Create(ctx, paged, 101, utxo.WithLanePosition(lane.Pack(4, 9)))
	require.NoError(t, err)

	got := map[chainhash.Hash]utxo.LaneWindowRecord{}
	notMaster := 0

	st, err := store.ReadLaneWindow(ctx, utxo.LaneWindow{From: from}, func(batch []utxo.LaneWindowRecord) error {
		for _, r := range batch {
			if r.NotMaster {
				notMaster++

				continue
			}

			got[r.Hash] = r
		}

		return nil
	})
	require.NoError(t, err)

	require.NotContains(t, got, *untouched.TxIDChainHash(), "written before the window")
	require.Contains(t, got, *spentParent.TxIDChainHash(), "an old parent a spend inside the window updated")
	require.Contains(t, got, *fresh.TxIDChainHash())
	require.Contains(t, got, *child.TxIDChainHash())
	require.Contains(t, got, *paged.TxIDChainHash())
	require.Len(t, got, 4)
	require.Equal(t, 1, notMaster, "the page record of the paged transaction")
	require.Equal(t, uint64(5), st.Records)
	require.Positive(t, st.Bytes)

	require.Equal(t, lane.Pack(3, 2), got[*spentParent.TxIDChainHash()].LanePosition)
	require.Equal(t, lane.Pack(4, 7), got[*fresh.TxIDChainHash()].LanePosition)
	require.Positive(t, got[*fresh.TxIDChainHash()].CreatedAt)
	require.True(t, got[*fresh.TxIDChainHash()].Coinbase)
	require.False(t, got[*child.TxIDChainHash()].Coinbase)

	lut, err := store.LaneLastUpdate(ctx, *spentParent.TxIDChainHash())
	require.NoError(t, err)
	require.True(t, lut.After(from), "the spend moved the parent's last-update time to %s", lut)

	lut, err = store.LaneLastUpdate(ctx, *untouched.TxIDChainHash())
	require.NoError(t, err)
	require.True(t, lut.Before(from), "%s", lut)

	// A start before the first writes takes in every record.
	all := 0
	_, err = store.ReadLaneWindow(ctx, utxo.LaneWindow{From: from.Add(-time.Hour)}, func(batch []utxo.LaneWindowRecord) error {
		all += len(batch)

		return nil
	})
	require.NoError(t, err)
	require.Equal(t, 6, all)

	// Only reads the named records by hash whatever their last-update time, in batches of the chunk
	// size, and gives a hash with no record back as Missing.
	defer teranodeaerospike.SetLaneWindowOnlyChunk(2)()

	unknown := *laneParent(t, 15, 2).TxIDChainHash()
	named := []chainhash.Hash{*untouched.TxIDChainHash(), unknown, *fresh.TxIDChainHash()}

	byHash := map[chainhash.Hash]utxo.LaneWindowRecord{}
	batches := 0

	st, err = store.ReadLaneWindow(ctx, utxo.LaneWindow{From: from, Only: named}, func(batch []utxo.LaneWindowRecord) error {
		batches++

		for _, r := range batch {
			byHash[r.Hash] = r
		}

		return nil
	})
	require.NoError(t, err)
	require.Equal(t, 2, batches)
	require.Len(t, byHash, 3)
	require.Equal(t, uint64(3), st.Records)

	require.False(t, byHash[*untouched.TxIDChainHash()].Missing, "written before the window")
	require.Equal(t, lane.Pack(3, 1), byHash[*untouched.TxIDChainHash()].LanePosition)
	require.NotNil(t, byHash[*untouched.TxIDChainHash()].Tx)
	require.True(t, byHash[*fresh.TxIDChainHash()].Coinbase)
	require.True(t, byHash[unknown].Missing)
	require.Nil(t, byHash[unknown].Tx)
}

// A cancel during the read returns at once with the cancel, and hands the caller no more batches,
// though partition queries may still be walking the index.
func TestReadLaneWindowReturnsOnCancel(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	// A server of its own: the window read scans the whole set.
	_, store, _, deferFn := initAerospikeOwnServer(t, tSettings, ulogger.NewErrorTestLogger(t))
	t.Cleanup(deferFn)

	// Batches of four, so the read has many to hand over after the cancel.
	t.Cleanup(teranodeaerospike.SetLaneWindowBatch(4))

	from := time.Now().Add(-time.Second)

	for i := range 64 {
		_, err := store.Create(context.Background(), laneParent(t, uint32(100+i), 1), 101, utxo.WithLanePosition(lane.Pack(4, uint64(i+1)))) //nolint:gosec // a test seed
		require.NoError(t, err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	calls := 0

	_, err := store.ReadLaneWindow(ctx, utxo.LaneWindow{From: from}, func([]utxo.LaneWindowRecord) error {
		calls++

		// The partition queries fill the results buffer meanwhile, so batches are waiting when the
		// cancel comes.
		time.Sleep(200 * time.Millisecond)
		cancel()

		return nil
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, calls, "no batch after the cancel")
}

// A record the reload may load comes with what it loads, its parents read from its external file as
// the unmined scan reads them. One it may not is not fetched. A missing file fails the read, or with
// SkipMissingExternal makes a Skip record, as the scan does.
func TestReadLaneWindowReadsWhatTheReloadLoads(t *testing.T) {
	ctx := context.Background()
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
	tSettings.UtxoStore.ExternalizeAllTransactions = true

	// A server of its own: the window read scans the whole set.
	_, store, _, deferFn := initAerospikeOwnServer(t, tSettings, ulogger.NewErrorTestLogger(t))
	t.Cleanup(deferFn)

	from := time.Now().Add(-time.Second)

	parent := laneParent(t, 21, 2)
	_, err := store.Create(ctx, parent, 101, utxo.WithLanePosition(lane.Pack(3, 1)), utxo.WithLocked(true))
	require.NoError(t, err)

	child := laneChild(t, parent, 0)
	_, err = store.Create(ctx, child, 101, utxo.WithLanePosition(lane.Pack(3, 2)), utxo.WithParentLanePositions([]uint64{lane.Pack(3, 1)}))
	require.NoError(t, err)

	broken := laneParent(t, 22, 2)
	_, err = store.Create(ctx, broken, 101, utxo.WithLanePosition(lane.Pack(3, 3)), utxo.WithLocked(true),
		utxo.WithParentLanePositions([]uint64{lane.Pack(3, 1)}))
	require.NoError(t, err)
	require.NoError(t, store.GetExternalStore().Del(ctx, broken.TxIDChainHash()[:], fileformat.FileTypeTx))

	creating := laneParent(t, 23, 2)
	_, err = store.Create(ctx, creating, 101, utxo.WithLanePosition(lane.Pack(3, 4)), utxo.WithCreating(true))
	require.NoError(t, err)

	// Two distinct parents, over a lowered bound on the positions a create carries: the record
	// is stored without its parent positions. The read judges by the same bound.
	t.Cleanup(teranodeaerospike.SetMaxParentLanePositions(1))
	wide := laneChild(t, parent, 1)
	require.NoError(t, wide.FromUTXOs(&bt.UTXO{TxIDHash: child.TxIDChainHash(), Vout: 0, LockingScript: child.Outputs[0].LockingScript, Satoshis: child.Outputs[0].Satoshis}))
	_, err = store.Create(ctx, wide, 101, utxo.WithLanePosition(lane.Pack(3, 5)), utxo.WithParentLanePositions([]uint64{lane.Pack(3, 1), lane.Pack(3, 2)}))
	require.NoError(t, err)

	read := func(w utxo.LaneWindow) (map[chainhash.Hash]utxo.LaneWindowRecord, utxo.LaneWindowStats, error) {
		got := map[chainhash.Hash]utxo.LaneWindowRecord{}

		st, err := store.ReadLaneWindow(ctx, w, func(batch []utxo.LaneWindowRecord) error {
			for _, r := range batch {
				got[r.Hash] = r
			}

			return nil
		})

		return got, st, err
	}

	_, _, err = read(utxo.LaneWindow{From: from})
	require.ErrorIs(t, err, errors.ErrNotFound, "a wanted record whose file is missing fails the read")

	got, st, err := read(utxo.LaneWindow{From: from, SkipMissingExternal: true})
	require.NoError(t, err)

	p := got[*parent.TxIDChainHash()].Tx
	require.True(t, p.Locked)
	require.Equal(t, uint64(998_000), p.Node.Fee)
	require.Positive(t, p.UnminedSince)
	require.Equal(t, lane.Pack(3, 1), p.LanePosition)
	require.NotNil(t, p.TxInpoints)

	c := got[*child.TxIDChainHash()]
	require.Equal(t, []chainhash.Hash{*parent.TxIDChainHash()}, c.Tx.TxInpoints.ParentTxHashes)
	require.Equal(t, []uint64{lane.Pack(3, 1)}, c.ParentLanePositions)
	require.False(t, c.ParentsNotCarried)

	wr := got[*wide.TxIDChainHash()]
	require.Len(t, wr.Tx.TxInpoints.ParentTxHashes, 2)
	require.Nil(t, wr.ParentLanePositions)
	require.True(t, wr.ParentsNotCarried, "parents over the bound are not carried, not lost")

	b := got[*broken.TxIDChainHash()].Tx
	require.True(t, b.Skip)
	require.True(t, b.Locked, "a skipped record keeps its lock state for the cap")
	require.Equal(t, []uint64{lane.Pack(3, 1)}, got[*broken.TxIDChainHash()].ParentLanePositions, "and its parents' positions, so the reload can judge them")
	require.Equal(t, lane.Pack(3, 3), b.LanePosition)

	cr := got[*creating.TxIDChainHash()]
	require.True(t, cr.Creating, "a record mid create-first says so")
	require.Nil(t, cr.Tx.TxInpoints, "and its parents are not read")
	require.False(t, got[*parent.TxIDChainHash()].Creating)

	require.Equal(t, uint64(5), st.External)
	require.Equal(t, uint64(3), st.ExternalRead, "the skipped and creating records' parents are not read")

	// Only the parent is wanted: no other file is fetched, so the missing one fails nothing. Each
	// record asked carries the answer its parents were read or left by.
	got, st, err = read(utxo.LaneWindow{From: from, Wants: func(pos uint64) (bool, lane.Answer) {
		return pos == lane.Pack(3, 1), lane.Answer{Mined: pos != lane.Pack(3, 1), Via: lane.ViaRow}
	}})
	require.NoError(t, err)
	require.Nil(t, got[*child.TxIDChainHash()].Tx.TxInpoints)
	require.True(t, got[*child.TxIDChainHash()].Asked)
	require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaRow}, got[*child.TxIDChainHash()].Answer)
	require.Equal(t, lane.Answer{Via: lane.ViaRow}, got[*parent.TxIDChainHash()].Answer)
	require.False(t, got[*creating.TxIDChainHash()].Asked, "a record mid create-first is not asked")
	require.False(t, got[*wide.TxIDChainHash()].ParentsNotCarried, "nor flagged when its parents were not read")
	require.Equal(t, []uint64{lane.Pack(3, 1)}, got[*child.TxIDChainHash()].ParentLanePositions)
	require.False(t, got[*broken.TxIDChainHash()].Tx.Skip)
	require.Equal(t, uint64(1), st.ExternalRead)
}
