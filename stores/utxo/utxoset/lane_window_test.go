package utxoset

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/stretchr/testify/require"
)

// readWindow reads the restart window from fromHeight and returns its records by hash.
func readWindow(t *testing.T, s *Store, ctx context.Context, fromHeight uint32) (map[chainhash.Hash]utxo.LaneWindowRecord, utxo.LaneWindowStats) {
	t.Helper()

	got := map[chainhash.Hash]utxo.LaneWindowRecord{}

	st, err := s.ReadLaneWindow(ctx, utxo.LaneWindow{FromHeight: fromHeight}, func(batch []utxo.LaneWindowRecord) error {
		for _, r := range batch {
			_, dup := got[r.Hash]
			require.False(t, dup, "%s read twice", r.Hash)
			got[r.Hash] = r
		}

		return nil
	})
	require.NoError(t, err)

	return got, st
}

func createAt(t *testing.T, s *Store, ctx context.Context, sats uint64, height uint32, pos uint64) *bt.Tx {
	t.Helper()

	tx := mkTx(t, 2, sats)

	var opts []utxo.CreateOption
	if pos != lane.None {
		opts = append(opts, utxo.WithLanePosition(pos))
	}

	_, err := s.Create(ctx, tx, height, opts...)
	require.NoError(t, err)

	return tx
}

// The window is tx_body from the start height, then tx_body_carry, each with its
// identity row. An older parent a spend inside the window touched is not read: tx_body is
// partitioned by when a transaction was created, and a spend writes no body.
func TestReadLaneWindowReadsTheRowsCreatedInsideIt(t *testing.T) {
	s, ctx := newLaneStore(t)

	old := createAt(t, s, ctx, 1_001, 100, lane.Pack(3, 1))
	below := createAt(t, s, ctx, 1_002, 199, lane.Pack(3, 2))
	inside := createAt(t, s, ctx, 1_003, 200, lane.Pack(3, 3))
	later := createAt(t, s, ctx, 1_004, 250, lane.Pack(4, 9))
	noPosition := createAt(t, s, ctx, 1_005, 210, lane.None)
	gone := createAt(t, s, ctx, 1_006, 220, lane.Pack(3, 5))
	dropIdentityRow(t, s, ctx, gone)

	loser := createAt(t, s, ctx, 1_007, 230, lane.Pack(3, 6))
	_, err := s.pool.Exec(ctx, `UPDATE tx_ident SET flags = flags | $2 WHERE txid = $1`, hashBytes(loser), FlagConflicting)
	require.NoError(t, err)

	coinbase := mkTx(t, 1, 1_009)
	_, err = s.Create(ctx, coinbase, 240, utxo.WithSetCoinbase(true), utxo.WithLanePosition(lane.Pack(3, 7)))
	require.NoError(t, err)

	// A spend of the old parent inside the window: the spender is read, the parent is not.
	child := spendOneOutput(t, s, ctx, old, 0, 260)

	// A transaction that waited past the body horizon has its body in tx_body_carry.
	carried := createAt(t, s, ctx, 1_008, 40, lane.Pack(5, 1))
	_, err = s.pool.Exec(ctx, `INSERT INTO tx_body_carry (txid, raw_tx) VALUES ($1, $2)`, hashBytes(carried), carried.Bytes())
	require.NoError(t, err)

	// Carried ahead of its partition's drop, so its body is in both tables until then.
	_, err = s.pool.Exec(ctx, `INSERT INTO tx_body_carry (txid, raw_tx) VALUES ($1, $2)`, hashBytes(inside), inside.Bytes())
	require.NoError(t, err)

	got, st := readWindow(t, s, ctx, 200)

	want := []*bt.Tx{inside, later, noPosition, gone, loser, coinbase, child, carried}
	require.Len(t, got, len(want))
	require.Equal(t, uint64(len(want)), st.Records)
	require.NotContains(t, got, *old.TxIDChainHash(), "an old parent a spend touched is not read")
	require.NotContains(t, got, *below.TxIDChainHash(), "created one block below the start")

	for _, tx := range want {
		require.Contains(t, got, *tx.TxIDChainHash())
	}

	require.Equal(t, lane.Pack(3, 3), got[*inside.TxIDChainHash()].LanePosition)
	require.Equal(t, lane.Pack(4, 9), got[*later.TxIDChainHash()].LanePosition)
	require.Equal(t, lane.Pack(5, 1), got[*carried.TxIDChainHash()].LanePosition)
	require.Equal(t, lane.None, got[*noPosition.TxIDChainHash()].LanePosition)
	require.Positive(t, got[*inside.TxIDChainHash()].CreatedAt)

	require.True(t, got[*gone.TxIDChainHash()].Missing)
	require.False(t, got[*inside.TxIDChainHash()].Missing)
	require.True(t, got[*loser.TxIDChainHash()].Conflicting)
	require.False(t, got[*inside.TxIDChainHash()].Conflicting)
	require.True(t, got[*coinbase.TxIDChainHash()].Coinbase)
	require.False(t, got[*inside.TxIDChainHash()].Coinbase)
	require.Positive(t, st.Bytes)

	// Only reads the named rows by hash, in pages, whatever height they were created at and whether
	// or not they are carried: old and below are outside the window. A hash with no identity row is Missing.
	defaultPage := laneWindowPage
	defer func(n int) { laneWindowPage = n }(defaultPage)

	laneWindowPage = 2

	unknown := *mkTx(t, 2, 1_010).TxIDChainHash()
	byHash := map[chainhash.Hash]utxo.LaneWindowRecord{}

	st, err = s.ReadLaneWindow(ctx, utxo.LaneWindow{FromHeight: 200, Only: []chainhash.Hash{*old.TxIDChainHash(), unknown, *below.TxIDChainHash(), *inside.TxIDChainHash(), *gone.TxIDChainHash()}},
		func(batch []utxo.LaneWindowRecord) error {
			for _, r := range batch {
				byHash[r.Hash] = r
			}

			return nil
		})
	require.NoError(t, err)
	require.Len(t, byHash, 5)
	require.Equal(t, uint64(5), st.Records)

	require.False(t, byHash[*old.TxIDChainHash()].Missing)
	require.Equal(t, lane.Pack(3, 1), byHash[*old.TxIDChainHash()].LanePosition)
	require.NotNil(t, byHash[*old.TxIDChainHash()].Tx)
	require.Equal(t, lane.Pack(3, 2), byHash[*below.TxIDChainHash()].LanePosition)
	require.Equal(t, lane.Pack(3, 3), byHash[*inside.TxIDChainHash()].LanePosition)
	require.True(t, byHash[unknown].Missing)
	require.True(t, byHash[*gone.TxIDChainHash()].Missing)

	laneWindowPage = defaultPage

	// From height 0, as the reload reads it: every body still on disk.
	got, _ = readWindow(t, s, ctx, 0)
	require.Len(t, got, len(want)+2)
	require.Contains(t, got, *old.TxIDChainHash())
	require.Contains(t, got, *below.TxIDChainHash())

	// The partition of inside drops between the body read and the carry read: inside comes twice, and
	// the caller skips the repeat.
	copies, dropped := map[chainhash.Hash]int{}, false

	_, err = s.ReadLaneWindow(ctx, utxo.LaneWindow{}, func(batch []utxo.LaneWindowRecord) error {
		for _, r := range batch {
			copies[r.Hash]++
		}

		if dropped {
			return nil
		}

		dropped = true
		_, dropErr := s.pool.Exec(ctx, `DROP TABLE tx_body_w`+itoa(200/TxBodyPartitionBlocks))

		return dropErr
	})
	require.NoError(t, err)
	require.Len(t, copies, len(want)+2)
	require.Equal(t, 2, copies[*inside.TxIDChainHash()])
	require.Equal(t, 1, copies[*carried.TxIDChainHash()])
	require.Equal(t, 1, copies[*later.TxIDChainHash()])
}

// A window bigger than one page is read in pages, each row once.
func TestReadLaneWindowPagesThroughTheKey(t *testing.T) {
	s, ctx := newLaneStore(t)

	defer func(n int) { laneWindowPage = n }(laneWindowPage)

	laneWindowPage = 3

	for i := range 10 {
		createAt(t, s, ctx, uint64(2_000+i), 300+uint32(i%4), lane.Pack(1, uint64(i+1)))
	}

	for i := range 4 {
		carried := createAt(t, s, ctx, uint64(3_000+i), 10, lane.Pack(2, uint64(i+1)))
		_, err := s.pool.Exec(ctx, `INSERT INTO tx_body_carry (txid, raw_tx) VALUES ($1, $2)`, hashBytes(carried), carried.Bytes())
		require.NoError(t, err)
	}

	got, st := readWindow(t, s, ctx, 300)
	require.Len(t, got, 14)
	require.Equal(t, uint64(14), st.Records)
}

// Without lane_position on tx_ident the window cannot be judged, and the read says so.
func TestReadLaneWindowNeedsTheLaneColumn(t *testing.T) {
	s, ctx := newTestStore(t)

	_, err := s.ReadLaneWindow(ctx, utxo.LaneWindow{FromHeight: 1}, func([]utxo.LaneWindowRecord) error { return nil })
	require.Error(t, err)
}

// An error from the caller stops the read and is returned.
func TestReadLaneWindowStopsOnTheCallersError(t *testing.T) {
	s, ctx := newLaneStore(t)

	createAt(t, s, ctx, 4_001, 500, lane.Pack(1, 1))

	stop := context.Canceled

	_, err := s.ReadLaneWindow(ctx, utxo.LaneWindow{FromHeight: 500}, func([]utxo.LaneWindowRecord) error { return stop })
	require.ErrorIs(t, err, stop)
}

// A record the reload may load comes with what it loads: fee, size, lock, unmined marker, parents,
// the blocks it is mined in, and its copy of its parents' positions. One it may not comes without its
// parents and blocks, so the read costs what the reload needs.
func TestReadLaneWindowReadsWhatTheReloadLoads(t *testing.T) {
	s, ctx := newLaneCopyStore(t)

	parent := createAt(t, s, ctx, 6_001, 400, lane.Pack(3, 1))
	_, err := s.pool.Exec(ctx, `UPDATE tx_ident SET flags = flags | $2 WHERE txid = $1`, hashBytes(parent), FlagLocked)
	require.NoError(t, err)

	child := spendOneOutputTx(t, parent, 0)
	_, err = s.Create(ctx, child, 401, utxo.WithLanePosition(lane.Pack(3, 2)), utxo.WithParentLanePositions([]uint64{lane.Pack(3, 1)}))
	require.NoError(t, err)

	mined := createAt(t, s, ctx, 6_002, 402, lane.Pack(3, 3))
	_, err = s.SetMinedMulti(ctx, []*chainhash.Hash{mined.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 402, OnLongestChain: true})
	require.NoError(t, err)

	read := func(w utxo.LaneWindow) map[chainhash.Hash]utxo.LaneWindowRecord {
		got := map[chainhash.Hash]utxo.LaneWindowRecord{}

		_, err := s.ReadLaneWindow(ctx, w, func(batch []utxo.LaneWindowRecord) error {
			for _, r := range batch {
				got[r.Hash] = r
			}

			return nil
		})
		require.NoError(t, err)

		return got
	}

	got := read(utxo.LaneWindow{FromHeight: 400})

	p := got[*parent.TxIDChainHash()].Tx
	require.NotNil(t, p)
	require.True(t, p.Locked)
	require.Positive(t, p.UnminedSince, "unmined")
	require.Equal(t, uint64(87_998), p.Node.Fee, "100,000 in, two outputs of 6,001")
	require.Positive(t, p.Node.SizeInBytes)
	require.Equal(t, lane.Pack(3, 1), p.LanePosition)
	require.NotNil(t, p.TxInpoints)

	c := got[*child.TxIDChainHash()]
	require.NotNil(t, c.Tx.TxInpoints)
	require.Equal(t, []chainhash.Hash{*parent.TxIDChainHash()}, c.Tx.TxInpoints.ParentTxHashes)
	require.Equal(t, []uint64{lane.Pack(3, 1)}, c.ParentLanePositions)
	require.False(t, c.Tx.Locked)

	m := got[*mined.TxIDChainHash()].Tx
	require.Equal(t, []uint32{7}, m.BlockIDs)
	require.Zero(t, m.UnminedSince, "mined on the main chain")

	// The child is not wanted: no parents and no blocks, but its copy of its parents' positions.
	got = read(utxo.LaneWindow{FromHeight: 400, Wants: func(pos uint64) (bool, lane.Answer) {
		return pos != lane.Pack(3, 2) && pos != lane.Pack(3, 3), lane.Answer{Mined: pos == lane.Pack(3, 2), Via: lane.ViaRow}
	}})

	c = got[*child.TxIDChainHash()]
	require.Nil(t, c.Tx.TxInpoints)
	require.True(t, c.Asked)
	require.Equal(t, lane.Answer{Mined: true, Via: lane.ViaRow}, c.Answer, "the answer its parents were left by comes back on the record")
	require.Equal(t, []uint64{lane.Pack(3, 1)}, c.ParentLanePositions)
	require.Nil(t, got[*mined.TxIDChainHash()].Tx.BlockIDs)
	require.NotNil(t, got[*parent.TxIDChainHash()].Tx.TxInpoints)
}
