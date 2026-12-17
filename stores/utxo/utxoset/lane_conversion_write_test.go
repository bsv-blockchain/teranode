package utxoset

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/url"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

// laneConversionPool opens the conversion's pool on a test store's database.
func laneConversionPool(t *testing.T, ctx context.Context, s *Store) *pgxpool.Pool {
	t.Helper()

	dsn, ok := storeDSNs.Load(s)
	require.True(t, ok)
	storeURL, err := url.Parse(dsn.(string))
	require.NoError(t, err)

	pool, err := OpenLaneConversionPool(ctx, storeURL)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	return pool
}

// positionsOf is every lane position a table holds for a transaction, NULL as lane.None.
func positionsOf(t *testing.T, ctx context.Context, s *Store, table string, tx *bt.Tx) []uint64 {
	t.Helper()

	rows, err := s.pool.Query(ctx, `SELECT lane_position FROM `+table+` WHERE txid = $1`, tx.TxIDChainHash()[:])
	require.NoError(t, err)

	defer rows.Close()

	var out []uint64

	for rows.Next() {
		var p *int64
		require.NoError(t, rows.Scan(&p))

		if p == nil {
			out = append(out, lane.None)
		} else {
			out = append(out, lane.FromSigned(*p))
		}
	}

	require.NoError(t, rows.Err())

	return out
}

// copyOf is a record table's parent copy for a transaction; nil when it holds none.
func copyOf(t *testing.T, ctx context.Context, s *Store, table string, tx *bt.Tx) []uint64 {
	t.Helper()

	var b []byte
	require.NoError(t, s.pool.QueryRow(ctx, `SELECT parent_lane_positions FROM `+table+` WHERE txid = $1`, tx.TxIDChainHash()[:]).Scan(&b))

	if b == nil {
		return nil
	}

	positions, _, err := lane.ReadPositions(b, len(b)/lane.PositionSize)
	require.NoError(t, err)

	return positions
}

// The conversion writes a position on each record and journal row of a transaction that holds none,
// never over one a row holds, and leaves the unspent outputs; run again, it writes nothing.
func TestWriteLanePositionsUtxoset(t *testing.T) {
	// Sequential: it sets LaneConversionBatch, which parallel tests read.
	s, ctx := newLaneCopyStore(t)
	pool := laneConversionPool(t, ctx, s)

	mined := utxo.MinedBlockInfo{BlockID: 11, BlockHeight: 100, OnLongestChain: true}
	parent, minedTx, kept := mkTx(t, 2, 5_000), mkTx(t, 1, 6_000), mkTx(t, 1, 7_000)

	_, err := s.Create(ctx, parent, 100)
	require.NoError(t, err)
	_, err = s.Create(ctx, minedTx, 100, utxo.WithMinedBlockInfo(mined))
	require.NoError(t, err)
	_, err = s.Create(ctx, kept, 100, utxo.WithLanePosition(lane.Pack(3, 5)))
	require.NoError(t, err)

	// Spending the parent's first output moves it to the spend journal.
	_, _, err = s.SpendAndCreate(ctx, childOf(t, parent, 0), 101)
	require.NoError(t, err)

	items := []LanePosition{
		{TxID: *parent.TxIDChainHash(), Position: lane.Pack(lane.BackfillLane, 2)},
		{TxID: *minedTx.TxIDChainHash(), Position: lane.Pack(lane.BackfillLane, 3)},
		{TxID: *kept.TxIDChainHash(), Position: lane.Pack(lane.BackfillLane, 4)},
	}

	_, err = WriteLanePositions(ctx, pool, append(append([]LanePosition(nil), items...), LanePosition{TxID: chainhash.Hash{1}, Position: lane.Pack(3, 0)}))
	require.Error(t, err, "a value that is not a position is refused")
	require.Equal(t, []uint64{lane.None}, positionsOf(t, ctx, s, "tx_ident", parent), "and nothing was written")

	LaneConversionBatch = 2
	t.Cleanup(func() { LaneConversionBatch = 5_000 })

	counts, err := WriteLanePositions(ctx, pool, items)
	require.NoError(t, err)
	require.Equal(t, LaneWriteCounts{"tx_ident": 1, "tx_mined": 1, "preserved_parent": 0, "spend_journal": 1}, counts)

	require.Equal(t, []uint64{lane.Pack(lane.BackfillLane, 2)}, positionsOf(t, ctx, s, "tx_ident", parent))
	require.Equal(t, []uint64{lane.Pack(lane.BackfillLane, 2)}, positionsOf(t, ctx, s, "spend_journal", parent))
	require.Equal(t, []uint64{lane.None}, positionsOf(t, ctx, s, "utxo", parent), "the unspent outputs are left")
	require.Equal(t, []uint64{lane.Pack(lane.BackfillLane, 3)}, positionsOf(t, ctx, s, "tx_mined", minedTx))
	require.Equal(t, []uint64{lane.Pack(3, 5)}, positionsOf(t, ctx, s, "tx_ident", kept), "a held position stays")

	counts, err = WriteLanePositions(ctx, pool, items)
	require.NoError(t, err)
	require.Equal(t, LaneWriteCounts{"tx_ident": 0, "tx_mined": 0, "preserved_parent": 0, "spend_journal": 0}, counts, "a second run writes nothing")

	// Sixteen transactions over eight leaves: each takes its own position, not its leaf group's first.
	var many []LanePosition

	byTx := map[*bt.Tx]uint64{}

	for i := 0; i < 16; i++ {
		tx := mkTx(t, 1, uint64(10_000+i))
		_, err = s.Create(ctx, tx, 100)
		require.NoError(t, err)

		byTx[tx] = lane.Pack(lane.BackfillLane, uint64(10+i))
		many = append(many, LanePosition{TxID: *tx.TxIDChainHash(), Position: byTx[tx]})
	}

	LaneConversionBatch = 5_000

	counts, err = WriteLanePositions(ctx, pool, many)
	require.NoError(t, err)
	require.Equal(t, int64(16), counts["tx_ident"])

	for tx, pos := range byTx {
		require.Equal(t, []uint64{pos}, positionsOf(t, ctx, s, "tx_ident", tx))
	}
}

// The conversion writes a record's parent copy from its inpoints when every parent has rows holding
// one position, and leaves a row without inpoints, a coinbase and a row whose parent has none or two.
func TestFillLaneParentCopiesUtxoset(t *testing.T) {
	// Sequential: it sets LaneConversionBatch, which parallel tests read.
	s, ctx := newLaneCopyStore(t)
	pool := laneConversionPool(t, ctx, s)

	parent, split, absent := mkTx(t, 3, 5_000), mkTx(t, 1, 6_000), mkTx(t, 1, 7_000)

	_, err := s.Create(ctx, parent, 100, utxo.WithLanePosition(lane.Pack(3, 5)))
	require.NoError(t, err)
	// split's identity row and its unspent output hold different positions.
	_, err = s.Create(ctx, split, 100, utxo.WithLanePosition(lane.Pack(3, 6)))
	require.NoError(t, err)
	_, err = s.pool.Exec(ctx, `UPDATE utxo SET lane_position = $1 WHERE txid = $2`, lane.ToSigned(lane.Pack(3, 7)), split.TxIDChainHash()[:])
	require.NoError(t, err)

	child, belowCheckpoint, ofSplit, ofAbsent := childOf(t, parent, 0), childOf(t, parent, 1), childOf(t, split, 0), childOf(t, absent, 0)
	for _, tx := range []*bt.Tx{child, belowCheckpoint, ofSplit, ofAbsent} {
		_, err = s.Create(ctx, tx, 101)
		require.NoError(t, err)
	}

	// child is mined in two blocks; its block 12 containment row lost its inpoints, as a block-path
	// row has none, and its block 11 row keeps them.
	for _, id := range []uint32{11, 12} {
		_, err = s.SetMinedMulti(ctx, hashes(child), utxo.MinedBlockInfo{BlockID: id, BlockHeight: 90 + id, OnLongestChain: true})
		require.NoError(t, err)
	}

	_, err = s.pool.Exec(ctx, `UPDATE tx_mined SET parent_lane_positions = NULL WHERE txid = $1`, child.TxIDChainHash()[:])
	require.NoError(t, err)
	_, err = s.pool.Exec(ctx, `UPDATE tx_mined SET tx_inpoints = NULL WHERE txid = $1 AND block_id = 12`, child.TxIDChainHash()[:])
	require.NoError(t, err)
	_, err = s.pool.Exec(ctx, `UPDATE tx_ident SET tx_inpoints = NULL, parent_lane_positions = NULL WHERE txid = $1`, belowCheckpoint.TxIDChainHash()[:])
	require.NoError(t, err)

	_, err = s.pool.Exec(ctx, `UPDATE tx_ident SET parent_lane_positions = NULL WHERE txid = ANY($1)`,
		[][]byte{child.TxIDChainHash()[:], ofSplit.TxIDChainHash()[:], ofAbsent.TxIDChainHash()[:]})
	require.NoError(t, err)

	coinbase := mkCoinbase(t, 12_000)
	_, err = s.Create(ctx, coinbase, 100)
	require.NoError(t, err)

	LaneConversionBatch = 2
	t.Cleanup(func() { LaneConversionBatch = 5_000 })

	// A copy that needs the marker is refused without a writer for its genesis row.
	_, err = FillLaneParentCopies(ctx, pool, nil)
	require.ErrorContains(t, err, "no writer for its genesis row")
	require.Nil(t, copyOf(t, ctx, s, "tx_ident", ofAbsent))

	sentinelRows := 0
	sentinel := func(context.Context) error {
		sentinelRows++
		return nil
	}

	fill, err := FillLaneParentCopies(ctx, pool, sentinel)
	require.NoError(t, err)
	// Parents with no rows get the marker: ofAbsent's, and those of parent and split themselves,
	// which the store never held.
	require.Equal(t, ParentCopyFill{Written: 5, Marked: 3, ParentsDiffer: 1}, fill)
	require.Equal(t, 1, sentinelRows, "the genesis row is written once, before the first marked copy")

	marker := lane.Pack(lane.BackfillLane, lane.BackfillSlotSentinel)
	require.Equal(t, []uint64{marker}, copyOf(t, ctx, s, "tx_ident", ofAbsent))
	require.Equal(t, []uint64{lane.Pack(3, 5)}, copyOf(t, ctx, s, "tx_ident", child))

	var withInpoints, without []byte
	require.NoError(t, s.pool.QueryRow(ctx, `SELECT (SELECT parent_lane_positions FROM tx_mined WHERE txid = $1 AND block_id = 11),
		(SELECT parent_lane_positions FROM tx_mined WHERE txid = $1 AND block_id = 12)`, child.TxIDChainHash()[:]).Scan(&withInpoints, &without))
	require.Equal(t, lane.AppendPosition(nil, lane.Pack(3, 5)), withInpoints)
	require.Nil(t, without, "a row without inpoints is left, beside its transaction's row with them")
	require.Nil(t, copyOf(t, ctx, s, "tx_ident", belowCheckpoint))
	require.Nil(t, copyOf(t, ctx, s, "tx_ident", ofSplit))
	require.Nil(t, copyOf(t, ctx, s, "tx_ident", coinbase), "a coinbase needs no copy")

	fill, err = FillLaneParentCopies(ctx, pool, sentinel)
	require.NoError(t, err)
	require.Equal(t, ParentCopyFill{ParentsDiffer: 1}, fill, "a second run writes nothing")
	require.Equal(t, 1, sentinelRows)

	// Sixteen children over eight leaves, each of a parent with its own position: each takes its own
	// parent's copy, not its leaf group's first.
	LaneConversionBatch = 5_000
	want := map[*bt.Tx]uint64{}

	for i := 0; i < 16; i++ {
		p := mkTx(t, 1, uint64(20_000+i))
		_, err = s.Create(ctx, p, 100, utxo.WithLanePosition(lane.Pack(3, uint64(100+i))))
		require.NoError(t, err)

		c := childOf(t, p, 0)
		_, err = s.Create(ctx, c, 101)
		require.NoError(t, err)
		_, err = s.pool.Exec(ctx, `UPDATE tx_ident SET parent_lane_positions = NULL WHERE txid = $1`, c.TxIDChainHash()[:])
		require.NoError(t, err)

		want[c] = lane.Pack(3, uint64(100+i))
	}

	fill, err = FillLaneParentCopies(ctx, pool, sentinel)
	require.NoError(t, err)
	// The sixteen parents' own copies take the marker, since their inputs name no stored transaction.
	require.Equal(t, int64(32), fill.Written)
	require.Equal(t, int64(16), fill.Marked)

	for c, pos := range want {
		require.Equal(t, []uint64{pos}, copyOf(t, ctx, s, "tx_ident", c))
	}

	// Inpoints that do not decode give no copy, and neither does a parent whose rows exist but hold
	// no position: the marker is only for a parent with no rows.
	faulty := childOf(t, mkTx(t, 1, 30_000), 0)
	_, err = s.Create(ctx, faulty, 101)
	require.NoError(t, err)
	_, err = s.pool.Exec(ctx, `UPDATE tx_ident SET tx_inpoints = '\x05'::bytea, parent_lane_positions = NULL WHERE txid = $1`, faulty.TxIDChainHash()[:])
	require.NoError(t, err)

	unnumbered := mkTx(t, 1, 31_000)
	_, err = s.Create(ctx, unnumbered, 100)
	require.NoError(t, err)
	_, err = s.pool.Exec(ctx, `UPDATE tx_ident SET parent_lane_positions = $2 WHERE txid = $1`, unnumbered.TxIDChainHash()[:], lane.AppendPosition(nil, marker))
	require.NoError(t, err)

	ofUnnumbered := childOf(t, unnumbered, 0)
	_, err = s.Create(ctx, ofUnnumbered, 101)
	require.NoError(t, err)
	_, err = s.pool.Exec(ctx, `UPDATE tx_ident SET parent_lane_positions = NULL WHERE txid = $1`, ofUnnumbered.TxIDChainHash()[:])
	require.NoError(t, err)

	fill, err = FillLaneParentCopies(ctx, pool, sentinel)
	require.NoError(t, err)
	require.Equal(t, int64(1), fill.InpointsFaulty)
	require.Equal(t, int64(1), fill.ParentNoPosition)
	require.Zero(t, fill.Written)
	require.Nil(t, copyOf(t, ctx, s, "tx_ident", faulty))
	require.Nil(t, copyOf(t, ctx, s, "tx_ident", ofUnnumbered))
}

// The coin step gives each unspent output of a source's transaction its position, never over one it
// holds, and writes nothing run again. It stops before a partition when free disk is below its
// limit, and puts max_wal_size back after every run, also one an earlier killed run left lowered.
func TestWriteLaneCoinPositionsUtxoset(t *testing.T) {
	// Sequential: it swaps the max_wal_size statements, which parallel tests run.
	s, ctx := newLaneCopyStore(t)
	pool := laneConversionPool(t, ctx, s)

	// Four outputs, so the last ones sit past the first round of three line pointers a page.
	numbered, kept := mkTx(t, 4, 5_000), mkTx(t, 2, 6_000)
	_, err := s.Create(ctx, numbered, 100)
	require.NoError(t, err)
	_, err = s.Create(ctx, kept, 100, utxo.WithLanePosition(lane.Pack(3, 5)))
	require.NoError(t, err)

	positions := map[chainhash.Hash]uint64{
		*numbered.TxIDChainHash(): lane.Pack(lane.BackfillLane, 2),
		*kept.TxIDChainHash():     lane.Pack(lane.BackfillLane, 3),
	}
	source := func(leaf int16, emit func(chainhash.Hash, uint64) error) error {
		for txid, p := range positions {
			if LeafFor(txid[:]) == leaf {
				if err := emit(txid, p); err != nil {
					return err
				}
			}
		}

		return nil
	}

	// Above the step's 4GB, set with ALTER SYSTEM as an operator might, so the step lowers it and sets
	// it back rather than resetting it.
	setWal := func(q string) {
		t.Helper()
		_, err := pool.Exec(ctx, q)
		require.NoError(t, err)
		_, err = pool.Exec(ctx, `SELECT pg_reload_conf()`)
		require.NoError(t, err)
	}

	setWal(`ALTER SYSTEM SET max_wal_size = '8GB'`)
	t.Cleanup(func() { setWal(`ALTER SYSTEM RESET max_wal_size`) })

	walSize := func() string {
		var v string
		require.NoError(t, pool.QueryRow(ctx, `SHOW max_wal_size`).Scan(&v))

		return v
	}
	require.Eventually(t, func() bool {
		var v string
		require.NoError(t, pool.QueryRow(ctx, `SHOW max_wal_size`).Scan(&v))

		return v == "8GB"
	}, 10*time.Second, 50*time.Millisecond)

	original := walSize()

	walBack := func() {
		t.Helper()
		require.Eventually(t, func() bool { return walSize() == original }, 10*time.Second, 50*time.Millisecond, "max_wal_size is put back")

		var recorded bool
		require.NoError(t, pool.QueryRow(ctx, `SELECT to_regclass('lane_conversion_wal_setting') IS NOT NULL`).Scan(&recorded))
		require.False(t, recorded, "and its record forgotten")
	}

	free := uint64(100 << 30)
	var out bytes.Buffer
	opts := CoinWriteOptions{MinFree: 20 << 30, Out: &out, FreeDisk: func(context.Context) (uint64, string, error) { return free, "/data", nil }}

	// Low disk: stopped before the first partition, nothing written.
	free = 19 << 30
	n, err := WriteLaneCoinPositions(ctx, pool, source, opts)
	require.ErrorContains(t, err, "stopped before partition 0: free disk 19 GiB at /data is below 20 GiB")
	require.Zero(t, n)
	require.Equal(t, []uint64{lane.None, lane.None, lane.None, lane.None}, positionsOf(t, ctx, s, "utxo", numbered))
	walBack()

	// A free disk it cannot read, and a value that is not a position, stop the step with nothing written.
	free = 100 << 30
	broken := opts
	broken.FreeDisk = func(context.Context) (uint64, string, error) { return 0, "", errors.NewStorageError("disk unreadable") }
	_, err = WriteLaneCoinPositions(ctx, pool, source, broken)
	require.ErrorContains(t, err, "disk unreadable")
	walBack()

	positions[*numbered.TxIDChainHash()] = lane.Pack(3, 0)
	_, err = WriteLaneCoinPositions(ctx, pool, source, opts)
	require.ErrorContains(t, err, "position of "+numbered.TxIDChainHash().String())
	require.Equal(t, []uint64{lane.None, lane.None, lane.None, lane.None}, positionsOf(t, ctx, s, "utxo", numbered))
	walBack()

	positions[*numbered.TxIDChainHash()] = lane.Pack(lane.BackfillLane, 2)
	free = 100 << 30
	out.Reset()
	n, err = WriteLaneCoinPositions(ctx, pool, source, opts)
	require.NoError(t, err, out.String())
	require.Equal(t, int64(4), n)
	require.Contains(t, out.String(), "coins: partition 0: free disk 100 GiB at /data")
	require.Contains(t, out.String(), "max_wal_size lowered from 8GB to 4GB")
	require.Equal(t, []uint64{lane.Pack(lane.BackfillLane, 2), lane.Pack(lane.BackfillLane, 2), lane.Pack(lane.BackfillLane, 2), lane.Pack(lane.BackfillLane, 2)}, positionsOf(t, ctx, s, "utxo", numbered))
	require.Equal(t, []uint64{lane.Pack(3, 5), lane.Pack(3, 5)}, positionsOf(t, ctx, s, "utxo", kept), "a held position stays")
	walBack()

	// An earlier run killed while max_wal_size was lowered left its record: this run puts that back.
	_, err = pool.Exec(ctx, `CREATE TABLE lane_conversion_wal_setting (id int PRIMARY KEY, setting text NOT NULL, from_alter_system bool NOT NULL)`)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `INSERT INTO lane_conversion_wal_setting VALUES (1, $1, true)`, original)
	require.NoError(t, err)
	setWal(`ALTER SYSTEM SET max_wal_size = '4GB'`)

	out.Reset()
	n, err = WriteLaneCoinPositions(ctx, pool, source, opts)
	require.NoError(t, err, out.String())
	require.Zero(t, n, "a second run writes nothing")
	require.Contains(t, out.String(), "an earlier run left max_wal_size lowered")
	walBack()

	// The coin step gives its connections back with the pool's settings.
	func() {
		conns := make([]*pgxpool.Conn, 0, pool.Config().MaxConns)

		defer func() {
			for _, conn := range conns {
				conn.Release()
			}
		}()

		for range pool.Config().MaxConns {
			conn, aErr := pool.Acquire(ctx)
			require.NoError(t, aErr)

			conns = append(conns, conn)

			var lockTimeout, hashJoin string
			require.NoError(t, conn.QueryRow(ctx, `SELECT current_setting('lock_timeout'), current_setting('enable_hashjoin')`).Scan(&lockTimeout, &hashJoin))
			require.Equal(t, "10s", lockTimeout)
			require.Equal(t, "on", hashJoin)
		}
	}()

	// A run with no coin to write drops a coin positions table and puts back what a killed run left,
	// and with neither changes nothing.
	_, err = pool.Exec(ctx, `CREATE TABLE lane_conversion_coin_positions (txid bytea PRIMARY KEY, pos bigint NOT NULL)`)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `CREATE TABLE lane_conversion_wal_setting (id int PRIMARY KEY, setting text NOT NULL, from_alter_system bool NOT NULL)`)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `INSERT INTO lane_conversion_wal_setting VALUES (1, $1, true)`, original)
	require.NoError(t, err)
	setWal(`ALTER SYSTEM SET max_wal_size = '4GB'`)

	out.Reset()
	require.NoError(t, RecoverLaneCoinStep(ctx, pool, &out))
	require.Contains(t, out.String(), "max_wal_size put back to "+original)
	walBack()

	var left bool
	require.NoError(t, pool.QueryRow(ctx, `SELECT to_regclass('lane_conversion_coin_positions') IS NOT NULL`).Scan(&left))
	require.False(t, left, "the coin positions table is dropped")

	// A put-back run again, after its reply was lost, finds the record already dropped.
	again, err := pool.Acquire(ctx)
	require.NoError(t, err)
	err = putBackWalSize(ctx, again, original, true, &out)
	again.Release()
	require.NoError(t, err)
	walBack()

	out.Reset()
	require.NoError(t, RecoverLaneCoinStep(ctx, pool, &out))
	require.Empty(t, out.String())
	walBack()

	// A record created but never written, by a run killed before it lowered anything, is dropped.
	_, err = pool.Exec(ctx, `CREATE TABLE lane_conversion_wal_setting (id int PRIMARY KEY, setting text NOT NULL, from_alter_system bool NOT NULL)`)
	require.NoError(t, err)
	require.NoError(t, RecoverLaneCoinStep(ctx, pool, &out))
	walBack()

	// A user missing any one of the three grants (seeing where max_wal_size was set, changing it,
	// reloading) is refused before anything changes; given all three, it puts back the operator's
	// ALTER SYSTEM value.
	none := func(int16, func(chainhash.Hash, uint64) error) error { return nil }

	for missing := range laneWalGrants {
		rolePool := laneConversionRolePool(t, ctx, s, pool)
		rolePool.grant(t, ctx, pool, missing)

		_, err = WriteLaneCoinPositions(ctx, rolePool.pool, none, opts)
		require.ErrorContains(t, err, "nothing was changed", "without %s", laneWalGrants[missing])
		require.Equal(t, "8GB", walSize(), "without %s", laneWalGrants[missing])
		walBack()
	}

	// A reload that fails after ALTER SYSTEM puts the operator's value back in the file at once.
	laneWalReloadSQL = "SELECT pg_reload_conf_missing()"
	_, err = WriteLaneCoinPositions(ctx, pool, none, opts)
	laneWalReloadSQL = "SELECT pg_reload_conf()"
	require.ErrorContains(t, err, "reload the configuration")

	var inFile string
	require.NoError(t, pool.QueryRow(ctx, `SELECT setting FROM pg_file_settings WHERE name = 'max_wal_size' AND sourcefile LIKE '%postgresql.auto.conf' ORDER BY seqno DESC LIMIT 1`).Scan(&inFile))
	require.Equal(t, "8GB", inFile, "the lowered value is not left for a later reload")
	walBack()

	// So does a reload that returns false, as it does when the server could not be signalled.
	laneWalReloadSQL = "SELECT false"
	_, err = WriteLaneCoinPositions(ctx, pool, none, opts)
	laneWalReloadSQL = "SELECT pg_reload_conf()"
	require.ErrorContains(t, err, "returned false")
	require.NoError(t, pool.QueryRow(ctx, `SELECT setting FROM pg_file_settings WHERE name = 'max_wal_size' AND sourcefile LIKE '%postgresql.auto.conf' ORDER BY seqno DESC LIMIT 1`).Scan(&inFile))
	require.Equal(t, "8GB", inFile)
	walBack()

	// A put-back whose reload returns false keeps the record, so the next run puts the value back.
	lanePutBackReloadSQL = "SELECT false"
	_, err = WriteLaneCoinPositions(ctx, pool, none, opts)
	lanePutBackReloadSQL = "SELECT pg_reload_conf()"
	require.ErrorContains(t, err, "returned false")

	var recordKept bool
	require.NoError(t, pool.QueryRow(ctx, `SELECT to_regclass('lane_conversion_wal_setting') IS NOT NULL`).Scan(&recordKept))
	require.True(t, recordKept, "the recorded max_wal_size is kept for the next run")

	out.Reset()
	require.NoError(t, RecoverLaneCoinStep(ctx, pool, &out))
	require.Contains(t, out.String(), "max_wal_size put back to 8GB")
	walBack()

	// An ALTER SYSTEM that wrote the lowered value but returned an error, as a lost reply leaves it,
	// is undone too.
	_, err = pool.Exec(ctx, `ALTER SYSTEM SET max_wal_size = '4GB'`) // written, not reloaded
	require.NoError(t, err)
	laneWalLowerSQL = "SELECT pg_alter_missing()"
	_, err = WriteLaneCoinPositions(ctx, pool, none, opts)
	laneWalLowerSQL = "ALTER SYSTEM SET max_wal_size = '" + laneCoinWalSize + "'"
	require.ErrorContains(t, err, "lower max_wal_size")
	require.NoError(t, pool.QueryRow(ctx, `SELECT setting FROM pg_file_settings WHERE name = 'max_wal_size' AND sourcefile LIKE '%postgresql.auto.conf' ORDER BY seqno DESC LIMIT 1`).Scan(&inFile))
	require.Equal(t, "8GB", inFile)
	walBack()

	// So is one whose connection closes during the put-back, on a fresh connection.
	laneWalReloadSQL = "SELECT pg_reload_conf_missing()"
	lanePutBackStarting = func(c *pgxpool.Conn) {
		pid := c.Conn().PgConn().PID()
		_, tErr := pool.Exec(context.Background(), `SELECT pg_terminate_backend($1, 5000)`, int32(pid))
		require.NoError(t, tErr)
	}
	out.Reset()
	_, err = WriteLaneCoinPositions(ctx, pool, none, opts)
	laneWalReloadSQL, lanePutBackStarting = "SELECT pg_reload_conf()", func(*pgxpool.Conn) {}
	require.ErrorContains(t, err, "reload the configuration")
	require.Contains(t, out.String(), "max_wal_size put back to 8GB")
	require.NoError(t, pool.QueryRow(ctx, `SELECT setting FROM pg_file_settings WHERE name = 'max_wal_size' AND sourcefile LIKE '%postgresql.auto.conf' ORDER BY seqno DESC LIMIT 1`).Scan(&inFile))
	require.Equal(t, "8GB", inFile)
	walBack()

	// A reload whose connection closes under it, as a cancel can close it, is undone on a fresh
	// connection, also from a pool of one connection.
	dsn, ok := storeDSNs.Load(s)
	require.True(t, ok)
	oneCfg, err := pgxpool.ParseConfig(dsn.(string))
	require.NoError(t, err)
	oneCfg.MaxConns = 1
	onePool, err := pgxpool.NewWithConfig(ctx, oneCfg)
	require.NoError(t, err)
	t.Cleanup(onePool.Close)

	for _, p := range []*pgxpool.Pool{pool, onePool} {
		laneWalReloadSQL = "SELECT pg_sleep(30)"
		killed := make(chan error, 1)
		go func() {
			var n int64
			for i := 0; i < 200 && n == 0; i++ {
				time.Sleep(25 * time.Millisecond)
				if err := pool.QueryRow(context.Background(), `SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE query = 'SELECT pg_sleep(30)' AND pid <> pg_backend_pid()`).Scan(&n); err != nil {
					killed <- err
					return
				}
			}
			killed <- nil
		}()
		out.Reset()
		_, err = WriteLaneCoinPositions(ctx, p, none, opts)
		laneWalReloadSQL = "SELECT pg_reload_conf()"
		require.NoError(t, <-killed)
		require.ErrorContains(t, err, "reload the configuration")
		require.Contains(t, out.String(), "max_wal_size put back to 8GB", "max conns %d", p.Config().MaxConns)
		require.NoError(t, pool.QueryRow(ctx, `SELECT setting FROM pg_file_settings WHERE name = 'max_wal_size' AND sourcefile LIKE '%postgresql.auto.conf' ORDER BY seqno DESC LIMIT 1`).Scan(&inFile))
		require.Equal(t, "8GB", inFile)
		walBack()
	}

	rolePool := laneConversionRolePool(t, ctx, s, pool)
	rolePool.grant(t, ctx, pool, -1)

	out.Reset()
	_, err = WriteLaneCoinPositions(ctx, rolePool.pool, none, opts)
	require.NoError(t, err, out.String())
	require.Contains(t, out.String(), "max_wal_size lowered from 8GB to 4GB")
	walBack()

	// At or below 4GB, the step leaves it.
	setWal(`ALTER SYSTEM SET max_wal_size = '4GB'`)
	require.Eventually(t, func() bool { return walSize() == "4GB" }, 10*time.Second, 50*time.Millisecond)

	out.Reset()
	_, err = WriteLaneCoinPositions(ctx, pool, none, opts)
	require.NoError(t, err, out.String())
	require.Contains(t, out.String(), "max_wal_size is 4GB, no higher than 4GB, so it is left")
}

// roleConversionPool is a conversion pool logged in as a role of its own, granted only CREATE on
// the schema until grant gives it what the coin step's max_wal_size change needs.
type roleConversionPool struct {
	pool *pgxpool.Pool
	role string
}

func laneConversionRolePool(t *testing.T, ctx context.Context, s *Store, admin *pgxpool.Pool) roleConversionPool {
	t.Helper()

	role := fmt.Sprintf("lane_conv_%d", time.Now().UnixNano())
	for _, q := range []string{`CREATE ROLE ` + role + ` LOGIN PASSWORD 'conv'`, `GRANT CREATE ON SCHEMA public TO ` + role} {
		_, err := admin.Exec(ctx, q)
		require.NoError(t, err)
	}

	t.Cleanup(func() {
		for _, q := range []string{`DROP OWNED BY ` + role, `DROP ROLE ` + role} {
			_, _ = admin.Exec(context.Background(), q)
		}
	})

	dsn, ok := storeDSNs.Load(s)
	require.True(t, ok)
	roleURL, err := url.Parse(dsn.(string))
	require.NoError(t, err)
	roleURL.User = url.UserPassword(role, "conv")

	pool, err := OpenLaneConversionPool(ctx, roleURL)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	return roleConversionPool{pool: pool, role: role}
}

// laneWalGrants are what the coin step's max_wal_size change needs, short of a superuser.
var laneWalGrants = []string{
	`pg_read_all_settings`,
	`ALTER SYSTEM ON PARAMETER max_wal_size`,
	`EXECUTE ON FUNCTION pg_reload_conf()`,
}

// grant gives the role every laneWalGrants entry except the one at index skip (-1 skips none).
func (r roleConversionPool) grant(t *testing.T, ctx context.Context, admin *pgxpool.Pool, skip int) {
	t.Helper()

	for i, g := range laneWalGrants {
		if i == skip {
			continue
		}

		_, err := admin.Exec(ctx, `GRANT `+g+` TO `+r.role)
		require.NoError(t, err)
	}
}

// Each conversion write given a cancelled context fails with nothing written, a database it cannot
// reach is refused when the pool opens, and free disk is read here or refused naming the host.
func TestLaneConversionWritesFailWithoutWriting(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newLaneCopyStore(t)
	pool := laneConversionPool(t, ctx, s)

	tx := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, tx, 100)
	require.NoError(t, err)

	cancelled, cancel := context.WithCancel(ctx)
	cancel()

	_, err = WriteLanePositions(cancelled, pool, []LanePosition{{TxID: *tx.TxIDChainHash(), Position: lane.Pack(lane.BackfillLane, 2)}})
	require.Error(t, err)
	_, err = FillLaneParentCopies(cancelled, pool, nil)
	require.Error(t, err)
	_, err = heldLanePositions(cancelled, pool, map[chainhash.Hash]struct{}{*tx.TxIDChainHash(): {}})
	require.Error(t, err)
	_, err = WriteLaneCoinPositions(cancelled, pool, func(int16, func(chainhash.Hash, uint64) error) error { return nil }, CoinWriteOptions{Out: io.Discard})
	require.Error(t, err)
	require.Error(t, RecoverLaneCoinStep(cancelled, pool, io.Discard))
	_, _, err = DatabaseFreeDisk(pool)(cancelled)
	require.Error(t, err)

	require.Equal(t, []uint64{lane.None}, positionsOf(t, ctx, s, "tx_ident", tx))
	require.Equal(t, []uint64{lane.None}, positionsOf(t, ctx, s, "utxo", tx))

	unreachable, err := url.Parse("postgres://conv:conv@127.0.0.1:1/conv?connect_timeout=2")
	require.NoError(t, err)
	_, err = OpenLaneConversionPool(ctx, unreachable)
	require.ErrorContains(t, err, "reach the database")

	unparsable, err := url.Parse("postgres://127.0.0.1:1/conv?pool_max_conns=many")
	require.NoError(t, err)
	_, err = OpenLaneConversionPool(ctx, unparsable)
	require.ErrorContains(t, err, "parse dsn")

	// The test database may run in a container, whose directories this host does not have.
	free, where, err := DatabaseFreeDisk(pool)(ctx)
	if err != nil {
		require.ErrorContains(t, err, "run the conversion on the database's host")
	} else {
		require.NotEmpty(t, where)
		require.NotZero(t, free)
	}
}
