package utxoset

import (
	"context"
	"net/url"
	"testing"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lane/audit"
	"github.com/stretchr/testify/require"
)

// One record per kind the utxoset audit counts, written by the store's own creates and then edited
// where a create cannot make the kind. Block 11 is the main chain; 99 is not.
func TestAuditLaneCoverageCountsEveryKindUtxoset(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newLaneStore(t)
	require.NoError(t, s.PrepareLaneSchema(ctx))

	// A store writes the columns it found when it opened, so open it again to write the new ones.
	s = reopenWithFlag(t, s, true)

	mainTx, unminedTx, offTx, identTx, cbTx := mkTx(t, 2, 5_000), mkTx(t, 1, 6_000), mkTx(t, 3, 7_000), mkTx(t, 4, 8_000), mkTx(t, 5, 9_000)
	strayCoinbase, preservedOnly := mkTx(t, 6, 9_500), mkTx(t, 7, 9_700)

	_, err := s.Create(ctx, mainTx, 100, utxo.WithLanePosition(lane.Pack(3, 5)),
		utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 11, BlockHeight: 100, OnLongestChain: true}))
	require.NoError(t, err)
	_, err = s.Create(ctx, unminedTx, 100)
	require.NoError(t, err)
	// Created unmined, then mined: its identity row stays, with its blocks named in tx_mined.
	_, err = s.Create(ctx, identTx, 100, utxo.WithLanePosition(lane.Pack(3, 13)))
	require.NoError(t, err)
	_, err = s.SetMinedMulti(ctx, hashes(identTx), utxo.MinedBlockInfo{BlockID: 11, BlockHeight: 100, OnLongestChain: true})
	require.NoError(t, err)
	// The same, as a coinbase in lane 254 at block 11's position; no create makes one, so edit it.
	_, err = s.Create(ctx, cbTx, 100)
	require.NoError(t, err)
	_, err = s.SetMinedMulti(ctx, hashes(cbTx), utxo.MinedBlockInfo{BlockID: 11, BlockHeight: 100, OnLongestChain: true})
	require.NoError(t, err)
	// A duplicate coinbase: block 12 holds it too, and its row keeps block 11's position.
	_, err = s.SetMinedMulti(ctx, hashes(cbTx), utxo.MinedBlockInfo{BlockID: 12, BlockHeight: 101, OnLongestChain: true})
	require.NoError(t, err)

	for _, table := range []string{"tx_ident", "tx_mined"} {
		_, err = s.pool.Exec(ctx, `UPDATE `+table+` SET flags = flags | $1, lane_position = $2 WHERE txid = $3`,
			FlagCoinbase, lane.ToSigned(lane.CoinbasePosition(11)), cbTx.TxIDChainHash()[:])
		require.NoError(t, err)
	}

	// The duplicate coinbase's preserved copy is for block 12 and still names block 11.
	_, err = s.pool.Exec(ctx, `INSERT INTO preserved_parent (txid, mined_height, block_id, subtree_idx, created_height, flags, preserve_until, lane_position)
		VALUES ($1, 101, 12, 0, 101, $2, 1000, $3)`, cbTx.TxIDChainHash()[:], FlagCoinbase, lane.ToSigned(lane.CoinbasePosition(11)))
	require.NoError(t, err)

	// A duplicate coinbase whose block-11 row survives only in preserved_parent.
	_, err = s.Create(ctx, preservedOnly, 101, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 12, BlockHeight: 101, OnLongestChain: true}))
	require.NoError(t, err)
	_, err = s.pool.Exec(ctx, `UPDATE tx_mined SET flags = flags | $1, lane_position = $2 WHERE txid = $3`,
		FlagCoinbase, lane.ToSigned(lane.CoinbasePosition(11)), preservedOnly.TxIDChainHash()[:])
	require.NoError(t, err)
	_, err = s.pool.Exec(ctx, `INSERT INTO preserved_parent (txid, mined_height, block_id, subtree_idx, created_height, flags, preserve_until, lane_position)
		VALUES ($1, 100, 11, 0, 100, $2, 1000, $3)`, preservedOnly.TxIDChainHash()[:], FlagCoinbase, lane.ToSigned(lane.CoinbasePosition(11)))
	require.NoError(t, err)

	// An unmined coinbase whose identity row names block 13, which holds no copy of it: a fault.
	_, err = s.Create(ctx, strayCoinbase, 100)
	require.NoError(t, err)
	_, err = s.pool.Exec(ctx, `UPDATE tx_ident SET flags = flags | $1, lane_position = $2 WHERE txid = $3`,
		FlagCoinbase, lane.ToSigned(lane.CoinbasePosition(13)), strayCoinbase.TxIDChainHash()[:])
	require.NoError(t, err)

	// The identity row's position differs from its tx_mined copy's, and only the copy's is in the map.
	_, err = s.pool.Exec(ctx, `UPDATE tx_ident SET lane_position = $1 WHERE txid = $2`, lane.ToSigned(lane.Pack(3, 12)), identTx.TxIDChainHash()[:])
	require.NoError(t, err)
	_, err = s.Create(ctx, offTx, 100, utxo.WithLanePosition(lane.Pack(3, 9)),
		utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 99, BlockHeight: 100}))
	require.NoError(t, err)

	_, err = s.pool.Exec(ctx, `UPDATE tx_mined SET parent_lane_positions = $1 WHERE txid = $2`,
		lane.AppendPosition(nil, lane.Pack(2, 1)), mainTx.TxIDChainHash()[:])
	require.NoError(t, err)
	_, err = s.pool.Exec(ctx, `UPDATE tx_mined SET parent_lane_positions = $1 WHERE txid = $2`, []byte{0, 0}, offTx.TxIDChainHash()[:])
	require.NoError(t, err)
	_, err = s.pool.Exec(ctx, `UPDATE utxo SET lane_position = $1 WHERE txid = $2`, lane.ToSigned(lane.Pack(3, 0)), offTx.TxIDChainHash()[:])
	require.NoError(t, err)

	dsn, ok := storeDSNs.Load(s)
	require.True(t, ok)
	storeURL, err := url.Parse(dsn.(string))
	require.NoError(t, err)

	pool, err := OpenLaneAuditPool(ctx, storeURL)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	_, err = pool.Exec(ctx, `UPDATE utxo SET lane_position = NULL`)
	require.ErrorContains(t, err, "read-only", "the audit pool refuses writes")

	var progressed []string

	tally, err := AuditLaneCoverage(ctx, pool, audit.NewChain([]audit.Block{{ID: 11, Height: 100, MinedSet: true}, {ID: 12, Height: 101}}, 0),
		LaneAuditTables, func(table string, _ int64) { progressed = append(progressed, table) })
	require.NoError(t, err)
	require.Equal(t, LaneAuditTables, progressed)

	require.Equal(t, map[audit.Count]int64{
		audit.OwnLane:              4, // main, off-chain, and both rows of the mined-later record
		audit.OwnCoinbaseLane:      6, // the duplicate coinbases: identity row, rows for blocks 11 and 12, preserved copies
		audit.OwnCoinbaseLaneWrong: 1, // the unmined coinbase naming block 13
		audit.OwnNone:              1, // the unmined record
		audit.CoverQueued:          9, // main, every row of each mined-later record, and the duplicate coinbases' rows
		audit.CoverOffMain:         1,
		audit.CoverNoOwn:           2,
		audit.ParentsPresent:       1,
		audit.ParentsMalformed:     1,
		audit.ParentsMissing:       3, // unmined, and both rows of the mined-later record
		audit.ParentsNotApplicable: 7,
		audit.CoinWithPosition:     int64(len(mainTx.Outputs) + len(identTx.Outputs)),
		audit.CoinWithoutPosition:  int64(len(unminedTx.Outputs) + len(cbTx.Outputs) + len(strayCoinbase.Outputs) + len(preservedOnly.Outputs)),
		audit.CoinInvalid:          int64(len(offTx.Outputs)),
	}, tally.Counts)
	require.Equal(t, map[string]int64{"utxoset tx_mined": 6, "utxoset tx_ident": 4, "utxoset preserved_parent": 2}, tally.Kinds)

	// Block 11's rows list the main record, the mined-later record's tx_mined copy and the coinbase,
	// but not the identity row's own position.
	_, coinbasePosition := lane.Unpack(lane.CoinbasePosition(11))
	_, err = audit.Compare(ctx, laneAuditRows{11: {3: {5, 13}, lane.CoinbaseLane: {coinbasePosition}}}, tally, 0)
	require.NoError(t, err)
	require.Equal(t, int64(1), tally.Counts[audit.BlocksWithRows])
	require.Equal(t, int64(3), tally.Counts[audit.CoverCovered], "the coinbase's two rows share one block and position")
	require.Equal(t, int64(1), tally.Counts[audit.CoverMissed], "the identity row's own position is checked")
	require.Equal(t, int64(3+len(offTx.Outputs)), tally.Faults())
}

func TestAuditLaneCoverageRefusesUtxoset(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newLaneStore(t)
	chain := audit.NewChain(nil, 0)

	_, err := AuditLaneCoverage(ctx, s.pool, chain, []string{"utxo"}, nil)
	require.ErrorContains(t, err, "lane columns are not installed")

	_, err = AuditLaneCoverage(ctx, s.pool, chain, []string{"tx_body"}, nil)
	require.ErrorContains(t, err, "is not one of")

	_, err = AuditLaneCoverage(ctx, s.pool, chain, []string{"utxo", "utxo"}, nil)
	require.ErrorContains(t, err, "listed twice")
}

// laneAuditRows lists, per block ID, the positions in each lane that the block's map rows hold.
type laneAuditRows map[uint32]map[uint8][]uint64

func (r laneAuditRows) LaneMapRows(_ context.Context, blockID uint32) ([]lane.MapRow, error) {
	var rows []lane.MapRow

	for l, positions := range r[blockID] {
		built, err := lane.BuildMapRows(l, roaring64.BitmapOf(positions...))
		if err != nil {
			return nil, err
		}

		rows = append(rows, built...)
	}

	return rows, nil
}

// A store written at shadow by its own creates, spends and mined step needs nothing numbered, so
// an empty segment may complete it. A record created mined below the checkpoint stores no copy of
// its parents' positions, and one created without a position, as at off, holds none: both block it.
func TestAuditLaneCoverageOfAStoreSyncedAtShadowUtxoset(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newLaneCopyStore(t)

	mined := utxo.MinedBlockInfo{BlockID: 11, BlockHeight: 100, OnLongestChain: true}
	parent := mkTx(t, 2, 5_000)
	_, err := s.Create(ctx, parent, 100, utxo.WithLanePosition(lane.Pack(3, 5)), utxo.WithParentLanePositions([]uint64{lane.Pack(2, 1)}))
	require.NoError(t, err)

	child := childOf(t, parent, 0)
	_, _, err = s.SpendAndCreate(ctx, child, 101, utxo.WithLanePosition(lane.Pack(3, 6)), utxo.WithParentLanePositions([]uint64{lane.Pack(3, 5)}))
	require.NoError(t, err)
	_, err = s.SetMinedMulti(ctx, append(hashes(parent), hashes(child)...), mined)
	require.NoError(t, err)

	dsn, ok := storeDSNs.Load(s)
	require.True(t, ok)
	storeURL, err := url.Parse(dsn.(string))
	require.NoError(t, err)

	pool, err := OpenLaneAuditPool(ctx, storeURL)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	gaps := func() (*audit.Tally, []audit.Gap) {
		tally, err := AuditLaneCoverage(ctx, pool, audit.NewChain([]audit.Block{{ID: 1, Height: 0}, {ID: 11, Height: 100, MinedSet: true}}, 0), LaneAuditTables, nil)
		require.NoError(t, err)

		_, err = audit.Compare(ctx, laneAuditRows{11: {3: {5, 6, 7}}}, tally, 0)
		require.NoError(t, err)

		found, err := tally.EmptySegmentGaps(false)
		require.NoError(t, err)

		return tally, found
	}

	tally, found := gaps()
	require.Empty(t, found, "counts %v", tally.Counts)
	require.Positive(t, tally.Counts[audit.JournalWithPosition], "the spend's journal row was read")
	require.Positive(t, tally.Counts[audit.CoverCovered])

	belowCheckpoint := mkTx(t, 1, 6_000)
	_, err = s.Create(ctx, belowCheckpoint, 100, utxo.WithLanePosition(lane.Pack(3, 7)),
		utxo.WithParentLanePositions([]uint64{lane.Pack(2, 2)}), utxo.WithMinedBlockInfo(mined))
	require.NoError(t, err)

	tally, found = gaps()
	require.Equal(t, []audit.Gap{{What: audit.ParentsMissing, N: 1}}, found, "counts %v", tally.Counts)

	unpositioned := mkTx(t, 1, 7_000)
	_, err = s.Create(ctx, unpositioned, 102)
	require.NoError(t, err)

	tally, found = gaps()
	require.Equal(t, []audit.Gap{
		{What: audit.OwnNone, N: 1},
		{What: audit.ParentsMissing, N: 2},
		{What: audit.CoverNoOwn, N: 1},
		{What: audit.CoinWithoutPosition, N: 1},
	}, found, "counts %v", tally.Counts)
}
