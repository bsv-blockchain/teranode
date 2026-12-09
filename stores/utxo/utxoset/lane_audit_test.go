package utxoset

import (
	"net/url"
	"testing"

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

	mainTx, unminedTx, offTx, identTx := mkTx(t, 2, 5_000), mkTx(t, 1, 6_000), mkTx(t, 3, 7_000), mkTx(t, 4, 8_000)

	_, err := s.Create(ctx, mainTx, 100, utxo.WithLanePosition(lane.Pack(3, 5)),
		utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 11, BlockHeight: 100, OnLongestChain: true}))
	require.NoError(t, err)
	_, err = s.Create(ctx, unminedTx, 100)
	require.NoError(t, err)
	// Created unmined, then mined: its identity row stays, with its blocks named in tx_mined.
	_, err = s.Create(ctx, identTx, 100, utxo.WithLanePosition(lane.Pack(3, 11)))
	require.NoError(t, err)
	_, err = s.SetMinedMulti(ctx, hashes(identTx), utxo.MinedBlockInfo{BlockID: 11, BlockHeight: 100, OnLongestChain: true})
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

	tally, err := AuditLaneCoverage(ctx, pool, audit.NewChain([]audit.Block{{ID: 11, Height: 100, MinedSet: true}}, 0),
		LaneAuditTables, func(table string, _ int64) { progressed = append(progressed, table) })
	require.NoError(t, err)
	require.Equal(t, LaneAuditTables, progressed)

	require.Equal(t, map[audit.Count]int64{
		audit.OwnLane:             4, // main, off-chain, and both rows of the mined-later record
		audit.OwnNone:             1, // the unmined record
		audit.CoverQueued:         2, // main, and the mined-later record's tx_mined row
		audit.CoverElsewhere:      1, // the mined-later record's identity row
		audit.CoverOffMain:        1,
		audit.CoverNoOwn:          1,
		audit.ParentsPresent:      1,
		audit.ParentsMalformed:    1,
		audit.ParentsMissing:      3, // unmined, and both rows of the mined-later record
		audit.CoinWithPosition:    int64(len(mainTx.Outputs) + len(identTx.Outputs)),
		audit.CoinWithoutPosition: int64(len(unminedTx.Outputs)),
		audit.CoinInvalid:         int64(len(offTx.Outputs)),
	}, tally.Counts)
	require.Equal(t, map[string]int64{"utxoset tx_mined": 3, "utxoset tx_ident": 2}, tally.Kinds)
	require.Equal(t, int64(1+len(offTx.Outputs)), tally.Faults())
}

func TestAuditLaneCoverageRefusesUtxoset(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newLaneStore(t)
	chain := audit.NewChain(nil, 0)

	_, err := AuditLaneCoverage(ctx, s.pool, chain, []string{"utxo"}, nil)
	require.ErrorContains(t, err, "lane columns are not installed")

	_, err = AuditLaneCoverage(ctx, s.pool, chain, []string{"tx_body"}, nil)
	require.ErrorContains(t, err, "is not one of")
}
