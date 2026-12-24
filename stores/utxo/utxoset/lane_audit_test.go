package utxoset

import (
	"bytes"
	"context"
	"io"
	"math"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lane/audit"
	"github.com/bsv-blockchain/teranode/util/lane/backfill"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/jackc/pgx/v5/pgxpool"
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
	stamped, stampedOff, spentStamped := mkTx(t, 8, 9_800), mkTx(t, 9, 9_900), mkTx(t, 1, 9_950)
	stampedCoinbase, wrongCoinbase, notCoinbase := mkCoinbase(t, 12_000), mkCoinbase(t, 13_000), mkTx(t, 2, 9_990)
	stampedCoinbase.AddOutput(&bt.Output{Satoshis: 1_000, LockingScript: stampedCoinbase.Outputs[0].LockingScript})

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

	// Stamped: only their coins keep their positions. Block 11's rows do not list position 7, and
	// block 99 is not on the main chain.
	_, err = s.Create(ctx, stamped, 100, utxo.WithLanePosition(lane.Pack(3, 7)),
		utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 11, BlockHeight: 100, OnLongestChain: true}))
	require.NoError(t, err)
	_, err = s.Create(ctx, stampedOff, 100, utxo.WithLanePosition(lane.Pack(3, 8)),
		utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 99, BlockHeight: 100}))
	require.NoError(t, err)

	_, err = s.Create(ctx, spentStamped, 100, utxo.WithLanePosition(lane.Pack(3, 9)),
		utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 11, BlockHeight: 100, OnLongestChain: true}))
	require.NoError(t, err)

	// Created through the store, so the coinbase flag on their coins is the create path's: a
	// coinbase at block 11's position, one naming block 12 above its own, and a non-coinbase in
	// lane 254.
	for _, created := range []struct {
		tx       *bt.Tx
		position uint64
	}{{stampedCoinbase, lane.CoinbasePosition(11)}, {wrongCoinbase, lane.CoinbasePosition(12)}, {notCoinbase, lane.CoinbasePosition(11)}} {
		_, err = s.Create(ctx, created.tx, 100, utxo.WithLanePosition(created.position),
			utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 11, BlockHeight: 100, OnLongestChain: true}))
		require.NoError(t, err)
	}

	for _, tx := range []*bt.Tx{stamped, stampedOff, spentStamped, stampedCoinbase, wrongCoinbase, notCoinbase} {
		for _, table := range []string{"tx_ident", "tx_mined"} {
			_, err = s.pool.Exec(ctx, `DELETE FROM `+table+` WHERE txid = $1`, tx.TxIDChainHash()[:])
			require.NoError(t, err)
		}
	}

	// Spent: spentStamped's only output leaves its position on its journal row alone, the stamped
	// coinbase's first output journals its flag, and a journal row of the main record is made
	// invalid. The spenders are unmined and hold no position.
	spendOneOutput(t, s, ctx, spentStamped, 0, 101)
	spendOneOutput(t, s, ctx, stampedCoinbase, 0, uint32(101+s.settings.ChainCfgParams.CoinbaseMaturity))
	spendOneOutput(t, s, ctx, mainTx, 0, 101)
	_, err = s.pool.Exec(ctx, `UPDATE spend_journal SET lane_position = $1 WHERE txid = $2`, lane.ToSigned(lane.Pack(3, 0)), mainTx.TxIDChainHash()[:])
	require.NoError(t, err)

	// The coinbase's coins hold its lane 254 position, checked against the block it names.
	// Stamped at block 12, they are still checked against block 11.
	_, err = s.pool.Exec(ctx, `UPDATE utxo SET flags = flags | $1, lane_position = $2, mined_height = 101, block_id = 12 WHERE txid = $3`,
		FlagCoinbase, lane.ToSigned(lane.CoinbasePosition(11)), cbTx.TxIDChainHash()[:])
	require.NoError(t, err)

	// Unmined children, whose identity rows keep their inpoints, so their parent copies are counted.
	// mainTx's own copy is on a mined row, which keeps none. identTx's parent position differs by
	// table, the stamped parents' survives only on a coin, and one parent was never stored.
	// ghost's position survives only in preserved_parent, as after its tx_mined partition is dropped.
	never, ghost := mkTx(t, 1, 123), mkTx(t, 1, 777)
	_, err = s.pool.Exec(ctx, `INSERT INTO preserved_parent (txid, mined_height, block_id, subtree_idx, created_height, flags, preserve_until, lane_position)
		VALUES ($1, 100, 99, 0, 100, 0, 1000, $2)`, ghost.TxIDChainHash()[:], lane.ToSigned(lane.Pack(3, 21)))
	require.NoError(t, err)

	children := []struct {
		parent *bt.Tx
		vout   uint32
		copied uint64
	}{
		{mainTx, 1, lane.Pack(3, 5)},       // matches the tx_mined row
		{identTx, 0, lane.Pack(3, 13)},     // given a second entry below
		{identTx, 1, lane.Pack(3, 99)},     // not its parent's position
		{identTx, 2, lane.Pack(3, 13)},     // matches the tx_mined row, not the identity row
		{identTx, 3, lane.Pack(3, 12)},     // matches the identity row, not the tx_mined row
		{stamped, 0, lane.Pack(3, 7)},      // matches the unspent coin
		{spentStamped, 0, lane.Pack(3, 9)}, // matches the journal row
		{offTx, 0, lane.Pack(3, 9)},        // matches the tx_mined row; its coins hold another
		{ghost, 0, lane.Pack(3, 21)},       // matches the preserved_parent row
		{never, 0, lane.Pack(1, 1)},        // its parent has no row
	}

	// Paying 2,000 less than childOf's spender, so none is a spender the test creates elsewhere.
	copyChild := func(parent *bt.Tx, vout uint32) *bt.Tx {
		child := bt.NewTx()
		require.NoError(t, child.FromUTXOs(&bt.UTXO{TxIDHash: parent.TxIDChainHash(), Vout: vout,
			LockingScript: parent.Outputs[vout].LockingScript, Satoshis: parent.Outputs[vout].Satoshis}))
		child.AddOutput(&bt.Output{Satoshis: parent.Outputs[vout].Satoshis - 2_000, LockingScript: parent.Outputs[vout].LockingScript})

		return child
	}

	for _, c := range children {
		_, err = s.Create(ctx, copyChild(c.parent, c.vout), 101, utxo.WithParentLanePositions([]uint64{c.copied}))
		require.NoError(t, err)
	}

	_, err = s.pool.Exec(ctx, `UPDATE tx_ident SET parent_lane_positions = $1 WHERE txid = $2`,
		lane.AppendPositions(nil, []uint64{lane.Pack(3, 13), lane.Pack(3, 13)}), copyChild(identTx, 0).TxIDChainHash()[:])
	require.NoError(t, err)

	// Children of two inputs, with copies in the order the store's writers build them
	// (utxo.ParentLanePositions): one parent spent twice, two parents in order, two parents swapped,
	// and one whose copy is edited one entry short, since a create refuses a copy of the wrong length.
	type outpoint struct {
		tx   *bt.Tx
		vout uint32
	}

	family := func(inputLanes []uint64, swap bool, ins ...outpoint) *bt.Tx {
		tx := bt.NewTx()
		for _, in := range ins {
			require.NoError(t, tx.FromUTXOs(&bt.UTXO{TxIDHash: in.tx.TxIDChainHash(), Vout: in.vout,
				LockingScript: in.tx.Outputs[in.vout].LockingScript, Satoshis: in.tx.Outputs[in.vout].Satoshis}))
		}

		tx.AddOutput(&bt.Output{Satoshis: 1_000, LockingScript: ins[0].tx.Outputs[ins[0].vout].LockingScript})

		copied := utxo.ParentLanePositions(tx, inputLanes)
		if swap {
			copied[0], copied[1] = copied[1], copied[0]
		}

		_, err := s.Create(ctx, tx, 101, utxo.WithParentLanePositions(copied))
		require.NoError(t, err)

		return tx
	}

	main, stampedAt := lane.Pack(3, 5), lane.Pack(3, 7)
	families := make([]*bt.Tx, 0, 5)
	families = append(families,
		family([]uint64{stampedAt, stampedAt}, false, outpoint{stamped, 2}, outpoint{stamped, 3}), // one parent twice
		family([]uint64{main, stampedAt}, false, outpoint{mainTx, 1}, outpoint{stamped, 4}),       // in order
		family([]uint64{stampedAt, main}, true, outpoint{stamped, 5}, outpoint{mainTx, 1}),        // swapped
		family([]uint64{main, stampedAt}, false, outpoint{mainTx, 1}, outpoint{stamped, 1}),       // made one entry short below
	)

	_, err = s.pool.Exec(ctx, `UPDATE tx_ident SET parent_lane_positions = $1 WHERE txid = $2`,
		lane.AppendPositions(nil, []uint64{main}), families[3].TxIDChainHash()[:])
	require.NoError(t, err)

	// One more child keeps a valid copy beside tx_inpoints that do not parse.
	unreadable := family([]uint64{main, stampedAt}, false, outpoint{mainTx, 1}, outpoint{stamped, 6})
	_, err = s.pool.Exec(ctx, `UPDATE tx_ident SET tx_inpoints = '\x01'::bytea WHERE txid = $1`, unreadable.TxIDChainHash()[:])
	require.NoError(t, err)

	families = append(families, unreadable)

	dsn, ok := storeDSNs.Load(s)
	require.True(t, ok)
	storeURL, err := url.Parse(dsn.(string))
	require.NoError(t, err)

	pool, err := OpenLaneAuditPool(ctx, storeURL)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	_, err = pool.Exec(ctx, `UPDATE utxo SET lane_position = NULL`)
	require.ErrorContains(t, err, "read-only", "the audit pool refuses writes")

	var lockTimeout string
	require.NoError(t, pool.QueryRow(ctx, `SHOW lock_timeout`).Scan(&lockTimeout))
	require.Equal(t, "10s", lockTimeout, "a lock wait fails rather than queuing behind the scan")

	var progressed []string

	tally, err := AuditLaneCoverage(ctx, pool, audit.NewChain([]audit.Block{{ID: 11, Height: 100, MinedSet: true}, {ID: 12, Height: 101}}, 0),
		LaneAuditTables, 100, nil, func(table string, _ int64) { progressed = append(progressed, table) })
	require.NoError(t, err)
	require.Equal(t, LaneAuditTables, progressed)
	require.False(t, tally.ConversionWrites, "the standalone audit, with no numbering index, judges the store as it stands")

	require.Equal(t, map[audit.Count]int64{
		audit.OwnLane:                5,                                        // main, off-chain, both rows of the mined-later record, and ghost's preserved row
		audit.OwnCoinbaseLane:        6,                                        // the duplicate coinbases: identity row, rows for blocks 11 and 12, preserved copies
		audit.OwnCoinbaseLaneWrong:   1,                                        // the unmined coinbase naming block 13
		audit.OwnNone:                int64(4 + len(children) + len(families)), // the unmined record, the three spenders and the children
		audit.CoverQueued:            9,                                        // main, every row of each mined-later record, and the duplicate coinbases' rows
		audit.CoverOffMain:           2,                                        // the off-chain record and ghost's preserved row
		audit.CoverNoOwn:             int64(5 + len(children) + len(families)), // the unmined record, the stray coinbase, the three spenders and the children
		audit.ParentsPresent:         12,                                       // the children with one entry for each distinct parent
		audit.ParentsUncounted:       1,                                        // mainTx, mined through the block path, which keeps no inpoints
		audit.ParentsMalformed:       4,                                        // the off-chain record's, the child with two entries for one parent, the one short of a parent, and the one whose tx_inpoints do not parse
		audit.ParentsSampleMatch:     9,
		audit.ParentsSampleWrong:     2,
		audit.ParentsSampleUnchecked: 1, // the child of a transaction never stored
		audit.ParentsMissing:         6, // unmined, both rows of the mined-later record and the three spenders
		audit.ParentsNoInputs:        1, // ghost's preserved row, written with no inpoints, as below the checkpoint
		audit.ParentsNotApplicable:   7,
		audit.CoinWithPosition: int64(len(mainTx.Outputs) - 1 + len(identTx.Outputs) + len(cbTx.Outputs) + len(stamped.Outputs) + len(stampedOff.Outputs) +
			len(stampedCoinbase.Outputs) - 1 + len(wrongCoinbase.Outputs) + len(notCoinbase.Outputs)),
		audit.CoinWithoutPosition: int64(len(unminedTx.Outputs) + len(strayCoinbase.Outputs) + len(preservedOnly.Outputs) + 3 + len(children) + len(families)), // and the spenders' and children's
		audit.JournalWithPosition: 2,                                                                                                                           // spentStamped's and the stamped coinbase's
		audit.JournalInvalid:      1,                                                                                                                           // the main record's spent output
		audit.CoinInvalid:         int64(len(offTx.Outputs)),
		// The journal rows of spentStamped and the stamped coinbase are queued too.
		audit.CoverCoinQueued:        int64(len(mainTx.Outputs) - 1 + len(cbTx.Outputs) + len(stamped.Outputs) + 1 + len(stampedCoinbase.Outputs)),
		audit.CoverCoinCoinbaseWrong: int64(len(wrongCoinbase.Outputs)),
		audit.CoverCoinNotCB:         int64(len(notCoinbase.Outputs)),
		audit.CoverCoinSkipped:       int64(len(identTx.Outputs) + len(stampedOff.Outputs)), // not stamped; off the main chain
	}, tally.Counts)
	require.Equal(t, map[string]int64{"utxoset tx_mined": 6, "utxoset tx_ident": 7 + int64(len(children)+len(families)), "utxoset preserved_parent": 3}, tally.Kinds)

	// With block 11 1,440 deep, the repair reads both coin tables: spentStamped's journal row as well
	// as the unspent outputs. identTx's coins name genesis's block ID 0 but no mined block, so add none.
	// Only a scan that numbers, as the conversion's does, notes what to repair.
	repairIndex, err := backfill.OpenSourceIndex(filepath.Join(t.TempDir(), "repair"))
	require.NoError(t, err)

	defer func() { require.NoError(t, repairIndex.Close()) }()

	deepChain := audit.NewChain([]audit.Block{{ID: 0, Height: 0}, {ID: 11, Height: 100, MinedSet: true}, {ID: 14, Height: 1_540}}, 0)
	deep := audit.NewTally(deepChain)
	for _, table := range []string{"utxo", "spend_journal"} {
		_, err = auditCoinTable(ctx, pool, deepChain, deep, repairIndex, table, audit.CoinWithPosition, audit.CoinWithoutPosition, audit.CoinInvalid, laneAuditProgressRows, nil)
		require.NoError(t, err)
	}

	repaired := map[uint32]map[uint8][]uint64{}
	for id, lanes := range deep.Repairs() {
		repaired[id] = map[uint8][]uint64{}
		for l, bm := range lanes {
			repaired[id][l] = bm.ToArray()
		}
	}

	require.Equal(t, map[uint32]map[uint8][]uint64{11: {3: {5, 7, 9}}}, repaired)

	// A coin scan that numbers nothing notes nothing to repair.
	plain := audit.NewTally(deepChain)
	for _, table := range []string{"utxo", "spend_journal"} {
		_, err = auditCoinTable(ctx, pool, deepChain, plain, nil, table, audit.CoinWithPosition, audit.CoinWithoutPosition, audit.CoinInvalid, laneAuditProgressRows, nil)
		require.NoError(t, err)
	}

	require.Empty(t, plain.Repairs())

	// A preserved row whose containment row is gone still says its block took its position.
	preserved := chainhash.HashH([]byte("preserved, its containment row dropped"))
	_, err = s.pool.Exec(ctx, `INSERT INTO preserved_parent (txid, mined_height, block_id, subtree_idx, created_height, preserve_until, lane_position)
		VALUES ($1, 100, 11, 0, 100, 2000, $2)`, preserved[:], lane.Pack(3, 11))
	require.NoError(t, err)

	kept := audit.NewTally(audit.NewChain([]audit.Block{{ID: 11, Height: 100, MinedSet: true}}, 0))
	_, err = auditRecordTable(ctx, pool, kept, audit.NewSampler(0), repairIndex.Writer(), "preserved_parent", "ARRAY[r.block_id]", nil)
	require.NoError(t, err)
	require.Len(t, kept.Repairs(), 1)

	// The standalone audit, which numbers nothing, notes nothing to repair.
	notNumbering := audit.NewTally(audit.NewChain([]audit.Block{{ID: 11, Height: 100, MinedSet: true}}, 0))
	_, err = auditRecordTable(ctx, pool, notNumbering, audit.NewSampler(0), nil, "preserved_parent", "ARRAY[r.block_id]", nil)
	require.NoError(t, err)
	require.Empty(t, notNumbering.Repairs())
	require.Equal(t, []uint64{11}, kept.Repairs()[11][3].ToArray())

	_, err = s.pool.Exec(ctx, `DELETE FROM preserved_parent WHERE txid = $1`, preserved[:])
	require.NoError(t, err)

	// Block 11's rows list the main record, the mined-later record's tx_mined copy and the coinbase,
	// but not the identity row's own position or the stamped transactions'.
	_, coinbasePosition := lane.Unpack(lane.CoinbasePosition(11))
	_, err = audit.Compare(ctx, laneAuditRowStore(t, map[uint32]map[uint8][]uint64{11: {3: {5, 13}, lane.CoinbaseLane: {coinbasePosition}}}), tally, 0)
	require.NoError(t, err)
	require.Equal(t, int64(1), tally.Counts[audit.BlocksWithRows])
	require.Equal(t, int64(3), tally.Counts[audit.CoverCovered], "the coinbase's two rows share one block and position")
	require.Equal(t, int64(3), tally.Counts[audit.CoverMissed], "the identity row's own position, the stamped coins' and the journal row's are checked")
	require.Equal(t, int64(11+len(offTx.Outputs)+len(wrongCoinbase.Outputs)+len(notCoinbase.Outputs)), tally.Faults())

	// A parent read that fails is counted as INCOMPLETE, as on Aerospike, and the run goes on.
	closed, err := OpenLaneAuditPool(ctx, storeURL)
	require.NoError(t, err)
	closed.Close()

	child := copyChild(stamped, 0)
	inpoints, err := subtree.NewTxInpointsFromTx(child)
	require.NoError(t, err)
	raw, err := inpoints.Serialize()
	require.NoError(t, err)

	unread := audit.NewTally(audit.NewChain(nil, 0))
	sampler := audit.NewSampler(5)
	got, err := countParents(ctx, closed, unread, sampler, child.TxIDChainHash()[:], []uint64{lane.Pack(3, 7)}, raw)
	require.NoError(t, err)
	require.Equal(t, audit.ParentsPresent, got)
	require.Equal(t, int64(1), unread.Incomplete())
	require.False(t, sampler.Take(), "no record is sampled after a failed read")
	require.Contains(t, unread.ReadFailure, "read the position of parent")
}

func TestAuditLaneCoverageRefusesUtxoset(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newLaneStore(t)
	chain := audit.NewChain(nil, 0)

	_, err := AuditLaneCoverage(ctx, s.pool, chain, []string{"utxo"}, 0, nil, nil)
	require.ErrorContains(t, err, "lane columns are not installed")

	_, err = AuditLaneCoverage(ctx, s.pool, chain, []string{"tx_body"}, 0, nil, nil)
	require.ErrorContains(t, err, "is not one of")

	_, err = AuditLaneCoverage(ctx, s.pool, chain, []string{"utxo", "utxo"}, 0, nil, nil)
	require.ErrorContains(t, err, "listed twice")

	// A record table without its parent copy column is refused before any table is read.
	require.NoError(t, s.PrepareLaneSchema(ctx))
	_, err = s.pool.Exec(ctx, `ALTER TABLE preserved_parent DROP COLUMN parent_lane_positions`)
	require.NoError(t, err)

	var progressed []string

	_, err = AuditLaneCoverage(ctx, s.pool, chain, LaneAuditTables, 0, nil, func(table string, _ int64) { progressed = append(progressed, table) })
	require.ErrorContains(t, err, "preserved_parent has no parent_lane_positions column")
	require.Empty(t, progressed)
}

// One scan audits the store and writes its numbering: each transaction judged from every copy its
// tables hold. A coin names no subtree, so a block is numbered in txid order. A transaction whose
// records are gone is placed from its coins' block, a seeded one from its coins' height.
func TestAuditLaneCoverageNumbersTheStoreUtxoset(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newLaneStore(t)
	require.NoError(t, s.PrepareLaneSchema(ctx))

	s = reopenWithFlag(t, s, true)

	inBlock11 := utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 11, BlockHeight: 100, OnLongestChain: true})
	inBlock12 := utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 12, BlockHeight: 101, OnLongestChain: true})

	first, second, unmined, pruned, seeded, forked := mkTx(t, 1, 5_000), mkTx(t, 3, 5_100), mkTx(t, 1, 5_200), mkTx(t, 2, 5_300), mkTx(t, 1, 5_400), mkTx(t, 1, 5_500)
	positioned, unplaced, coinbase, seededCoinbase := mkTx(t, 1, 5_600), mkTx(t, 1, 5_700), mkCoinbase(t, 12_000), mkCoinbase(t, 12_100)

	for _, c := range []struct {
		tx   *bt.Tx
		opts []utxo.CreateOption
	}{
		{first, []utxo.CreateOption{inBlock11}},
		{second, []utxo.CreateOption{inBlock11}}, // three coins, one transaction
		{unmined, nil},
		{pruned, []utxo.CreateOption{inBlock12}},
		{seeded, nil},
		{forked, []utxo.CreateOption{utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 99, BlockHeight: 101})}},
		{positioned, []utxo.CreateOption{inBlock11, utxo.WithLanePosition(lane.Pack(3, 5))}},
		{unplaced, nil},
		{coinbase, nil},
		{seededCoinbase, nil},
	} {
		_, err := s.Create(ctx, c.tx, 100, c.opts...)
		require.NoError(t, err)
	}

	// Seeded is mined after its identity row was written, so it keeps that row.
	_, err := s.SetMinedMulti(ctx, append(hashes(seeded), hashes(seededCoinbase)...), utxo.MinedBlockInfo{BlockID: 12, BlockHeight: 101, OnLongestChain: true})
	require.NoError(t, err)

	for _, table := range []string{"tx_ident", "tx_mined", "utxo"} {
		_, err = s.pool.Exec(ctx, `UPDATE `+table+` SET flags = flags | $1 WHERE txid = $2`, FlagCoinbase, seededCoinbase.TxIDChainHash()[:])
		require.NoError(t, err)
	}

	// The 2010 duplicate: one coinbase in blocks 11 and 12, which takes no backfill position.
	_, err = s.SetMinedMulti(ctx, hashes(coinbase), utxo.MinedBlockInfo{BlockID: 11, BlockHeight: 100, OnLongestChain: true})
	require.NoError(t, err)
	_, err = s.SetMinedMulti(ctx, hashes(coinbase), utxo.MinedBlockInfo{BlockID: 12, BlockHeight: 101, OnLongestChain: true})
	require.NoError(t, err)

	for _, table := range []string{"tx_ident", "tx_mined"} {
		_, err = s.pool.Exec(ctx, `UPDATE `+table+` SET flags = flags | $1 WHERE txid = $2`, FlagCoinbase, coinbase.TxIDChainHash()[:])
		require.NoError(t, err)
	}

	// Pruned keeps only its coins, stamped with its block; seeded its identity row, and its coins
	// and containment row at block ID 0 and its height, as a seed leaves them; and unplaced only
	// unmined coins, which no record explains. Seeded's identity row places it nowhere itself.
	for _, gone := range []struct {
		tx            *bt.Tx
		blockID, high int
		tables        []string
	}{{pruned, 12, 101, []string{"tx_ident", "tx_mined"}}, {seeded, 0, 101, nil}, {seededCoinbase, 0, 101, nil}, {unplaced, 0, 0, []string{"tx_ident", "tx_mined"}}} {
		for _, table := range gone.tables {
			_, err = s.pool.Exec(ctx, `DELETE FROM `+table+` WHERE txid = $1`, gone.tx.TxIDChainHash()[:])
			require.NoError(t, err)
		}

		_, err = s.pool.Exec(ctx, `UPDATE tx_mined SET block_id = $1 WHERE txid = $2`, gone.blockID, gone.tx.TxIDChainHash()[:])
		require.NoError(t, err)

		_, err = s.pool.Exec(ctx, `UPDATE utxo SET block_id = $1, mined_height = $2 WHERE txid = $3`, gone.blockID, gone.high, gone.tx.TxIDChainHash()[:])
		require.NoError(t, err)
	}

	// Second's coins are not stamped yet, so only its containment row places it in block 11.
	_, err = s.pool.Exec(ctx, `UPDATE utxo SET block_id = 0, mined_height = 0 WHERE txid = $1`, second.TxIDChainHash()[:])
	require.NoError(t, err)

	chain := audit.NewChain([]audit.Block{{ID: 1, Height: 0}, {ID: 11, Height: 100, Hash: chainhash.Hash{11}}, {ID: 12, Height: 101, Hash: chainhash.Hash{12}}}, 0)
	dir := t.TempDir()

	index, err := backfill.OpenSourceIndex(filepath.Join(dir, "index"))
	require.NoError(t, err)

	defer func() { require.NoError(t, index.Close()) }()

	_, err = AuditLaneCoverage(ctx, s.pool, chain, []string{"utxo"}, 0, index, nil)
	require.ErrorContains(t, err, "needs all of", "a transaction's copies can be in any table")

	tally, err := AuditLaneCoverage(ctx, s.pool, chain, LaneAuditTables, 0, index, nil)
	require.NoError(t, err)
	require.True(t, tally.ConversionWrites, "the conversion's scan, which numbers, judges a store its writes fill")

	for count, want := range map[audit.Count]int64{
		audit.NumberInBlock:  4, // first, second, pruned and seeded
		audit.NumberInSuffix: 2, // unmined, and forked, mined only off the main chain
		audit.NumberCoinbase: 2, // the duplicate, and the seeded one
		audit.NumberUnplaced: 1,
	} {
		require.Equal(t, want, tally.Counts[count], "%s; counts %v", count, tally.Counts)
	}

	m, err := backfill.CreateManifest(filepath.Join(dir, "m"), backfill.Header{Segment: 1, First: lane.BackfillFirstPosition, SourceTipBlockID: 12, SourceTipHash: chainhash.Hash{12}})
	require.NoError(t, err)

	defer func() { require.NoError(t, m.Close()) }()

	_, err = index.Number(ctx, m, chain, backfill.MemorySeen{})
	require.NoError(t, err)

	byTxID := func(txs ...*bt.Tx) []chainhash.Hash {
		out := make([]chainhash.Hash, len(txs))
		for i, tx := range txs {
			out[i] = *tx.TxIDChainHash()
		}

		slices.SortFunc(out, func(a, b chainhash.Hash) int { return bytes.Compare(a[:], b[:]) })

		return out
	}

	for seq, want := range [][]chainhash.Hash{byTxID(first, second), byTxID(pruned, seeded)} {
		got, err := m.BlockTxIDs(uint32(seq)) //nolint:gosec // two blocks
		require.NoError(t, err)
		require.Equal(t, want, got, "block %d", seq)
	}

	suffix, _, err := m.SuffixTxIDs()
	require.NoError(t, err)
	require.Equal(t, byTxID(unmined, forked), suffix)

	// As the writes leave them: seeded holds a lane 255 position of block 12, the block at its
	// height, and the seeded coinbase that block's lane 254 position, on rows still naming block ID 0.
	for tx, position := range map[*bt.Tx]uint64{seeded: lane.Pack(lane.BackfillLane, 9), seededCoinbase: lane.CoinbasePosition(12)} {
		for _, table := range []string{"tx_ident", "tx_mined", "utxo"} {
			_, err = s.pool.Exec(ctx, `UPDATE `+table+` SET lane_position = $1 WHERE txid = $2`, lane.ToSigned(position), tx.TxIDChainHash()[:])
			require.NoError(t, err)
		}
	}

	again, err := backfill.OpenSourceIndex(filepath.Join(dir, "again"))
	require.NoError(t, err)

	defer func() { require.NoError(t, again.Close()) }()

	written, err := AuditLaneCoverage(ctx, s.pool, chain, LaneAuditTables, 0, again, nil)
	require.NoError(t, err)

	_, err = audit.Compare(ctx, laneAuditRowStore(t, map[uint32]map[uint8][]uint64{11: {3: {5}}, 12: {lane.BackfillLane: {9}, lane.CoinbaseLane: {12}}}), written, 0)
	require.NoError(t, err)

	for _, count := range []audit.Count{audit.CoverBlockZero, audit.OwnCoinbaseLaneWrong, audit.CoverCoinCoinbaseWrong, audit.CoverMissed} {
		require.Zero(t, written.Counts[count], "%s; counts %v", count, written.Counts)
	}

	require.Equal(t, int64(2), written.Counts[audit.OwnConversionLane], "seeded's identity and containment rows")

	// The standalone audit of the converted store finds no fault once a segment is recorded, and
	// judges the seeded coinbase in lane 254 at its height's block with or without one.
	for _, recorded := range []bool{true, false} {
		chain.Namespace = nil
		if recorded {
			chain.Namespace = &audit.Namespace{Segments: []lane.ConversionSegment{{ID: 1, First: 2, PrefixLast: 9, Last: 9}}}
		}

		standalone, err := AuditLaneCoverage(ctx, s.pool, chain, LaneAuditTables, 0, nil, nil)
		require.NoError(t, err)

		_, err = audit.Compare(ctx, laneAuditRowStore(t, map[uint32]map[uint8][]uint64{11: {3: {5}}, 12: {lane.BackfillLane: {9}, lane.CoinbaseLane: {12}}}), standalone, 0)
		require.NoError(t, err)

		require.Zero(t, standalone.Counts[audit.OwnCoinbaseLaneWrong], "segment recorded %t; counts %v", recorded, standalone.Counts)

		if recorded {
			require.Zero(t, standalone.Faults(), "counts %v", standalone.Counts)
		}
	}

	chain.Namespace = nil
}

// A coin the coin step was not given a position for is an error there, and the audit that follows
// counts it as a coin without a position and its transaction as still to number, so the segment
// cannot complete: the second defence for an ordinary transaction and for a coinbase.
func TestAuditLaneCoverageCatchesACoinTheCoinStepLeftOut(t *testing.T) {
	parallelOnOwnDatabase(t)

	for _, tc := range []struct {
		name      string
		coinbase  bool
		outputs   int
		numbering audit.Count
	}{
		{"an ordinary transaction", false, 3, audit.NumberInBlock},
		{"a coinbase", true, 1, audit.NumberCoinbase},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx := newLaneCopyStore(t)
			pool := laneConversionPool(t, ctx, s)

			inBlock11 := utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 11, BlockHeight: 100, OnLongestChain: true})

			left := mkTx(t, tc.outputs, 5_100)
			if tc.coinbase {
				left = mkCoinbase(t, 12_000)
			}

			// The kept transaction is in the left-out one's partition: a partition whose source is empty is
			// not read, so only the audit would see a coin there.
			kept := mkTx(t, 2, 5_000)
			for sats := uint64(5_001); LeafFor(kept.TxIDChainHash()[:]) != LeafFor(left.TxIDChainHash()[:]); sats++ {
				kept = mkTx(t, 2, sats)
			}

			for _, tx := range []*bt.Tx{kept, left} {
				_, err := s.Create(ctx, tx, 100, inBlock11)
				require.NoError(t, err)
			}

			// The source names the kept transaction only: the other's rows and coins are all left out.
			source := testCoinPositions{*kept.TxIDChainHash(): lane.Pack(lane.BackfillLane, 2)}

			_, none, err := WriteLaneRecordPositions(ctx, pool, source.source, io.Discard)
			require.NoError(t, err)
			require.Positive(t, none, "the records step counts the transaction the source lacks")

			opts := CoinWriteOptions{MinFree: 1, Out: io.Discard, FreeDisk: func(context.Context) (uint64, string, error) { return 100 << 30, "/data", nil }}

			n, err := WriteLaneCoinPositions(ctx, pool, source.source, opts)
			require.ErrorContains(t, err, left.TxIDChainHash().String())
			require.ErrorContains(t, err, "the conversion is not complete")
			require.Equal(t, int64(2), n, "the kept transaction's coins are written")
			require.Equal(t, []uint64{lane.None}, positionsOf(t, ctx, s, "tx_mined", left))
			require.Equal(t, slices.Repeat([]uint64{lane.None}, tc.outputs), positionsOf(t, ctx, s, "utxo", left))

			chain := audit.NewChain([]audit.Block{{ID: 1, Height: 0}, {ID: 11, Height: 100, Hash: chainhash.Hash{11}}}, 0)

			index, err := backfill.OpenSourceIndex(filepath.Join(t.TempDir(), "index"))
			require.NoError(t, err)

			defer func() { require.NoError(t, index.Close()) }()

			tally, err := AuditLaneCoverage(ctx, s.pool, chain, LaneAuditTables, 0, index, nil)
			require.NoError(t, err)
			require.Equal(t, int64(tc.outputs), tally.Counts[audit.CoinWithoutPosition], "exactly the coins left out; counts %v", tally.Counts)
			require.Equal(t, int64(1), tally.Counts[tc.numbering], "the transaction is still to number; counts %v", tally.Counts)

			gaps, err := tally.EmptySegmentGaps()
			require.NoError(t, err)
			require.Contains(t, gaps, audit.Gap{What: audit.CoinWithoutPosition, N: int64(tc.outputs)}, "the segment cannot complete")
		})
	}
}

// The utxo table is read by many connections over halves of its leaf partitions: a leaf with rows in
// both halves is read once, a merge after every row gives the tally and repairs of one merge at the
// end, a pool of one connection still reads it, and a cancel stops every reader.
func TestAuditLaneCoverageReadsEveryUtxoRowOnce(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newLaneStore(t)
	require.NoError(t, s.PrepareLaneSchema(ctx))

	s = reopenWithFlag(t, s, true)

	// big has many pages in one leaf, and only its coins keep its position. coinOnly's coins are
	// deeper in block 12 than named's containment row, which wins over them.
	big, named, coinOnly := mkTx(t, 500, 5_000), mkTx(t, 2, 5_100), mkTx(t, 3, 5_200)

	for _, c := range []struct {
		tx       *bt.Tx
		blockID  uint32
		height   uint32
		position uint64
	}{{big, 11, 100, lane.Pack(3, 5)}, {named, 12, 101, lane.Pack(3, 6)}, {coinOnly, 12, 101, lane.Pack(3, 7)}} {
		_, err := s.Create(ctx, c.tx, 100, utxo.WithLanePosition(c.position),
			utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: c.blockID, BlockHeight: c.height, OnLongestChain: true}))
		require.NoError(t, err)
	}

	for _, tx := range []*bt.Tx{big, coinOnly} {
		for _, table := range []string{"tx_ident", "tx_mined"} {
			_, err := s.pool.Exec(ctx, `DELETE FROM `+table+` WHERE txid = $1`, tx.TxIDChainHash()[:])
			require.NoError(t, err)
		}
	}

	dsn, ok := storeDSNs.Load(s)
	require.True(t, ok)
	storeURL, err := url.Parse(dsn.(string))
	require.NoError(t, err)

	pool, err := OpenLaneAuditPool(ctx, storeURL)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	require.Equal(t, int32(laneAuditCoinReaders), pool.Config().MaxConns)

	var total int64
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM utxo`).Scan(&total))

	// Every range is a Tid Range Scan, and each half of big's leaf holds some of its rows.
	ranges, err := laneAuditUtxoRanges(ctx, pool)
	require.NoError(t, err)

	var leaf string
	require.NoError(t, pool.QueryRow(ctx, `SELECT tableoid::regclass::text FROM utxo WHERE txid = $1 LIMIT 1`, big.TxIDChainHash()[:]).Scan(&leaf))

	var rangesSum int64

	halves := 0

	for _, r := range ranges {
		var n int64
		require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM `+r).Scan(&n))

		rangesSum += n

		if !strings.HasPrefix(r, leaf+" WHERE ctid") {
			continue
		}

		halves++

		require.Positive(t, n, "%s", r)
	}

	require.Equal(t, 2, halves, "big's leaf is two ranges, each with rows")
	require.Equal(t, total, rangesSum, "the ranges cover the table once")

	for _, r := range ranges {
		if !strings.Contains(r, "WHERE ctid") {
			continue
		}

		var plan []string

		prows, qErr := pool.Query(ctx, `EXPLAIN SELECT mined_height, block_id, flags, lane_position, txid FROM `+r)
		require.NoError(t, qErr)

		for prows.Next() {
			var line string
			require.NoError(t, prows.Scan(&line))

			plan = append(plan, line)
		}

		prows.Close()
		require.NoError(t, prows.Err())
		require.Contains(t, strings.Join(plan, "\n"), "Tid Range Scan", "%s", r)
	}

	chain := audit.NewChain([]audit.Block{{ID: 0, Height: 0}, {ID: 11, Height: 100, MinedSet: true}, {ID: 12, Height: 101, MinedSet: true}, {ID: 14, Height: 1_600}}, 0)

	scan := func(t *testing.T, mergeRows int64, progress func(string, int64)) *audit.Tally {
		index, iErr := backfill.OpenSourceIndex(filepath.Join(t.TempDir(), "index"))
		require.NoError(t, iErr)

		defer func() { require.NoError(t, index.Close()) }()

		tally, aErr := auditLaneCoverage(ctx, pool, chain, LaneAuditTables, 0, index, progress, mergeRows)
		require.NoError(t, aErr)

		return tally
	}

	repairsOf := func(tally *audit.Tally) map[uint32]map[uint8][]uint64 {
		out := map[uint32]map[uint8][]uint64{}

		for id, lanes := range tally.Repairs() {
			out[id] = map[uint8][]uint64{}
			for l, bm := range lanes {
				out[id][l] = bm.ToArray()
			}
		}

		return out
	}

	var (
		inProgress atomic.Bool
		reported   []int64
	)

	everyRow := scan(t, 1, func(table string, rows int64) {
		if !inProgress.CompareAndSwap(false, true) {
			t.Errorf("two progress calls at once")
		}

		defer inProgress.Store(false)

		if table == "utxo" {
			reported = append(reported, rows)
		}
	})
	atTheEnd := scan(t, math.MaxInt64, nil)

	require.Equal(t, total, everyRow.Counts[audit.CoinWithPosition]+everyRow.Counts[audit.CoinWithoutPosition]+everyRow.Counts[audit.CoinInvalid], "no row missed or read twice")
	require.Equal(t, atTheEnd.Counts, everyRow.Counts)
	require.Equal(t, repairsOf(atTheEnd), repairsOf(everyRow))
	require.Equal(t, map[uint32]map[uint8][]uint64{11: {3: {5}}, 12: {3: {6}}}, repairsOf(everyRow), "block 12's containment row wins over its coins")
	require.True(t, slices.IsSorted(reported), "the running total only rises: %v", reported)
	require.Equal(t, total, reported[len(reported)-1], "the last call is the table's total")

	// A pool of one connection queues the readers.
	cfg, err := pgxpool.ParseConfig(dsn.(string))
	require.NoError(t, err)

	cfg.MaxConns = 1

	single, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(single.Close)

	queued := audit.NewTally(chain)
	rows, err := auditCoinTable(ctx, single, chain, queued, nil, "utxo", audit.CoinWithPosition, audit.CoinWithoutPosition, audit.CoinInvalid, laneAuditProgressRows, nil)
	require.NoError(t, err)
	require.Equal(t, total, rows)
	require.Equal(t, everyRow.Counts[audit.CoinWithPosition], queued.Counts[audit.CoinWithPosition])

	// A cancel after the first merge stops every reader before the call returns, and a cancelled
	// context before it reads nothing.
	cancelled, cancel := context.WithCancel(ctx)
	defer cancel()

	_, err = auditCoinTable(cancelled, pool, chain, audit.NewTally(chain), nil, "utxo", audit.CoinWithPosition, audit.CoinWithoutPosition, audit.CoinInvalid, 1,
		func(string, int64) { cancel() })
	require.ErrorIs(t, err, context.Canceled)
	released := func() bool { return pool.Stat().AcquiredConns() == 0 }
	require.Eventually(t, released, 5*time.Second, 10*time.Millisecond, "no reader still holds a connection")

	_, err = auditCoinTable(cancelled, pool, chain, audit.NewTally(chain), nil, "utxo", audit.CoinWithPosition, audit.CoinWithoutPosition, audit.CoinInvalid, 1, nil)
	require.ErrorIs(t, err, context.Canceled)
	require.Eventually(t, released, 5*time.Second, 10*time.Millisecond)
}

// laneAuditRowStore is a sqlitememory blockchain store whose map rows list, per block ID, the
// positions in each lane given.
func laneAuditRowStore(t *testing.T, positions map[uint32]map[uint8][]uint64) *blockchainsql.SQL {
	t.Helper()

	store, err := blockchainsql.New(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory", Path: "/lane-audit"}, test.CreateBaseTestSettings(t))
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close(context.Background()) })

	for blockID, lanes := range positions {
		var rows []lane.MapRow

		for l, ps := range lanes {
			built, err := lane.BuildMapRows(l, roaring64.BitmapOf(ps...))
			require.NoError(t, err)

			rows = append(rows, built...)
		}

		require.NoError(t, store.InsertLaneMapRows(context.Background(), blockID, rows))
	}

	return store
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
		dir := t.TempDir()

		index, err := backfill.OpenSourceIndex(filepath.Join(dir, "index"))
		require.NoError(t, err)

		defer func() { require.NoError(t, index.Close()) }()

		chain := audit.NewChain([]audit.Block{{ID: 1, Height: 0}, {ID: 11, Height: 100, MinedSet: true}}, 0)
		tally, err := AuditLaneCoverage(ctx, pool, chain, LaneAuditTables, 20, index, nil)
		require.NoError(t, err)

		// What the store numbers: nothing while it is synced at shadow.
		m, err := backfill.CreateManifest(filepath.Join(dir, "m"), backfill.Header{Segment: 1, First: lane.BackfillFirstPosition, SourceTipBlockID: 11})
		require.NoError(t, err)

		seg, err := index.Number(ctx, m, chain, backfill.MemorySeen{})
		require.NoError(t, err)
		require.NoError(t, m.Close())

		numbered := seg.Last + 1 - seg.First
		require.Equal(t, uint64(tally.Counts[audit.NumberInBlock]+tally.Counts[audit.NumberInSuffix]), numbered) //nolint:gosec // counts

		_, err = audit.Compare(ctx, laneAuditRowStore(t, map[uint32]map[uint8][]uint64{11: {3: {5, 6, 7}}}), tally, 0)
		require.NoError(t, err)

		found, err := tally.EmptySegmentGaps()
		require.NoError(t, err)

		return tally, found
	}

	tally, found := gaps()
	require.Empty(t, found, "counts %v", tally.Counts)
	require.Zero(t, tally.Counts[audit.NumberInBlock]+tally.Counts[audit.NumberInSuffix], "a store synced at shadow numbers nothing")
	require.Positive(t, tally.Counts[audit.JournalWithPosition], "the spend's journal row was read")
	require.Positive(t, tally.Counts[audit.CoverCovered])

	belowCheckpoint := mkTx(t, 1, 6_000)
	_, err = s.Create(ctx, belowCheckpoint, 100, utxo.WithLanePosition(lane.Pack(3, 7)),
		utxo.WithParentLanePositions([]uint64{lane.Pack(2, 2)}), utxo.WithMinedBlockInfo(mined))
	require.NoError(t, err)

	// Its copy is missing and it stores no inpoints, as a record written below the checkpoint: no copy
	// can be built, and at lanes nothing reads one, so it does not block completion.
	tally, found = gaps()
	require.Empty(t, found, "counts %v", tally.Counts)
	require.Equal(t, int64(1), tally.Counts[audit.ParentsNoInputs])

	unpositioned := mkTx(t, 1, 7_000)
	_, err = s.Create(ctx, unpositioned, 102)
	require.NoError(t, err)

	tally, found = gaps()
	require.Equal(t, []audit.Gap{
		{What: audit.NumberInSuffix, N: 1},
		{What: audit.OwnNone, N: 1},
		{What: audit.ParentsMissing, N: 1},
		{What: audit.CoverNoOwn, N: 1},
		{What: audit.CoinWithoutPosition, N: 1},
	}, found, "counts %v", tally.Counts)
}

// A seeded record (mined at block ID 0) whose inpoints list no parent needs no copy; a record that is
// not seeded and lists none, or one that is seeded and lists a parent, is missing its copy.
func TestAuditLaneCoverageOfARecordWithNoParentsUtxoset(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newLaneCopyStore(t)

	seeded, damaged, withParent := mkTx(t, 1, 5_000), mkTx(t, 1, 6_000), mkTx(t, 1, 7_000)
	for _, tx := range []*bt.Tx{seeded, damaged, withParent} {
		_, err := s.Create(ctx, tx, 100)
		require.NoError(t, err)
	}

	_, err := s.SetMinedMulti(ctx, append(hashes(seeded), append(hashes(damaged), hashes(withParent)...)...), utxo.MinedBlockInfo{BlockID: 11, BlockHeight: 100, OnLongestChain: true})
	require.NoError(t, err)

	noParents := subtree.NewTxInpoints()
	stored, err := noParents.Serialize()
	require.NoError(t, err)

	for _, table := range []string{"tx_ident", "tx_mined"} {
		for _, tx := range []*bt.Tx{seeded, damaged} {
			_, err = s.pool.Exec(ctx, `UPDATE `+table+` SET tx_inpoints = $1, parent_lane_positions = NULL WHERE txid = $2`, stored, tx.TxIDChainHash()[:])
			require.NoError(t, err)
		}

		_, err = s.pool.Exec(ctx, `UPDATE `+table+` SET parent_lane_positions = NULL WHERE txid = $1`, withParent.TxIDChainHash()[:])
		require.NoError(t, err)
	}

	for _, tx := range []*bt.Tx{seeded, withParent} {
		_, err = s.pool.Exec(ctx, `UPDATE tx_mined SET block_id = 0 WHERE txid = $1`, tx.TxIDChainHash()[:])
		require.NoError(t, err)
	}

	dsn, ok := storeDSNs.Load(s)
	require.True(t, ok)
	storeURL, err := url.Parse(dsn.(string))
	require.NoError(t, err)

	pool, err := OpenLaneAuditPool(ctx, storeURL)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	tally, err := AuditLaneCoverage(ctx, pool, audit.NewChain([]audit.Block{{ID: 11, Height: 100, MinedSet: true}}, 0), []string{"tx_ident", "tx_mined"}, 0, nil, nil)
	require.NoError(t, err)
	require.Equal(t, int64(2), tally.Counts[audit.ParentsSeededNoInputs], "the seeded record's identity and containment rows")
	require.Equal(t, int64(4), tally.Counts[audit.ParentsMissing], "the damaged record's rows, and those of the seeded record that lists a parent")
}
