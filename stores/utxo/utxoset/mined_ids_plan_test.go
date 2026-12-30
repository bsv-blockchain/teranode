package utxoset

import (
	"context"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

// planNode is the part of one EXPLAIN (FORMAT JSON) node the plan assertions read.
type planNode struct {
	NodeType     string     `json:"Node Type"`
	RelationName string     `json:"Relation Name"`
	Alias        string     `json:"Alias"`
	ActualLoops  int        `json:"Actual Loops"`
	Filter       string     `json:"Filter"`
	JoinFilter   string     `json:"Join Filter"`
	Plans        []planNode `json:"Plans"`

	// ParentRelationship is "InitPlan" for a CTE or an uncorrelated sub-select.
	ParentRelationship string `json:"Parent Relationship"`
}

// walkPlan calls visit on every node of the plan, parents before children.
func walkPlan(n planNode, visit func(planNode)) {
	visit(n)

	for _, c := range n.Plans {
		walkPlan(c, visit)
	}
}

// explainUnderNoNestloop plans sql with the given arguments inside a transaction that has
// switched nested loops off, and returns the root plan node.
//
// enable_nestloop = off is how the test stands in for the bad row estimates mainnet produced
// at a 288-block partition boundary: a fresh partition with no statistics makes a hash join look
// cheap, and the planner is then free to build one wherever the statement lets it. A fenced
// LATERAL leaves it no such freedom, because a lateral reference can only be satisfied by a
// nested loop, so the setting changes the plan of an unfenced join and of nothing else.
func explainUnderNoNestloop(t *testing.T, s *Store, ctx context.Context, sql string, args ...any) planNode {
	t.Helper()

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	require.NoError(t, err)

	defer func() { _ = tx.Rollback(ctx) }()

	_, err = tx.Exec(ctx, `SET LOCAL enable_nestloop = off`)
	require.NoError(t, err)

	var raw []byte
	require.NoError(t, tx.QueryRow(ctx, "EXPLAIN (FORMAT JSON) "+sql, args...).Scan(&raw))

	var plans []struct {
		Plan planNode `json:"Plan"`
	}
	require.NoError(t, json.Unmarshal(raw, &plans))
	require.Len(t, plans, 1)

	return plans[0].Plan
}

// populateMembershipWindows writes n synthetic transactions straight into tx_mined and
// tx_body, spread evenly over six 288-block tx_mined partitions (and so 36 tx_body partitions),
// and returns their ids. Raw SQL rather than the store's write path, because the test needs
// enough live partitions for a seq scan of every one to be visible in a plan, and nothing about
// the rows' payload matters to the planner.
func populateMembershipWindows(t *testing.T, s *Store, ctx context.Context, base uint32, n int) [][]byte {
	t.Helper()

	const span = 6 * TxMinedPartitionBlocks

	for h := base; h < base+span; h += TxBodyPartitionBlocks {
		require.NoError(t, s.ensureTxMinedPartition(ctx, h))
		require.NoError(t, s.ensureTxBodyPartition(ctx, h))
	}

	_, err := s.pool.Exec(ctx, `
		INSERT INTO tx_mined (txid, mined_height, block_id, subtree_idx, created_height, flags)
		SELECT decode(lpad(to_hex(i), 64, '0'), 'hex'), $1::int + (i % $3::int), 1 + (i % $3::int), 0,
		       $1::int + (i % $3::int), 0
		  FROM generate_series(1, $2::int) AS g(i)`, base, n, span)
	require.NoError(t, err)

	_, err = s.pool.Exec(ctx, `
		INSERT INTO tx_body (created_height, txid, raw_tx)
		SELECT $1::int + (i % $3::int), decode(lpad(to_hex(i), 64, '0'), 'hex'), '\x00'::bytea
		  FROM generate_series(1, $2::int) AS g(i)`, base, n, span)
	require.NoError(t, err)

	rows, err := s.pool.Query(ctx, `
		SELECT decode(lpad(to_hex(i), 64, '0'), 'hex')
		  FROM generate_series(1, $1::int, $2::int) AS g(i)`, n, n/1000)
	require.NoError(t, err)

	var keys [][]byte

	for rows.Next() {
		var k []byte
		require.NoError(t, rows.Scan(&k))

		keys = append(keys, k)
	}

	rows.Close()
	require.NoError(t, rows.Err())

	return keys
}

// TestMinedReadsNeverScanEveryBodyWindow pins the plan shape of the two by-txid containment
// reads under the condition that stalled setTxMined on mainnet for minutes at a time.
//
// minedByTxidSQL fenced tx_mined behind a LATERAL with OFFSET 0 but joined tx_body outside the
// fence. When the estimates went wrong at a partition boundary, Postgres hash-joined the keys'
// containment rows against tx_body and seq-scanned every live tx_body partition for each 1024-key
// batch: 30 to 260 seconds, temp spills, and once ENOSPC. SetMinedMulti's read-back went
// through that statement, and only wanted block ids. Both statements are now held to: no hash
// or merge join anywhere, and no seq scan of any tx_body or tx_mined partition. The block-id
// read is held to more than that: it must not name tx_body at all.
func TestMinedReadsNeverScanEveryBodyWindow(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newUncheckpointedStore(t)

	keys := populateMembershipWindows(t, s, ctx, 576_000, 60_000)
	require.GreaterOrEqual(t, len(keys), 1000)

	assertFenced := func(t *testing.T, root planNode) (touchesBody bool) {
		walkPlan(root, func(n planNode) {
			require.NotEqual(t, "Hash Join", n.NodeType, "a hash join reads the whole of one side")
			require.NotEqual(t, "Merge Join", n.NodeType, "a merge join reads the whole of one side")

			if strings.HasPrefix(n.RelationName, "tx_body") {
				touchesBody = true
			}

			if strings.HasPrefix(n.RelationName, "tx_body") || strings.HasPrefix(n.RelationName, "tx_mined") {
				require.NotEqual(t, "Seq Scan", n.NodeType, "seq scan of %s", n.RelationName)
			}
		})

		return touchesBody
	}

	t.Run("minedByTxidSQL", func(t *testing.T) {
		root := explainUnderNoNestloop(t, s, ctx, minedByTxidSQL, keys, int32(0), true)
		require.True(t, assertFenced(t, root), "this read joins the body, so its plan must name tx_body")
	})

	t.Run("minedByTxidSQL naming the lane position", func(t *testing.T) {
		require.NoError(t, addLanePositionColumns(ctx, s.pool, laneColumnMigrationLimit))

		root := explainUnderNoNestloop(t, s, ctx, minedByTxidLaneSQL, keys, int32(0), true)
		require.True(t, assertFenced(t, root), "this read joins the body, so its plan must name tx_body")
	})

	t.Run("minedIDsByTxidSQL", func(t *testing.T) {
		root := explainUnderNoNestloop(t, s, ctx, minedIDsByTxidSQL, keys, int32(0))
		require.False(t, assertFenced(t, root), "the block-id read-back must never touch tx_body")
	})
}

// minedIDsViaLookup is minedIDsByTxid as it was before it had its own query: the whole
// containment read, payload and body included, reduced to block ids. It is the reference the
// equivalence test holds the narrow read to.
func minedIDsViaLookup(t *testing.T, s *Store, ctx context.Context, txids [][]byte,
	floor int32) map[chainhash.Hash][]uint32 {
	t.Helper()

	hs := make([]chainhash.Hash, 0, len(txids))

	for _, txid := range txids {
		var h chainhash.Hash

		copy(h[:], txid)

		hs = append(hs, h)
	}

	res := newLookupResult(len(hs))
	require.NoError(t, s.readMinedInto(ctx, hs, &res, floor))
	require.Empty(t, res.failed)

	out := make(map[chainhash.Hash][]uint32, len(res.found))
	for h, d := range res.found {
		out[h] = d.BlockIDs
	}

	return out
}

// TestMinedIDsByTxidMatchesTheFullContainmentRead holds the block-id read-back to the answer
// the full containment read gives, for transactions mined in several blocks, across a
// tx_mined partition boundary, at a floor that excludes the lower partition, and after an
// un-mine. Same keys, same ids, same (mined_height, block_id) order.
func TestMinedIDsByTxidMatchesTheFullContainmentRead(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newUncheckpointedStore(t)

	const base = 700_000 // partition 2430 covers 699,840 to 700,127

	txs := mkStoredTxs(t, s, base, 1_000, 6)

	// A transaction stored but never mined, and one never stored, must be absent from both.
	unminedTx := mkStoredTxs(t, s, base, 9_000, 1)[0]
	absent := mkTx(t, 1, 99_999)

	all := append(append(txHashes(txs), unminedTx.TxIDChainHash()), absent.TxIDChainHash())

	txids := make([][]byte, 0, len(all))
	for _, h := range all {
		txids = append(txids, h[:])
	}

	check := func(label string, floor int32) {
		t.Helper()

		got, err := s.minedIDsByTxid(ctx, txids, floor)
		require.NoError(t, err, label)
		require.Equal(t, minedIDsViaLookup(t, s, ctx, txids, floor), got, label)
		require.NotContains(t, got, *unminedTx.TxIDChainHash(), label)
		require.NotContains(t, got, *absent.TxIDChainHash(), label)
	}

	// Block ids deliberately descend as height rises, so an ORDER BY block_id alone would
	// differ, and two share a height, so height alone would leave the order undefined.
	blocks := []utxo.MinedBlockInfo{
		{BlockID: 90, BlockHeight: base + 5, SubtreeIdx: 1, OnLongestChain: true},
		{BlockID: 80, BlockHeight: base + 5, SubtreeIdx: 2},
		{BlockID: 70, BlockHeight: base + 100, SubtreeIdx: 0},
		{BlockID: 60, BlockHeight: base + 200, SubtreeIdx: 3}, // next tx_mined partition
	}

	for i, b := range blocks {
		_, err := s.SetMinedMulti(ctx, txHashes(txs[:len(txs)-i]), b)
		require.NoError(t, err)
	}

	check("several blocks across a partition boundary", 0)

	got, err := s.minedIDsByTxid(ctx, txids, 0)
	require.NoError(t, err)
	require.Equal(t, []uint32{80, 90, 70, 60}, got[*txs[0].TxIDChainHash()],
		"(mined_height, block_id) order: block id breaks the tie at one height, height wins otherwise")

	upper := int32((base + 200) / TxMinedPartitionBlocks * TxMinedPartitionBlocks)
	check("floor above the lower partition", upper)

	got, err = s.minedIDsByTxid(ctx, txids, upper)
	require.NoError(t, err)
	require.Equal(t, []uint32{60}, got[*txs[0].TxIDChainHash()], "the floor hides the lower partition")

	_, err = s.SetMinedMulti(ctx, txHashes(txs[:2]),
		utxo.MinedBlockInfo{BlockID: 80, BlockHeight: base + 5, UnsetMined: true})
	require.NoError(t, err)

	check("after un-mining one block", 0)

	got, err = s.minedIDsByTxid(ctx, txids, 0)
	require.NoError(t, err)
	require.Equal(t, []uint32{90, 70, 60}, got[*txs[0].TxIDChainHash()], "block 80 taken back")
}

// pinBase, pinLeaf and pinFloor are the partitions and the values TestStorePinsEveryStatementPlan
// writes into each statement where the store writes its own.
const (
	pinBase  = uint32(576_000)
	pinLeaf  = int64(3)
	pinFloor = int64(pinBase) + 2*int64(TxMinedPartitionBlocks)
)

// pinnedStatement is one statement of the package as the store runs it. leaf and floor say the
// store writes a leaf or a tx_mined floor into its text; scanByDesign that it reads a whole table
// by design and runs only inside scanByDesign, which turns the planner's scans back on.
type pinnedStatement struct {
	name         string
	sql          string
	leaf, floor  bool
	scanByDesign bool
}

// notPlannedStatements have no keyed plan to pin: DDL, session settings and full-table sweeps.
var notPlannedStatements = map[string]string{
	"expirePreservationsSQL": "full-table expiration sweep",
	"schemaSQL":              "DDL",
	"partitionSQL":           "DDL",
	"txIdentIndexSQL":        "DDL",
	"scanByDesignSQL":        "sets the planner switches and reads no table",
	"laneCoinMaxOffsetSQL":   "the offline conversion's walk of one partition by page range",
	"laneCoinUpdateSQL":      "the offline conversion's walk of one partition by page range, joined to a table that exists only during the run",
	"laneWalLowerSQL":        "ALTER SYSTEM, reads no table",
	"laneWalReloadSQL":       "reloads the configuration and reads no table",
	"lanePutBackReloadSQL":   "reloads the configuration and reads no table",
	"widthsTableSQL":         "DDL",
	"belowSchemaSQL":         "DDL",
	"belowWidthSQL":          "reads the one-row width record at startup",
	"belowPresentSQL":        "reads the catalog once at startup",
	"belowRecordWidthSQL":    "writes the one-row width record at startup",
	"belowLockParentSQL":     "takes a table lock",
	"widthsPresentSQL":       "reads the catalog once at startup",
	"readWidthsSQL":          "reads the one-row width record at startup",
	"writeWidthsSQL":         "writes the one-row width record at startup",
}

func pinnedStatements(journalPart, minedPart string) []pinnedStatement {
	parts := struct{ journal, mined string }{journalPart, minedPart}

	return []pinnedStatement{
		{name: "auditIdentitySQL", sql: inline(auditIdentitySQL, lit{1, pinLeaf}), leaf: true},
		{name: "auditPairsSQL", sql: auditPairsSQL},
		{name: "auditSampleSQL", sql: auditSampleSQL},
		{name: "belowClaimSQL", sql: belowClaimSQL},
		{name: "belowByTxidLaneSQL", sql: inline(belowByTxidLaneSQL, litBool(2, true))},
		{name: "belowByTxidLaneSQL", sql: inline(belowByTxidLaneSQL, litBool(2, false))},
		{name: "belowByTxidSQL", sql: inline(belowByTxidSQL, litBool(2, true))},
		{name: "belowByTxidSQL", sql: inline(belowByTxidSQL, litBool(2, false))},
		{name: "belowDroppedMarksSQL", sql: belowDroppedMarksSQL},
		{name: "belowDroppedSQL", sql: belowDroppedSQL},
		{name: "belowHighestSQL", sql: fmt.Sprintf(belowHighestSQL, pinBelow), scanByDesign: true},
		{name: "belowSettleSQL", sql: belowSettleSQL},
		{name: "belowForgetMarksSQL", sql: belowForgetMarksSQL},
		{name: "belowForgetPartitionSQL", sql: belowForgetPartitionSQL},
		{name: "belowHeldSQL", sql: belowHeldSQL},
		{name: "belowListedSQL", sql: fmt.Sprintf(belowListedSQL, pinBelow), scanByDesign: true},
		{name: "belowMarkSQL", sql: belowMarkSQL},
		{name: "belowProbeSQL", sql: belowProbeSQL},
		{name: "belowPartitionsSQL", sql: belowPartitionsSQL},
		{name: "belowRaiseDroppedSQL", sql: belowRaiseDroppedSQL},
		{name: "belowRefuseSQL", sql: belowRefuseSQL},
		{name: "belowSettledSQL", sql: belowSettledSQL},
		{name: "carriedBodySQL", sql: carriedBodySQL},
		{name: "carryFloorSQL", sql: carryFloorSQL},
		{name: "carryRecentlyMinedBodySQL", sql: carryRecentlyMinedBodySQL},
		{name: "carryUnminedBodiesLanesSQL", sql: carryUnminedBodiesLanesSQL, scanByDesign: true},
		{name: "carryUnminedBodySQL", sql: carryUnminedBodySQL},
		{name: "claimBlockSQL", sql: claimBlockSQL},
		{name: "claimForApplySQL", sql: claimForApplySQL},
		{name: "classifySQL", sql: classifySQL},
		{name: "clearMarkerSQL", sql: inline(clearMarkerSQL, lit{1, pinLeaf}), leaf: true},
		{name: "completeApplySQL", sql: completeApplySQL},
		{name: "conflictChildrenSQL", sql: conflictChildrenSQL},
		{name: "conflictingInputsSQL", sql: inline(conflictingInputsSQL, lit{1, pinLeaf}), leaf: true},
		{name: "conflictingReadSQL", sql: conflictingReadSQL},
		{name: "conflictingSQL", sql: conflictingSQL, scanByDesign: true},
		{name: "copyForwardLaneSQL", sql: fmt.Sprintf(copyForwardLaneSQL, parts.journal)},
		{name: "copyForwardSQL", sql: fmt.Sprintf(copyForwardSQL, parts.journal)},
		{name: "createIdentPlanLaneSQL", sql: inline(createIdentPlanLaneSQL, lit{25, pinFloor}), floor: true},
		{name: "createIdentPlanLaneSQL", sql: inline(createIdentPlanLaneForms[1], lit{25, pinFloor}), floor: true},
		{name: "createIdentPlanLaneSQL", sql: inline(createIdentPlanLaneForms[2], lit{25, pinFloor}), floor: true},
		{name: "createIdentPlanLaneSQL", sql: inline(createIdentPlanLaneForms[3], lit{25, pinFloor}), floor: true},
		{name: "createIdentPlanSQL", sql: inline(createIdentPlanSQL, lit{25, pinFloor}), floor: true},
		{name: "createMinedPlanLaneSQL", sql: inline(createMinedPlanLaneSQL, lit{24, pinFloor}), floor: true},
		{name: "createMinedPlanLaneSQL", sql: inline(createMinedPlanLaneForms[1], lit{24, pinFloor}), floor: true},
		{name: "createMinedPlanLaneSQL", sql: inline(createMinedPlanLaneForms[2], lit{24, pinFloor}), floor: true},
		{name: "createMinedPlanLaneSQL", sql: inline(createMinedPlanLaneForms[3], lit{24, pinFloor}), floor: true},
		{name: "createMinedPlanSQL", sql: inline(createMinedPlanSQL, lit{24, pinFloor}), floor: true},
		{name: "createSeedPlanLaneSQL", sql: createSeedPlanLaneSQL},
		{name: "createSeedPlanSQL", sql: createSeedPlanSQL},
		{name: "decorateSQL", sql: decorateSQL},
		{name: "createIdentPlanLaneSQL", sql: inline(createIdentPlanBelowForms[0], lit{25, pinFloor}), floor: true},
		{name: "createIdentPlanLaneSQL", sql: inline(createIdentPlanBelowForms[1], lit{25, pinFloor}), floor: true},
		{name: "createIdentPlanLaneSQL", sql: inline(createIdentPlanBelowForms[2], lit{25, pinFloor}), floor: true},
		{name: "createIdentPlanLaneSQL", sql: inline(createIdentPlanBelowForms[3], lit{25, pinFloor}), floor: true},
		{name: "deleteLockBelowSQL", sql: inline(deleteLockBelowSQL, lit{1, pinLeaf}), leaf: true},
		{name: "deleteLockSQL", sql: inline(deleteLockSQL, lit{1, pinLeaf}), leaf: true},
		{name: "deleteTxBelowSQL", sql: inline(deleteTxBelowSQL, lit{5, pinLeaf}), leaf: true},
		{name: "deleteLosersSQL", sql: deleteLosersSQL},
		{name: "deleteTxSQL", sql: inline(deleteTxSQL, lit{5, pinLeaf}), leaf: true},
		{name: "existingTxidsBelowSQL", sql: inline(existingTxidsBelowSQL, lit{5, pinFloor}), floor: true},
		{name: "existingTxidsSQL", sql: inline(existingTxidsSQL, lit{5, pinFloor}), floor: true},
		{name: "fencedRowsSQL", sql: fencedRowsSQL},
		{name: "findLosersSQL", sql: inline(findLosersSQL, lit{1, pinFloor}, lit{2, pinFloor + int64(TxMinedPartitionBlocks)}), floor: true},
		{name: "floorsSQL", sql: floorsSQL},
		{name: "forkMinedSQL", sql: inline(forkMinedSQL, lit{2, pinFloor}), floor: true},
		{name: "forkOnlySQL", sql: inline(forkOnlySQL, lit{2, pinFloor}, lit{3, pinFloor + int64(TxMinedPartitionBlocks)}), floor: true},
		{name: "getSpendSQL", sql: inline(getSpendSQL, lit{1, pinLeaf}), leaf: true},
		{name: "identitySpendersSQL", sql: first(identitySpendersCall(int16(pinLeaf), nil)), leaf: true},
		{name: "identByTxidLaneSQL", sql: inline(identByTxidLaneSQL, lit{1, pinLeaf}, litBool(3, true)), leaf: true},
		{name: "identByTxidLaneSQL", sql: inline(identByTxidLaneSQL, lit{1, pinLeaf}, litBool(3, false)), leaf: true},
		{name: "identByTxidSQL", sql: inline(identByTxidSQL, lit{1, pinLeaf}, litBool(3, true)), leaf: true},
		{name: "identByTxidSQL", sql: inline(identByTxidSQL, lit{1, pinLeaf}, litBool(3, false)), leaf: true},
		{name: "identityHeldSQL", sql: identityHeldSQL},
		{name: "inconsistentUnminedSQL", sql: inconsistentUnminedSQL},
		{name: "intentDeleteSQL", sql: intentDeleteSQL},
		{name: "intentInsertSQL", sql: intentInsertSQL},
		{name: "intentSelectSQL", sql: intentSelectSQL},
		{name: "invalidUTXOIndexSQL", sql: invalidUTXOIndexSQL},
		{name: "judgeSuspectsSQL", sql: inline(judgeSuspectsSQL, lit{2, pinFloor}, lit{3, pinFloor + int64(TxMinedPartitionBlocks)}), floor: true},
		{name: "laneAuditOwnPositionsSQL", sql: inline(laneAuditOwnPositionsSQL, lit{2, pinLeaf}), leaf: true},
		{name: "laneAuditTxBlocksSQL", sql: laneAuditTxBlocksSQL},
		{name: "laneCarrySQL", sql: laneCarrySQL},
		{name: "laneConvertIdentSQL", sql: inline(laneConvertIdentSQL, lit{1, pinLeaf}), leaf: true},
		{name: "laneConvertJournalSQL", sql: laneConvertJournalSQL},
		{name: "laneConvertMinedSQL", sql: laneConvertMinedSQL},
		{name: "laneConvertPreservedSQL", sql: laneConvertPreservedSQL},
		{name: "laneIdentsSQL", sql: first(laneIdentsCall(int16(pinLeaf), nil, 0)), leaf: true},
		{name: "laneInpointsSQL", sql: inline(laneInpointsSQL, lit{1, pinLeaf}), leaf: true},
		{name: "laneParentCopyIdentSQL", sql: inline(laneParentCopyIdentSQL, lit{1, pinLeaf}), leaf: true},
		{name: "laneParentCopyMinedSQL", sql: laneParentCopyMinedSQL},
		{name: "laneParentCopyPreservedSQL", sql: laneParentCopyPreservedSQL},
		{name: "laneParentCopyRowsSQL", sql: fmt.Sprintf(laneParentCopyRowsSQL, "tx_ident"), scanByDesign: true},
		{name: "laneParentCopyRowsSQL", sql: fmt.Sprintf(laneParentCopyRowsSQL, "tx_mined"), scanByDesign: true},
		{name: "laneParentCopyRowsSQL", sql: fmt.Sprintf(laneParentCopyRowsSQL, "preserved_parent"), scanByDesign: true},
		{name: "laneParentPositionsSQL", sql: laneParentPositionsSQL},
		{name: "laneRetireSQL", sql: first(laneRetireCall(int16(pinLeaf), nil, nil)), leaf: true},
		{name: "laneJournalKeptSQL", sql: fmt.Sprintf(laneJournalKeptSQL, ", lane_position", parts.journal)},
		{name: "laneJournalRowsSQL", sql: laneJournalRowsSQL},
		{name: "laneJournalScanSQL", sql: fmt.Sprintf(laneJournalScanSQL, ", lane_position", parts.journal), scanByDesign: true},
		{name: "lanePositionsSQL", sql: lanePositionsSQL},
		{name: "laneWindowCarrySQL", sql: laneWindowCarrySQL},
		{name: "laneWindowFirstSQL", sql: laneWindowFirstSQL},
		{name: "laneWindowBlockIDsSQL", sql: laneWindowBlockIDsSQL},
		{name: "laneWindowIdentParentSQL", sql: inline(laneWindowIdentParentSQL, lit{1, pinLeaf}), leaf: true},
		{name: "laneWindowIdentSQL", sql: inline(laneWindowIdentSQL, lit{1, pinLeaf}), leaf: true},
		{name: "laneWindowNextSQL", sql: laneWindowNextSQL},
		{name: "lockUnminedIdentLanesSQL", sql: inline(lockUnminedIdentLanesSQL, lit{1, pinLeaf}), leaf: true},
		{name: "lockUnminedIdentSQL", sql: inline(lockUnminedIdentSQL, lit{1, pinLeaf}), leaf: true},
		{name: "markOnLongestChainSQL", sql: inline(markOnLongestChainSQL, lit{1, pinLeaf}), leaf: true},
		{name: "minedByTxidLaneSQL", sql: inline(minedByTxidLaneSQL, lit{2, pinFloor}, litBool(3, true)), floor: true},
		{name: "minedByTxidLaneSQL", sql: inline(minedByTxidLaneSQL, lit{2, pinFloor}, litBool(3, false)), floor: true},
		{name: "minedByTxidSQL", sql: inline(minedByTxidSQL, lit{2, pinFloor}, litBool(3, true)), floor: true},
		{name: "minedByTxidSQL", sql: inline(minedByTxidSQL, lit{2, pinFloor}, litBool(3, false)), floor: true},
		{name: "minedIDsByTxidLaneSQL", sql: inline(minedIDsByTxidLaneSQL, lit{2, pinFloor}), floor: true},
		{name: "minedIDsByTxidSQL", sql: inline(minedIDsByTxidSQL, lit{2, pinFloor}), floor: true},
		{name: "minedPresentSQL", sql: minedPresentSQL},
		{name: "nettedBodiesSQL", sql: nettedBodiesSQL},
		{name: "nettedCoinsLaneSQL", sql: nettedCoinsLaneSQL},
		{name: "nettedCoinsSQL", sql: nettedCoinsSQL},
		{name: "nettedDeleteLaneSQL", sql: nettedDeleteLaneSQL},
		{name: "nettedDeleteSQL", sql: nettedDeleteSQL},
		{name: "nettedJournalLaneSQL", sql: nettedJournalLaneSQL},
		{name: "nettedJournalSQL", sql: nettedJournalSQL},
		{name: "nettedMinedLaneSQL", sql: nettedMinedLaneSQL},
		{name: "nettedMinedSQL", sql: nettedMinedSQL},
		{name: "nettedOwnSpentLaneSQL", sql: nettedOwnSpentLaneSQL},
		{name: "nettedOwnSpentSQL", sql: nettedOwnSpentSQL},
		{name: "noteConflictSQL", sql: noteConflictSQL},
		{name: "noteConflictingChildrenSQL", sql: noteConflictingChildrenSQL},
		{name: "parentCoinSQL", sql: parentCoinSQL},
		{name: "parentKnownBelowSQL", sql: parentKnownBelowSQL},
		{name: "parentKnownSQL", sql: parentKnownSQL},
		{name: "partitionLeafSQL", sql: fmt.Sprintf(partitionLeafSQL, "spend_journal")},
		{name: "partitionStateSQL", sql: partitionStateSQL},
		{name: "preDropCheckSQL", sql: fmt.Sprintf(preDropCheckSQL, parts.mined), scanByDesign: true},
		{name: "preserveClassifySQL", sql: inline(preserveClassifySQL, lit{1, pinLeaf}, lit{3, pinFloor}), floor: true, leaf: true},
		{name: "preserveParentLaneCoinSQL", sql: inline(preserveParentLaneCoinSQL, lit{6, pinFloor}, lit{7, pinFloor + int64(TxMinedPartitionBlocks)}), floor: true},
		{name: "preserveParentLaneParentCoinSQL", sql: inline(preserveParentLaneParentCoinSQL, lit{6, pinFloor}, lit{7, pinFloor + int64(TxMinedPartitionBlocks)}), floor: true},
		{name: "preserveParentLaneParentSQL", sql: inline(preserveParentLaneParentSQL, lit{6, pinFloor}, lit{7, pinFloor + int64(TxMinedPartitionBlocks)}), floor: true},
		{name: "preserveParentLaneSQL", sql: inline(preserveParentLaneSQL, lit{6, pinFloor}, lit{7, pinFloor + int64(TxMinedPartitionBlocks)}), floor: true},
		{name: "preserveParentSQL", sql: inline(preserveParentSQL, lit{6, pinFloor}, lit{7, pinFloor + int64(TxMinedPartitionBlocks)}), floor: true},
		{name: "preservedByTxidLaneSQL", sql: inline(preservedByTxidLaneSQL, litBool(2, true))},
		{name: "preservedByTxidLaneSQL", sql: inline(preservedByTxidLaneSQL, litBool(2, false))},
		{name: "preservedByTxidSQL", sql: inline(preservedByTxidSQL, litBool(2, true))},
		{name: "preservedByTxidSQL", sql: inline(preservedByTxidSQL, litBool(2, false))},
		{name: "reassignSQL", sql: inline(reassignSQL, lit{1, pinLeaf}), leaf: true},
		{name: "recentlyMinedInpointsSQL", sql: recentlyMinedInpointsSQL},
		{name: "reclaimCarriedBodyLanesSQL", sql: reclaimCarriedBodyLanesSQL, scanByDesign: true},
		{name: "reclaimCarriedBodySQL", sql: reclaimCarriedBodySQL, scanByDesign: true},
		{name: "reclaimHorizonSQL", sql: reclaimHorizonSQL, scanByDesign: true},
		{name: "recordMinedLaneParentSQL", sql: inline(recordMinedLaneParentSQL, lit{1, pinLeaf}, lit{6, pinFloor}), floor: true, leaf: true},
		{name: "recordMinedLaneSQL", sql: inline(recordMinedLaneSQL, lit{1, pinLeaf}, lit{6, pinFloor}), floor: true, leaf: true},
		{name: "recordMinedSQL", sql: inline(recordMinedSQL, lit{1, pinLeaf}, lit{6, pinFloor}), floor: true, leaf: true},
		{name: "recoverySelectSQL", sql: recoverySelectSQL},
		{name: "recoveryUpdateSQL", sql: recoveryUpdateSQL},
		{name: "recreateProbeBelowSQL", sql: inline(recreateProbeBelowSQL, lit{6, pinFloor}), floor: true},
		{name: "recreateProbeSQL", sql: inline(recreateProbeSQL, lit{6, pinFloor}), floor: true},
		{name: "refusedSpendLanesSQL", sql: refusedSpendLanesSQL},
		{name: "releaseIdentLockSQL", sql: inline(releaseIdentLockSQL, lit{1, pinLeaf}), leaf: true},
		{name: "releaseMinedLockSQL", sql: inline(releaseMinedLockSQL, lit{3, pinFloor}), floor: true},
		{name: "removeConflictingChildrenSQL", sql: removeConflictingChildrenSQL},
		{name: "removeMinedBlockIDsSQL", sql: removeMinedBlockIDsSQL},
		{name: "renewPreservedSQL", sql: renewPreservedSQL},
		{name: "setConflictingBelowSQL", sql: setConflictingBelowSQL},
		{name: "setConflictingIdentSQL", sql: inline(setConflictingIdentSQL, lit{1, pinLeaf}), leaf: true},
		{name: "setConflictingMinedSQL", sql: setConflictingMinedSQL},
		{name: "setConflictingSQL", sql: inline(setConflictingSQL, lit{1, pinLeaf}), leaf: true},
		{name: "setFlagsSQL", sql: setFlagsSQL},
		{name: "setLockedBelowSQL", sql: setLockedBelowSQL},
		{name: "setLockedIdentSQL", sql: inline(setLockedIdentSQL, lit{1, pinLeaf}), leaf: true},
		{name: "setLockedMinedSQL", sql: inline(setLockedMinedSQL, lit{4, pinFloor}), floor: true},
		{name: "setLockedSQL", sql: setLockedSQL},
		{name: "setMarkerSQL", sql: inline(setMarkerSQL, lit{1, pinLeaf}), leaf: true},
		{name: "slabHasIdentitySQL", sql: inline(slabHasIdentitySQL, lit{3, pinLeaf}), leaf: true},
		{name: "spendJournalLaneSQL", sql: spendJournalLaneSQL},
		{name: "spendJournalSQL", sql: spendJournalSQL},
		{name: "spendJournalTablesMissingVinSQL", sql: spendJournalTablesMissingVinSQL},
		{name: "spendLanesSQL", sql: spendLanesSQL},
		{name: "spenderLaneSQL", sql: spenderLaneSQL},
		{name: "spenderSQL", sql: spenderSQL},
		{name: "youngSpendSQL", sql: inline(youngSpendSQL, lit{4, pinFloor})},
		{name: "spendingDataSQL", sql: inline(spendingDataSQL, lit{1, pinLeaf}), leaf: true},
		{name: "spendsMadeBySQL", sql: spendsMadeBySQL},
		{name: "spentParentFactsLaneSQL", sql: inline(spentParentFactsLaneSQL, litBool(4, true))},
		{name: "spentParentFactsLaneSQL", sql: inline(spentParentFactsLaneSQL, litBool(4, false))},
		{name: "spentParentFactsSQL", sql: inline(spentParentFactsSQL, litBool(4, true))},
		{name: "spentParentFactsSQL", sql: inline(spentParentFactsSQL, litBool(4, false))},
		{name: "spentParentAnyFactsLaneSQL", sql: inline(spentParentAnyFactsLaneSQL, litBool(4, true))},
		{name: "spentParentAnyFactsLaneSQL", sql: inline(spentParentAnyFactsLaneSQL, litBool(4, false))},
		{name: "spentParentAnyFactsSQL", sql: inline(spentParentAnyFactsSQL, litBool(4, true))},
		{name: "spentParentAnyFactsSQL", sql: inline(spentParentAnyFactsSQL, litBool(4, false))},
		{name: "stampSuspectMarkerSQL", sql: inline(stampSuspectMarkerSQL, lit{1, pinLeaf}), leaf: true},
		{name: "stampPageSQL", sql: inline(stampPageSQL, lit{3, pinLeaf}, lit{6, pinFloor}, lit{7, pinFloor + int64(TxMinedPartitionBlocks)}), floor: true, leaf: true},
		{name: "stampUTXOsSQL", sql: stampUTXOsSQL},
		{name: "storedParentLanesBelowSQL", sql: storedParentLanesBelowSQL},
		{name: "storedParentLanesSQL", sql: storedParentLanesSQL},
		{name: "storedTxsSQL", sql: storedTxsSQL},
		{name: "stuckFlagLockBelowSQL", sql: stuckFlagLockBelowSQL},
		{name: "stuckFlagLockIdentSQL", sql: inline(stuckFlagLockIdentSQL, lit{1, pinLeaf}), leaf: true},
		{name: "stuckFlagLockMinedSQL", sql: inline(stuckFlagLockMinedSQL, lit{2, pinFloor}), floor: true},
		{name: "stuckFlagLockUtxoSQL", sql: inline(stuckFlagLockUtxoSQL, lit{1, pinLeaf}), leaf: true},
		{name: "stuckFlagVersionsSQL", sql: inline(stuckFlagVersionsSQL, lit{1, pinLeaf}, lit{3, pinFloor}), floor: true, leaf: true},
		{name: "stuckFlagVersionsBelowSQL", sql: inline(stuckFlagVersionsBelowSQL, lit{1, pinLeaf}, lit{3, pinFloor}), floor: true, leaf: true},
		{name: "suspectsInSlabSQL", sql: inline(suspectsInSlabSQL, lit{3, pinLeaf}, lit{4, pinFloor}), floor: true, leaf: true},
		{name: "tier2BelowLaneSQL", sql: inline(tier2BelowLaneSQL, lit{1, pinLeaf}, lit{5, pinFloor}, litBool(7, true)), floor: true, leaf: true},
		{name: "tier2BelowSQL", sql: inline(tier2BelowSQL, lit{1, pinLeaf}, lit{5, pinFloor}, litBool(7, true)), floor: true, leaf: true},
		{name: "tier2LaneSQL", sql: inline(tier2LaneSQL, lit{1, pinLeaf}, lit{5, pinFloor}, litBool(7, true)), floor: true, leaf: true},
		{name: "tier2LaneSQL", sql: inline(tier2LaneSQL, lit{1, pinLeaf}, lit{5, pinFloor}, litBool(7, false)), floor: true, leaf: true},
		{name: "tier2SQL", sql: inline(tier2SQL, lit{1, pinLeaf}, lit{5, pinFloor}, litBool(7, true)), floor: true, leaf: true},
		{name: "tier2SQL", sql: inline(tier2SQL, lit{1, pinLeaf}, lit{5, pinFloor}, litBool(7, false)), floor: true, leaf: true},
		{name: "txBodyWindowSQL", sql: txBodyWindowSQL},
		{name: "txMinedWindowSQL", sql: txMinedWindowSQL},
		{name: "unMineSQL", sql: unMineSQL},
		{name: "unminedBelowSQL", sql: unminedBelowSQL},
		{name: "unminedInpointsSQL", sql: unminedInpointsSQL},
		{name: "unminedLaneSQL", sql: unminedLaneSQL},
		{name: "unminedNoBlockBelowSQL", sql: unminedNoBlockBelowSQL},
		{name: "unminedNoBlockLaneSQL", sql: unminedNoBlockLaneSQL},
		{name: "unminedNoBlockSQL", sql: unminedNoBlockSQL},
		{name: "conflictingNoBlockSQL", sql: conflictingNoBlockSQL, scanByDesign: true},
		{name: "unminedSQL", sql: unminedSQL},
		{name: "unspendBelowLaneSQL", sql: inline(unspendBelowLaneSQL, lit{5, pinFloor}, lit{6, pinFloor}, lit{8, pinFloor}), floor: true},
		{name: "unspendBelowSQL", sql: inline(unspendBelowSQL, lit{5, pinFloor}, lit{6, pinFloor}, lit{8, pinFloor}), floor: true},
		{name: "unspendLaneSQL", sql: inline(unspendLaneSQL, lit{5, pinFloor}, lit{6, pinFloor + int64(TxMinedPartitionBlocks)}, lit{8, pinFloor}), floor: true},
		{name: "unspendSQL", sql: inline(unspendSQL, lit{5, pinFloor}, lit{6, pinFloor + int64(TxMinedPartitionBlocks)}, lit{8, pinFloor}), floor: true},
		{name: "unwindPresenceBelowSQL", sql: inline(unwindPresenceBelowSQL, lit{1, pinLeaf}, lit{5, pinFloor}), floor: true, leaf: true},
		{name: "unwindPresenceSQL", sql: inline(unwindPresenceSQL, lit{1, pinLeaf}, lit{5, pinFloor}), floor: true, leaf: true},
		{name: "unwindHistoricalSQL", sql: inline(unwindHistoricalSQL, lit{4, pinFloor})},
		{name: "utxoFactsLaneSQL", sql: inline(utxoFactsLaneSQL, litBool(5, true))},
		{name: "utxoFactsLaneSQL", sql: inline(utxoFactsLaneSQL, litBool(5, false))},
		{name: "utxoFactsSQL", sql: inline(utxoFactsSQL, litBool(5, true))},
		{name: "utxoFactsSQL", sql: inline(utxoFactsSQL, litBool(5, false))},
		{name: "utxoFactsAnyLaneSQL", sql: inline(utxoFactsAnyLaneSQL, litBool(5, true))},
		{name: "utxoFactsAnyLaneSQL", sql: inline(utxoFactsAnyLaneSQL, litBool(5, false))},
		{name: "utxoFactsAnySQL", sql: inline(utxoFactsAnySQL, litBool(5, true))},
		{name: "utxoFactsAnySQL", sql: inline(utxoFactsAnySQL, litBool(5, false))},
		{name: "utxoIndexStatsSQL", sql: utxoIndexStatsSQL},
		{name: "zeroUndoProbeSQL", sql: zeroUndoProbeSQL},
	}
}

var directPlannedTable = regexp.MustCompile(`(?i)\b(?:tx_ident|utxo|spend_journal|tx_mined|tx_body|tx_body_carry|preserved_parent|conflict_children|tx_below)\b`)

// directSQLLiterals finds direct SQL for planned tables in pool and batch calls.
func directSQLLiterals(parsed *ast.File) []*ast.BasicLit {
	var found []*ast.BasicLit
	ast.Inspect(parsed, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		sqlArg := 1
		if sel.Sel.Name == "Queue" {
			sqlArg = 0
		} else if sel.Sel.Name != "Query" && sel.Sel.Name != "QueryRow" && sel.Sel.Name != "Exec" {
			return true
		}
		if len(call.Args) <= sqlArg {
			return true
		}
		ast.Inspect(call.Args[sqlArg], func(n ast.Node) bool {
			lit, ok := n.(*ast.BasicLit)
			if !ok || lit.Kind != token.STRING {
				return true
			}
			text, err := strconv.Unquote(lit.Value)
			if err != nil {
				return true // The Go parser has already rejected invalid literals.
			}
			upper := strings.ToUpper(strings.TrimSpace(text))
			if strings.HasPrefix(upper, "ALTER TABLE ") || strings.HasPrefix(upper, "ANALYZE ") {
				return true
			}
			if directPlannedTable.MatchString(text) {
				found = append(found, lit)
			}
			return true
		})
		return true
	})
	return found
}

func TestStatementInventoryRejectsQueuedSQLLiteral(t *testing.T) {
	const source = `package fixture
	func queue() {
		batch.Queue("UPDATE tx_ident SET flags = 0 WHERE leaf = $1", leaf)
		batch.Queue(setLockedIdentSQL, leaf)
	}`
	parsed, err := parser.ParseFile(token.NewFileSet(), "fixture.go", source, 0)
	require.NoError(t, err)
	literals := directSQLLiterals(parsed)
	require.Len(t, literals, 1)
	require.Contains(t, literals[0].Value, "UPDATE tx_ident")
}

// requireStatementInventory fails on a statement of the package that pinnedStatements does not
// list, so a new statement is pinned, or listed as scanning by design, before it ships.
func requireStatementInventory(t *testing.T, stmts []pinnedStatement) {
	t.Helper()

	listed := map[string]bool{}
	for _, st := range stmts {
		listed[st.name] = true
	}

	for name := range notPlannedStatements {
		listed[name] = true
	}

	files, err := filepath.Glob("*.go")
	require.NoError(t, err)

	fset := token.NewFileSet()
	found := map[string]bool{}

	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}

		parsed, err := parser.ParseFile(fset, f, nil, 0)
		require.NoError(t, err)

		for _, lit := range directSQLLiterals(parsed) {
			require.Fail(t, "direct SQL against a planned table", "%s: name and inventory %s", fset.Position(lit.Pos()), lit.Value)
		}

		for _, decl := range parsed.Decls {
			gen, ok := decl.(*ast.GenDecl)
			if !ok || (gen.Tok != token.CONST && gen.Tok != token.VAR) {
				continue
			}

			for _, spec := range gen.Specs {
				for _, id := range spec.(*ast.ValueSpec).Names {
					if strings.HasSuffix(id.Name, "SQL") {
						found[id.Name] = true
						require.True(t, listed[id.Name], "%s (%s) is neither pinned nor listed as scanning by design", id.Name, f)
					}
				}
			}
		}
	}

	for name := range listed {
		require.True(t, found[name], "%s is listed but the package has no such statement", name)
	}
}

// pinTables are the tables a statement must reach by key, never by reading them whole.
var pinTables = []string{"utxo", "tx_ident", "spend_journal", "tx_mined", "tx_body", "tx_body_carry",
	"preserved_parent", "conflict_children", "tx_below"}

func isPinTable(rel string) bool {
	switch rel {
	case "tx_mined_stamped", "tx_mined_floor", "tx_body_carry_floor", "tx_below_partition", "tx_below_lane",
		"tx_below_state":
		return false
	}

	for _, table := range pinTables {
		if rel == table || strings.HasPrefix(rel, table+"_") {
			return true
		}
	}

	return false
}

var leafPartition = regexp.MustCompile(`^(utxo_p|tx_ident_l)([0-9]+)$`)

// planIssues lists what is wrong with one generic plan: a read of a whole table, a join method
// the pool has switched off, a nested loop that rescans its inner side per outer row, an array
// matched by a filter, and a partition below the floor or of another leaf where the store wrote
// one into the text. A full read of a partial index is the intended plan of the iterators that
// walk one, so it is allowed.
func planIssues(root pinNode, st pinnedStatement, partial map[string]bool, minedUpper map[string]int64, allowOrderedLeafRead bool) []string {
	var issues []string

	walkPinPlan(root, func(n pinNode) {
		rel := n.RelationName

		if allowOrderedLeafRead && orderedLeafRead(n) {
			return
		}

		switch {
		case isPinTable(rel) && (n.NodeType == "Seq Scan" || n.NodeType == "Parallel Seq Scan"):
			issues = append(issues, "seq scan of "+rel)
		case isPinTable(rel) && (n.NodeType == "Index Scan" || n.NodeType == "Index Only Scan") &&
			!keyedCond(n.IndexCond) && !partial[n.IndexName]:
			issues = append(issues, "full index scan of "+rel)
		case n.NodeType == "Bitmap Index Scan" && !strings.HasPrefix(n.IndexName, "pg_") &&
			!keyedCond(n.IndexCond) && !partial[n.IndexName]:
			issues = append(issues, "unkeyed bitmap scan of "+n.IndexName)
		case n.NodeType == "Hash Join" || n.NodeType == "Merge Join":
			issues = append(issues, n.NodeType)
		case n.NodeType == "Nested Loop" && len(n.Plans) == 2 && !probesByKey(n.Plans[1]):
			issues = append(issues, "nested loop rescanning "+n.Plans[1].NodeType)
		}

		if isPinTable(rel) && n.NodeType != "Bitmap Heap Scan" && !keyedCond(n.IndexCond) &&
			(strings.Contains(n.Filter, "ANY ($") || strings.Contains(n.JoinFilter, "ANY ($")) {
			issues = append(issues, "array filter on "+rel)
		}

		if upper, ok := minedUpper[rel]; ok && st.floor && upper <= pinFloor {
			issues = append(issues, "partition below the floor: "+rel)
		}

		if m := leafPartition.FindStringSubmatch(rel); m != nil && st.leaf && m[2] != strconv.FormatInt(pinLeaf, 10) {
			issues = append(issues, "partition of another leaf: "+rel)
		}
	})

	return issues
}

// orderedLeafRead is the plan Postgres 16 and earlier choose for leaf = L AND txid = ANY(...) on
// a leaf partition analysed while empty: the index read on the leaf alone, the array as a filter.
// Postgres 17 no longer builds that candidate.
func orderedLeafRead(n pinNode) bool {
	return leafPartition.MatchString(n.RelationName) && (n.NodeType == "Index Scan" || n.NodeType == "Index Only Scan") &&
		!keyedCond(n.IndexCond) && strings.Contains(n.Filter, "txid = ANY ($")
}

// keyedCond reports an index condition that names a column picking out a few rows: a txid, a
// ukey, a parent or a height. A condition on the leaf alone reads the whole leaf partition.
func keyedCond(cond string) bool {
	for _, col := range []string{"txid", "ukey", "parent_txid", "child_txid", "mined_height", "created_height", "window_start", "id ="} {
		if strings.Contains(cond, col) {
			return true
		}
	}

	return false
}

// probesByKey reports an inner side that reaches its rows through an index, or computes one row.
func probesByKey(n pinNode) bool {
	keyed := false

	walkPinPlan(n, func(c pinNode) {
		if strings.Contains(c.NodeType, "Index") || (c.NodeType == "Result" && len(c.Plans) == 0) {
			keyed = true
		}
	})

	return keyed
}

// pinNode is the part of one EXPLAIN (FORMAT JSON) node the pin reads.
type pinNode struct {
	NodeType     string    `json:"Node Type"`
	RelationName string    `json:"Relation Name"`
	IndexName    string    `json:"Index Name"`
	IndexCond    string    `json:"Index Cond"`
	Filter       string    `json:"Filter"`
	JoinFilter   string    `json:"Join Filter"`
	Plans        []pinNode `json:"Plans"`
}

func walkPinPlan(n pinNode, visit func(pinNode)) {
	visit(n)

	for _, c := range n.Plans {
		walkPinPlan(c, visit)
	}
}

// explainGeneric returns the generic plan of st as one connection of the pool makes it, under
// scanByDesign's settings where the store runs it under them.
func explainGeneric(t *testing.T, ctx context.Context, conn *pgxpool.Conn, st pinnedStatement) (pinNode, string) {
	t.Helper()

	q := "BEGIN; "
	if st.scanByDesign {
		q += scanByDesignSQL + "; "
	}

	q += "EXPLAIN (GENERIC_PLAN, FORMAT JSON) " + st.sql + "; ROLLBACK"

	res, err := conn.Conn().PgConn().Exec(ctx, q).ReadAll()
	_, _ = conn.Conn().PgConn().Exec(ctx, "ROLLBACK").ReadAll()
	require.NoError(t, err, st.name)

	var raw string

	for _, r := range res {
		if len(r.Rows) > 0 && len(r.FieldDescriptions) == 1 && string(r.FieldDescriptions[0].Name) == "QUERY PLAN" {
			raw = string(r.Rows[0][0])
		}
	}

	var plans []struct {
		Plan pinNode `json:"Plan"`
	}
	require.NoError(t, json.Unmarshal([]byte(raw), &plans), st.name)
	require.Len(t, plans, 1, st.name)

	return plans[0].Plan, raw
}

// pinBelow is one of the tx_below partitions TestStorePinsEveryStatementPlan makes.
const pinBelow = "tx_below_l5_p0"

// populateBelow writes n rows of lane 5 into tx_below, spread over its first two partitions of
// width positions, with the txids populateMembershipWindows uses.
func populateBelow(t *testing.T, s *Store, ctx context.Context, n int, width uint64) {
	t.Helper()

	_, err := s.pool.Exec(ctx, `
		INSERT INTO tx_below (lane_position, created_height, txid)
		SELECT $1::bigint + 1 + (i % 2) * $2::bigint + i, 900, decode(lpad(to_hex(i), 64, '0'), 'hex')
		  FROM generate_series(1, $3::int) AS g(i)`,
		lane.ToSigned(lane.Pack(5, 0)), int64(width), n) //nolint:gosec // test sizes
	require.NoError(t, err)
}

// pinPartitions makes six 288-block partitions of each range-partitioned table from pinBase and
// returns the first spend_journal and tx_mined partition, for the statements that name one.
func pinPartitions(t *testing.T, s *Store, ctx context.Context) (journal, mined string) {
	t.Helper()

	for h := pinBase; h < pinBase+6*TxMinedPartitionBlocks; h += TxBodyPartitionBlocks {
		require.NoError(t, s.ensureTxMinedPartition(ctx, h))
		require.NoError(t, s.ensureTxBodyPartition(ctx, h))
		require.NoError(t, s.ensureSpendJournalPartition(ctx, h))
	}

	first := func(parent string) string {
		var name string
		require.NoError(t, s.pool.QueryRow(ctx, `
			SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
			 WHERE i.inhparent = $1::regclass ORDER BY c.relname LIMIT 1`, parent).Scan(&name))

		return name
	}

	return first("spend_journal"), first("tx_mined")
}

// minedPartitionUppers maps each tx_mined partition to the height its range ends below.
func minedPartitionUppers(t *testing.T, s *Store, ctx context.Context) map[string]int64 {
	t.Helper()

	rows, err := s.pool.Query(ctx, `
		SELECT c.relname, (regexp_match(pg_get_expr(c.relpartbound, c.oid), 'TO \(''?(-?[0-9]+)''?\)'))[1]::bigint
		  FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
		 WHERE i.inhparent = 'tx_mined'::regclass`)
	require.NoError(t, err)

	uppers := map[string]int64{}

	for rows.Next() {
		var (
			name  string
			upper int64
		)

		require.NoError(t, rows.Scan(&name, &upper))
		uppers[name] = upper
	}

	require.NoError(t, rows.Err())
	require.GreaterOrEqual(t, len(uppers), 6)

	return uppers
}

// populateLeaves writes n identity rows, one in ten off chain, and two UTXOs for each, straight
// into tx_ident and utxo, so each leaf partition is the size at which reading it whole costs more
// than probing it, as on a running node.
func populateLeaves(t *testing.T, s *Store, ctx context.Context, n int) {
	t.Helper()

	_, err := s.pool.Exec(ctx, `
		INSERT INTO tx_ident (leaf, txid, created_height, off_chain_since, flags)
		SELECT (get_byte(h, 0) & 7)::smallint, h, 100, CASE WHEN i % 10 = 0 THEN 100 END, 0
		  FROM generate_series(1, $1::int) AS g(i), LATERAL (SELECT sha256(int8send(i)) AS h) AS x`, n)
	require.NoError(t, err)

	_, err = s.pool.Exec(ctx, `
		INSERT INTO utxo (satoshis, created_height, spendable_from, leaf, ukey, txid, script)
		SELECT 1000, 100, 100, (get_byte(h, 0) & 7)::smallint,
		       encode(substr(h, 1, 12) || int4send(v), 'hex')::uuid, h, '\x51'::bytea
		  FROM generate_series(1, $1::int) AS g(i), LATERAL (SELECT sha256(int8send(i)) AS h) AS x,
		       generate_series(0, 1) AS o(v)`, n)
	require.NoError(t, err)
}

// TestStorePinsEveryStatementPlan plans every statement of the package on the pool's settings, in
// the state that broke reused plans (tables analysed while empty) and populated, and fails on a
// read of a whole table, a rescan, or a partition the statement's floor or leaf rules out.
func TestStorePinsEveryStatementPlan(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newLaneStore(t)
	require.NoError(t, s.PrepareLaneSchema(ctx))

	journal, mined := pinPartitions(t, s, ctx)

	// The tx_below schema a store at lanes has, with two partitions of lane 5.
	require.NoError(t, s.openBelow(ctx))
	s.belowWidth = 1 << 20
	require.NoError(t, s.ensureBelowPartitions(ctx, []uint64{lane.Pack(5, 1), lane.Pack(5, 1<<20+1)}))

	stmts := pinnedStatements(journal, mined)
	requireStatementInventory(t, stmts)

	partial := map[string]bool{}
	rows, err := s.pool.Query(ctx, `SELECT c.relname FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid WHERE i.indpred IS NOT NULL`)
	require.NoError(t, err)

	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		partial[name] = true
	}

	require.NoError(t, rows.Err())

	minedUpper := minedPartitionUppers(t, s, ctx)

	var version int

	require.NoError(t, s.pool.QueryRow(ctx, `SELECT current_setting('server_version_num')::int`).Scan(&version))

	check := func(state string, allowOrderedLeafRead bool) []string {
		conn, err := s.pool.Acquire(ctx)
		require.NoError(t, err)

		defer conn.Release()

		var failed []string

		for _, st := range stmts {
			root, raw := explainGeneric(t, ctx, conn, st)
			if st.scanByDesign {
				continue
			}

			issues := planIssues(root, st, partial, minedUpper, allowOrderedLeafRead)

			if (strings.Contains(st.sql, ") IS TRUE") || strings.Contains(st.sql, ") IS NOT TRUE")) &&
				!strings.Contains(raw, "hashed SubPlan") {
				issues = append(issues, "membership test not hashed, so rescanned per row")
			}

			if len(issues) > 0 {
				failed = append(failed, fmt.Sprintf("%s: %s", st.name, strings.Join(issues, ", ")))
			}
		}

		return failed
	}

	// A new database analysed while empty. On Postgres 16 and earlier the leaf reads take the
	// ordered plan here (orderedLeafRead) until the first automatic ANALYZE of the partition.
	_, err = s.pool.Exec(ctx, "ANALYZE")
	require.NoError(t, err)

	freshFailed := check("new database analysed while empty", version < 170000)

	// A new node's first analyse: a few hundred rows in each leaf partition, small enough that
	// reading one whole is cheap in the planner's view.
	for i := 0; i < 4000; i++ {
		_, err := s.Create(ctx, mkTx(t, 2, uint64(10_000+i)), 100)
		require.NoError(t, err)
	}

	_, err = s.pool.Exec(ctx, "ANALYZE")
	require.NoError(t, err)

	smallFailed := check("small leaf partitions", false)

	// A live node after an operator's ANALYZE: the leaf partitions hold rows, and the 288-block
	// partitions ahead of the tip, and preserved_parent, are analysed while still empty.
	populateLeaves(t, s, ctx, 200_000)

	_, err = s.pool.Exec(ctx, "ANALYZE")
	require.NoError(t, err)

	emptyFailed := check("partitions analysed while empty", false)

	// Populated: rows across every leaf and every partition, then analysed.
	populateMembershipWindows(t, s, ctx, pinBase, 30_000)
	populateBelow(t, s, ctx, 30_000, 1<<20)

	_, err = s.pool.Exec(ctx, "ANALYZE")
	require.NoError(t, err)

	populatedFailed := check("populated", false)

	require.Empty(t, freshFailed, "new database analysed while empty")
	require.Empty(t, smallFailed, "small leaf partitions")
	require.Empty(t, emptyFailed, "partitions analysed while empty")
	require.Empty(t, populatedFailed, "populated")
}

// TestStoreLocksOnlyThePartitionsItReads runs a leaf read and a floor read on the plan their
// connection keeps and reads pg_locks from another connection before the transaction ends: the
// other leaves and the partitions below the floor must hold no lock of theirs.
func TestStoreLocksOnlyThePartitionsItReads(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newLaneStore(t)
	require.NoError(t, s.PrepareLaneSchema(ctx))
	pinPartitions(t, s, ctx)
	minedUpper := minedPartitionUppers(t, s, ctx)

	txid := make([]byte, 32)
	txid[0] = byte(pinLeaf)

	txids := [][]byte{txid}
	_, ids, los, his := liveUTXOArgs(txids)

	pinUpper := int64(pinFloor) + TxMinedPartitionBlocks

	cases := []struct {
		name  string
		sql   string
		args  []any
		leaf  bool
		upper int64
	}{
		{"auditIdentitySQL", inline(auditIdentitySQL, lit{1, pinLeaf}), []any{txids}, true, 0},
		{"stampSuspectMarkerSQL", inline(stampSuspectMarkerSQL, lit{1, pinLeaf}), []any{txids, int32(pinBase)}, true, 0},
		{"identByTxidSQL body", inline(identByTxidSQL, lit{1, pinLeaf}, litBool(3, true)), []any{txids}, true, 0},
		{"identByTxidSQL no body", inline(identByTxidSQL, lit{1, pinLeaf}, litBool(3, false)), []any{txids}, true, 0},
		{"minedByTxidSQL body", inline(minedByTxidSQL, lit{2, pinFloor}, litBool(3, true)), []any{txids}, false, 0},
		{"minedByTxidSQL no body", inline(minedByTxidSQL, lit{2, pinFloor}, litBool(3, false)), []any{txids}, false, 0},
		{"identByTxidLaneSQL no body", inline(identByTxidLaneSQL, lit{1, pinLeaf}, litBool(3, false)), []any{txids}, true, 0},
		{"minedByTxidLaneSQL no body", inline(minedByTxidLaneSQL, lit{2, pinFloor}, litBool(3, false)), []any{txids}, false, 0},
		{"tier2SQL no body", inline(tier2SQL, lit{1, pinLeaf}, lit{5, pinFloor}, litBool(7, false)), []any{ids, los, his, FlagLocked}, true, 0},
		{"tier2LaneSQL no body", inline(tier2LaneSQL, lit{1, pinLeaf}, lit{5, pinFloor}, litBool(7, false)), []any{ids, los, his, FlagLocked}, true, 0},
		{"setLockedIdentSQL", inline(setLockedIdentSQL, lit{1, pinLeaf}), []any{txids, true, FlagLocked}, true, 0},
		{"releaseMinedLockSQL", inline(releaseMinedLockSQL, lit{3, pinFloor}), []any{txids, FlagLocked}, false, 0},
		{"findLosersSQL", inline(findLosersSQL, lit{1, pinFloor}, lit{2, pinUpper}), []any{[]int32{}, []int32{}}, false, pinUpper},
	}

	conn, err := s.pool.Acquire(ctx)
	require.NoError(t, err)

	defer conn.Release()

	for _, c := range cases {
		args := c.args

		for i := 0; i < 2; i++ {
			rows, err := conn.Query(ctx, c.sql, args...)
			require.NoError(t, err, c.name)
			rows.Close()
			require.NoError(t, rows.Err(), c.name)
		}

		tx, err := conn.Begin(ctx)
		require.NoError(t, err)

		rows, err := tx.Query(ctx, c.sql, args...)
		require.NoError(t, err, c.name)
		rows.Close()
		require.NoError(t, rows.Err(), c.name)

		var locked []string
		require.NoError(t, s.pool.QueryRow(ctx, `
			SELECT coalesce(array_agg(c.relname::text), '{}') FROM pg_locks l JOIN pg_class c ON c.oid = l.relation
			 WHERE l.pid = $1 AND c.relkind = 'r'`, int32(conn.Conn().PgConn().PID())).Scan(&locked)) //nolint:gosec // a pid fits int32

		require.NoError(t, tx.Rollback(ctx))
		require.NotEmpty(t, locked, c.name)

		for _, rel := range locked {
			if m := leafPartition.FindStringSubmatch(rel); m != nil && c.leaf {
				require.Equal(t, strconv.FormatInt(pinLeaf, 10), m[2], "%s locked %s", c.name, rel)
			}

			if upper, ok := minedUpper[rel]; ok {
				require.Greater(t, upper, pinFloor, "%s locked %s, below its floor", c.name, rel)

				if c.upper > 0 {
					require.Less(t, upper-TxMinedPartitionBlocks, c.upper, "%s locked %s, above its upper bound", c.name, rel)
				}
			}
		}
	}
}

// first is the statement text of a (statement, arguments) pair, for planning what a caller runs.
func first(sql string, _ []any) string { return sql }
