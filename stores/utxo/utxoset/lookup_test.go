package utxoset

import (
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// TestGetServesAMinedTransactionFromTheMembershipTable: no identity row exists, so the
// block ids, heights and subtree index come from tx_mined, and the body from its partition.
func TestGetServesAMinedTransactionFromTheMembershipTable(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	tx := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, tx, 700_100, utxo.WithMinedBlockInfo(
		utxo.MinedBlockInfo{BlockID: 42, BlockHeight: 700_100, SubtreeIdx: 3, OnLongestChain: true}))
	require.NoError(t, err)

	got, err := s.Get(ctx, tx.TxIDChainHash(), fields.BlockIDs, fields.BlockHeights, fields.Tx)
	require.NoError(t, err)
	require.Equal(t, []uint32{42}, got.BlockIDs)
	require.Equal(t, []uint32{700_100}, got.BlockHeights)
	require.Equal(t, []int{3}, got.SubtreeIdxs)
	require.NotNil(t, got.Tx, "the body is inside its partition")
	require.Equal(t, uint32(0), got.UnminedSince)
}

// TestGetServesAnOldParentFromItsUTXOOnceTheWindowIsGone: the tx_mined partition was dropped,
// the transaction still has a live UTXO, and the UTXO's block facts are the answer. Fee,
// size, inputs and subtree index are zero, which is what a pruned SV Node can say too.
func TestGetServesAnOldParentFromItsUTXOOnceTheWindowIsGone(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	tx := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, tx, 100, utxo.WithMinedBlockInfo(
		utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 100, OnLongestChain: true}))
	require.NoError(t, err)

	require.Equal(t, 1, retireWindows(t, s, ctx, 0, map[uint32]uint32{100: 7}))

	got, err := s.Get(ctx, tx.TxIDChainHash(), fields.BlockIDs, fields.BlockHeights)
	require.NoError(t, err)
	require.Equal(t, []uint32{7}, got.BlockIDs)
	require.Equal(t, []uint32{100}, got.BlockHeights)
	require.Equal(t, []int{0}, got.SubtreeIdxs)
	require.Equal(t, uint64(0), got.Fee)
	require.Nil(t, got.TxInpoints.ParentTxHashes)
}

// TestGetNeverAnswersBlockIdsFromTheUTXOWhileAMembershipRowExists pins the read order. A
// UTXO holds one block id; a transaction stamped into two blocks must report both while
// the partition lives, which only the membership table can do.
func TestGetNeverAnswersBlockIdsFromTheUTXOWhileAMembershipRowExists(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	tx := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, tx, 700_100, utxo.WithMinedBlockInfo(
		utxo.MinedBlockInfo{BlockID: 42, BlockHeight: 700_100, OnLongestChain: true}))
	require.NoError(t, err)

	// A second block at the same height stamps it.
	_, err = s.SetMinedMulti(ctx, hashes(tx), utxo.MinedBlockInfo{BlockID: 43, BlockHeight: 700_100})
	require.NoError(t, err)

	got, err := s.Get(ctx, tx.TxIDChainHash(), fields.BlockIDs)
	require.NoError(t, err)
	require.Equal(t, []uint32{42, 43}, got.BlockIDs, "both blocks, in (mined_height, block_id) order")
}

// TestGetServesAFullySpentTransactionPastItsWindowWhileItsJournalLeafLives is the case block
// validation asks about on most blocks above the highest checkpoint.
//
// This test used to assert ErrTxNotFound for exactly this state, and that was wrong by design:
// membership retires 1440 blocks after the parent was MINED and the journal 1440 blocks after
// the UTXO was SPENT, so the two are counted from different clocks and a parent can lose its
// partition while its journal row still stands. During that window the store CAN answer, and it
// must: the alternative is a BlockIncompleteError the caller retries forever. Both the base
// branch and aerospike keep a fully-spent parent answerable for a window after the spend.
//
// TestGetStillReportsNotFoundOnceTheJournalLeafIsGoneToo in spent_parent_test.go is the other
// half: past both retentions the transaction really is gone, which is aerospike's behaviour
// after its delete-at-height and what the shared suite's pruning test requires.
func TestGetServesAFullySpentTransactionPastItsWindowWhileItsJournalLeafLives(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	parent := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, parent, 100, utxo.WithMinedBlockInfo(
		utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 100, OnLongestChain: true}))
	require.NoError(t, err)

	// The child is mined at 900, past the height partition 0 will be stamped at (863): a partition
	// cannot drop while an undo partition covering a height below its stamped_at is attached,
	// so a spend inside partition 0 would keep the partition alive for as long as the journal row,
	// and this test needs the partition gone with the journal row still there.
	spendOneOutputInBlock(t, s, ctx, parent, 0, 900, 8)

	dropped := retireWindows(t, s, ctx, 0, map[uint32]uint32{100: 7})
	require.Equal(t, 1, dropped, "the partition has to be gone for this test to mean anything")

	got, err := s.Get(ctx, parent.TxIDChainHash(), fields.BlockIDs, fields.BlockHeights)
	require.NoError(t, err)
	require.Equal(t, []uint32{7}, got.BlockIDs)
	require.Equal(t, []uint32{100}, got.BlockHeights)

	// And once the journal leaf goes too, there is genuinely nothing left.
	_, err = s.dropSpendJournalPartitionsBelow(ctx, 2_000)
	require.NoError(t, err)

	_, err = s.Get(ctx, parent.TxIDChainHash())
	require.True(t, errors.Is(err, errors.ErrTxNotFound))
}

// TestBatchDecorateFollowsTheSameOrder: one mempool row, one membership row, one UTXO-only
// parent and one unknown, in a single call.
func TestBatchDecorateFollowsTheSameOrder(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	mempool := mkTx(t, 1, 5_001)
	_, err := s.Create(ctx, mempool, 700_200)
	require.NoError(t, err)

	mined := mkTx(t, 1, 5_002)
	_, err = s.Create(ctx, mined, 700_100, utxo.WithMinedBlockInfo(
		utxo.MinedBlockInfo{BlockID: 42, BlockHeight: 700_100, OnLongestChain: true}))
	require.NoError(t, err)

	old := mkTx(t, 1, 5_003)
	_, err = s.Create(ctx, old, 100, utxo.WithMinedBlockInfo(
		utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 100, OnLongestChain: true}))
	require.NoError(t, err)
	require.Equal(t, 1, retireWindows(t, s, ctx, 0, map[uint32]uint32{100: 7}))

	unknown := mkTx(t, 1, 5_004)

	items := []*utxo.UnresolvedMetaData{
		{Hash: *mempool.TxIDChainHash()}, {Hash: *mined.TxIDChainHash()},
		{Hash: *old.TxIDChainHash()}, {Hash: *unknown.TxIDChainHash()},
	}
	require.NoError(t, s.BatchDecorate(ctx, items, fields.BlockIDs))

	require.NoError(t, items[0].Err)
	require.Empty(t, items[0].Data.BlockIDs)
	require.NoError(t, items[1].Err)
	require.Equal(t, []uint32{42}, items[1].Data.BlockIDs)
	require.NoError(t, items[2].Err)
	require.Equal(t, []uint32{7}, items[2].Data.BlockIDs)
	require.True(t, errors.Is(items[3].Err, errors.ErrTxNotFound))
}

// TestBlockIdRecoveryReadsTheMembershipRow pins what quick validation and legacy sync do on
// a retry: Get the first non-coinbase transaction with fields.BlockIDs and reuse BlockIDs[0].
// That transaction has no identity row in this design; the answer comes from tx_mined.
// services/blockvalidation/quick_validate.go:429-444, services/legacy/netsync/handle_block.go:1236-1262.
func TestBlockIdRecoveryReadsTheMembershipRow(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	first := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, first, 700_100, utxo.WithMinedBlockInfo(
		utxo.MinedBlockInfo{BlockID: 42, BlockHeight: 700_100, OnLongestChain: true}))
	require.NoError(t, err)

	got, err := s.Get(ctx, first.TxIDChainHash(), fields.BlockIDs)
	require.NoError(t, err)
	require.Len(t, got.BlockIDs, 1)
	require.Equal(t, uint32(42), got.BlockIDs[0])
}

// TestBatchDecorateResolvesEveryLeafOfAMultiLeafBatch pins what the leaf-scalar identity probe
// changed: the statement now runs once per leaf group instead of once for the batch, so a
// grouping that dropped a leaf, or a group whose txids were sent under the wrong leaf, would
// answer for some transactions and report the rest as missing.
//
// The batch is deliberately large enough to cover every leaf. LeafFor is the first byte of the
// txid masked to NumLeaves, so a handful of random transactions is not enough to guarantee it;
// the loop keeps creating until every leaf has at least one and then checks the count.
func TestBatchDecorateResolvesEveryLeafOfAMultiLeafBatch(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	seen := map[int16]int{}
	items := make([]*utxo.UnresolvedMetaData, 0, 64)

	for sats := uint64(5_000); len(seen) < NumLeaves && sats < 5_200; sats++ {
		tx := mkTx(t, 1, sats)
		_, err := s.Create(ctx, tx, 700_100)
		require.NoError(t, err)

		seen[LeafFor(hashBytes(tx))]++

		items = append(items, &utxo.UnresolvedMetaData{Hash: *tx.TxIDChainHash()})
	}

	require.Len(t, seen, NumLeaves, "the batch has to span every leaf for this to prove anything")

	require.NoError(t, s.BatchDecorate(ctx, items, fields.BlockIDs))

	for _, it := range items {
		require.NoError(t, it.Err, "%s", it.Hash.String())
		require.NotNil(t, it.Data)
	}
}

// TestSetMinedMultiAnswersForEveryLeafOfAMultiLeafBatch is the same proof on the record-mined
// path, where the per-leaf-group insert copies each transaction's payload from its identity
// row and the read-back has to name every transaction the caller asked about. The interface
// says every hash appears in the answer or the call fails, and a leaf grouping that lost a
// group would fail the whole batch rather than answer wrongly -- which is the right direction,
// and still worth pinning.
func TestSetMinedMultiAnswersForEveryLeafOfAMultiLeafBatch(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	seen := map[int16]int{}
	hashList := make([]*chainhash.Hash, 0, 64)

	for sats := uint64(6_000); len(seen) < NumLeaves && sats < 6_200; sats++ {
		tx := mkTx(t, 1, sats)
		_, err := s.Create(ctx, tx, 700_100)
		require.NoError(t, err)

		seen[LeafFor(hashBytes(tx))]++

		hashList = append(hashList, tx.TxIDChainHash())
	}

	require.Len(t, seen, NumLeaves)

	// Off the longest chain, so the markers stay set and the identity rows are provably what
	// the insert copied from.
	got, err := s.SetMinedMulti(ctx, hashList, utxo.MinedBlockInfo{BlockID: 42, BlockHeight: 700_100})
	require.NoError(t, err)
	require.Len(t, got, len(hashList))

	for _, h := range hashList {
		require.Equal(t, []uint32{42}, got[*h], "%s", h.String())
	}
}

// At lanes a settled transaction has no identity row and its coins, or their undo copies, stay at
// (0,0): it answers with no block. Below lanes that state breaks invariant I1 and fails the read.
func TestGetAtLanesAnswersASettledTransactionWithNoBlock(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newLaneCopyStore(t)

	positions := make([]uint64, 8)
	for i := range positions {
		positions[i] = lane.Pack(11, uint64(i)+1) //nolint:gosec // i counts up from 0
	}

	s.SetLanePositionSource(tests.NewScriptedLanePositions(positions...))
	t.Cleanup(func() { s.SetLanePositionSource(nil) })

	live := mkTx(t, 1, 5_000)
	spent := mkTx(t, 1, 6_000)

	for _, tx := range []*bt.Tx{live, spent} {
		_, err := s.Create(ctx, tx, 700_100)
		require.NoError(t, err)
	}

	spendOneOutput(t, s, ctx, spent, 0, 700_101)
	require.Zero(t, utxoCount(t, s, ctx, spent), "fixture: fully spent")

	want := map[*bt.Tx]uint64{}

	for _, tx := range []*bt.Tx{live, spent} {
		md, err := s.Get(ctx, tx.TxIDChainHash(), fields.LanePosition)
		require.NoError(t, err)
		require.True(t, lane.Valid(md.LanePosition), "fixture: a lane position")

		want[tx] = md.LanePosition

		dropIdentityRow(t, s, ctx, tx)

		_, err = s.Get(ctx, tx.TxIDChainHash(), fields.BlockIDs)
		require.ErrorIs(t, err, errors.ErrStorageError, "below lanes: invariant I1")
	}

	require.NotEqual(t, want[live], want[spent])

	atLanes(t, s)

	for _, tx := range []*bt.Tx{live, spent} {
		got, err := s.Get(ctx, tx.TxIDChainHash(), fields.BlockIDs, fields.BlockHeights)
		require.NoError(t, err)
		require.Empty(t, got.BlockIDs)
		require.Empty(t, got.BlockHeights)

		// The lane forms of each step, from the coin or its undo copy.
		got, err = s.Get(ctx, tx.TxIDChainHash(), fields.BlockIDs, fields.LanePosition)
		require.NoError(t, err)
		require.Empty(t, got.BlockIDs)
		require.Equal(t, want[tx], got.LanePosition)
	}
}

// A transaction mined below lanes whose undo copies the stamp left at (0,0) keeps its block, and
// its lane position, at lanes: from a copy the stamp reached, or else from its containment row.
func TestLookupAtLanesKeepsTheBlockOfACopySpentBeforeTheStamp(t *testing.T) {
	for _, tc := range []struct {
		name        string
		outputs     int
		spendBefore []uint32
		spendAfter  []uint32
		secondTier  bool
	}{
		{name: "sibling copy spent after the stamp", outputs: 2, spendBefore: []uint32{0}, spendAfter: []uint32{1}},
		{name: "every copy spent before the stamp", outputs: 1, spendBefore: []uint32{0}, secondTier: true},
		{name: "every copy spent after the stamp", outputs: 1, spendAfter: []uint32{0}},
	} {
		for _, withLane := range []bool{false, true} {
			name := tc.name
			if withLane {
				name += ", with lane"
			}

			t.Run(name, func(t *testing.T) {
				s, ctx := newUncheckpointedStore(t)
				if withLane {
					s, ctx = newLaneCopyStore(t)

					s.SetLanePositionSource(tests.NewScriptedLanePositions(lane.Pack(11, 1), lane.Pack(11, 2), lane.Pack(11, 3)))
					t.Cleanup(func() { s.SetLanePositionSource(nil) })
				}

				parent := mkTx(t, tc.outputs, 5_000)
				_, err := s.Create(ctx, parent, 99)
				require.NoError(t, err)
				_, err = s.SetMinedMulti(ctx, hashes(parent), utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 100, OnLongestChain: true})
				require.NoError(t, err)

				for _, vout := range tc.spendBefore {
					spendOneOutput(t, s, ctx, parent, vout, 101)
				}

				tip := stampThrough(t, s, ctx, 0, map[uint32]uint32{100: 7})

				for _, vout := range tc.spendAfter {
					spendOneOutput(t, s, ctx, parent, vout, tip)
				}

				// The containment row now sits below the first tier's height floor.
				require.NoError(t, s.SetBlockHeight(tip+2*TxMinedPartitionBlocks))

				h := *parent.TxIDChainHash()

				for _, lanes := range []bool{false, true} {
					if lanes {
						atLanes(t, s)
					}

					sent := testutil.ToFloat64(lookupTier2Keys.WithLabelValues("undo_zero"))
					empty := testutil.ToFloat64(lookupTier2Empty)

					// miss is a transaction the store never held, which no tier answers.
					miss := chainhash.Hash{0xee}

					res, err := s.lookupManyLane(ctx, []chainhash.Hash{h, miss}, false, false, withLane)
					require.NoError(t, err)
					require.Contains(t, res.found, h, "lanes=%v", lanes)
					require.Equal(t, []uint32{7}, res.found[h].BlockIDs, "lanes=%v", lanes)
					require.NotContains(t, res.found, miss)
					require.Equal(t, empty, testutil.ToFloat64(lookupTier2Empty), "lanes=%v: the miss stays out of the second tier", lanes)

					if lanes {
						want := sent
						if tc.secondTier {
							want++
						}

						require.Equal(t, want, testutil.ToFloat64(lookupTier2Keys.WithLabelValues("undo_zero")), "second tier")
					}

					if withLane {
						got, err := s.Get(ctx, &h, fields.BlockIDs, fields.LanePosition)
						require.NoError(t, err)
						require.Equal(t, []uint32{7}, got.BlockIDs, "lanes=%v", lanes)
						require.Equal(t, lane.Pack(11, 1), got.LanePosition, "lanes=%v", lanes)
					}
				}
			})
		}
	}
}
