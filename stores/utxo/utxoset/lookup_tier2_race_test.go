package utxoset

import (
	"testing"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/stretchr/testify/require"
)

// TestTier2BuildsAnUnminedRecordWithItsMarkerAndBody is icellan's review point. In the create
// race the identity read finds no row, the parent's unmined create then commits, and the UTXO
// step sends the parent to the second tier, which builds the record. That record must say the
// parent is unmined and carry its body, as the identity read does. Without the marker it read
// as mined in no block, and block assembly dropped the child as corrupt.
//
// The race is between statements, so the test runs the second tier alone on a fresh result: the
// state the spends left behind when they ran before the create.
func TestTier2BuildsAnUnminedRecordWithItsMarkerAndBody(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)

	parent := mkTx(t, 2, 5_000)
	_, err := s.Create(ctx, parent, 100)
	require.NoError(t, err)

	h := *parent.TxIDChainHash()
	res := newLookupResult(1)

	require.NoError(t, s.readTier2(ctx, []chainhash.Hash{h}, &res))

	got, ok := res.found[h]
	require.True(t, ok, "the second tier answers for a transaction with an identity row")
	require.Empty(t, got.BlockIDs)
	require.NotZero(t, got.UnminedSince, "an unmined parent came back as mined in no block")
	require.NotNil(t, got.Tx, "the body is in its partition, so the record carries it")
	require.Equal(t, h.String(), got.Tx.TxIDChainHash().String())
}

// At lanes a create that commits between the identity read and the UTXO or undo read answers from
// its identity row, unmined, and not as a settled transaction with no block.
func TestLookupAtLanesBuildsARecordCreatedAfterTheIdentityRead(t *testing.T) {
	parallelOnOwnDatabase(t)

	for _, tc := range []struct {
		name           string
		spent, theLane bool
	}{
		{"live coin", false, false},
		{"undo copy", true, false},
		{"live coin with its lane position", false, true},
		{"undo copy with its lane position", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx := newLaneCopyStore(t)
			atLanes(t, s)

			parent := mkTx(t, 1, 5_000)

			s.lookupStepHook = func(step int) {
				if step != 1 {
					return
				}

				s.lookupStepHook = nil

				// The writes run below lanes, where a spend needs no lane position on its parent.
				s.settings.UtxoStore.LaneMigration = settings.LaneMigrationOff
				defer func() { s.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes }()

				_, err := s.Create(ctx, parent, 700_100)
				require.NoError(t, err)

				// A preserved copy naming an old block, which must not outrank the identity row.
				_, err = s.pool.Exec(ctx, `
					INSERT INTO preserved_parent (txid, mined_height, block_id, subtree_idx, created_height, preserve_until)
					VALUES ($1, 100, 7, 0, 100, 5000)`, hashBytes(parent))
				require.NoError(t, err)

				if tc.spent {
					spendOneOutput(t, s, ctx, parent, 0, 700_101)
				}
			}

			// Called directly: through Get, the create would wait on the read batcher this lookup holds.
			h := *parent.TxIDChainHash()

			res, err := s.lookupManyLane(ctx, []chainhash.Hash{h}, false, false, tc.theLane)
			require.NoError(t, err)
			require.Nil(t, s.lookupStepHook, "the create ran inside the lookup")

			got, ok := res.found[h]
			require.True(t, ok)
			require.Empty(t, got.BlockIDs)
			require.Equal(t, uint32(700_100), got.UnminedSince, "an unmined parent read as settled")
		})
	}
}

// At lanes an Unspend that moves a settled transaction's undo copy back to a coin between the UTXO
// and undo reads leaves it to the preserved-parent read, as below lanes: here, with none, not found.
func TestLookupAtLanesMissesACoinRestoredBetweenTheThinReads(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newUncheckpointedStore(t)

	parent := mkTx(t, 1, 5_000)
	_, err := s.Create(ctx, parent, 99)
	require.NoError(t, err)
	_, err = s.SetMinedMulti(ctx, hashes(parent), utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 100, OnLongestChain: true})
	require.NoError(t, err)

	child := spendOneOutput(t, s, ctx, parent, 0, 101)
	undo := []*utxo.Spend{{TxID: parent.TxIDChainHash(), Vout: 0, SpendingData: spend.NewSpendingData(child.TxIDChainHash(), 0)}}

	// The settled state at lanes: no identity row, no containment row, an undo copy at (0,0).
	stampThrough(t, s, ctx, 0, map[uint32]uint32{100: 7})
	_, err = s.pool.Exec(ctx, `DELETE FROM tx_mined WHERE txid = $1`, hashBytes(parent))
	require.NoError(t, err)

	atLanes(t, s)

	s.lookupStepHook = func(step int) {
		if step != 2 {
			return
		}

		s.lookupStepHook = nil

		require.NoError(t, s.Unspend(ctx, undo, false))
	}

	h := *parent.TxIDChainHash()

	res, err := s.lookupManyLane(ctx, []chainhash.Hash{h}, false, false, false)
	require.NoError(t, err)
	require.Nil(t, s.lookupStepHook, "the unspend ran inside the lookup")
	require.Equal(t, 1, utxoCount(t, s, ctx, parent), "the coin is back")
	require.NotContains(t, res.found, h)
	require.NotContains(t, res.failed, h)
}
