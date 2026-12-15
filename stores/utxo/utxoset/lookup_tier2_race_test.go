package utxoset

import (
	"testing"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/settings"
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

			s.lookupIdentHook = func() {
				s.lookupIdentHook = nil

				// The writes run below lanes, where a spend needs no lane position on its parent.
				s.settings.UtxoStore.LaneMigration = settings.LaneMigrationOff
				defer func() { s.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes }()

				_, err := s.Create(ctx, parent, 700_100)
				require.NoError(t, err)

				if tc.spent {
					spendOneOutput(t, s, ctx, parent, 0, 700_101)
				}
			}

			// Called directly: through Get, the create would wait on the read batcher this lookup holds.
			h := *parent.TxIDChainHash()

			res, err := s.lookupManyLane(ctx, []chainhash.Hash{h}, false, false, tc.theLane)
			require.NoError(t, err)
			require.Nil(t, s.lookupIdentHook, "the create ran inside the lookup")

			got, ok := res.found[h]
			require.True(t, ok)
			require.Empty(t, got.BlockIDs)
			require.Equal(t, uint32(700_100), got.UnminedSince, "an unmined parent read as settled")
		})
	}
}
