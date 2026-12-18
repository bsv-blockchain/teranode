package subtreeprocessor

import (
	"testing"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/lanereader/lanetest"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// A header without meta cannot give a block ID. The resolver must return an error, so the rollback
// takes no exemption from it, instead of dereferencing nil.
func TestCurrentChainGuard_NilMetaIsAnError(t *testing.T) {
	client := &blockchain.Mock{}
	hash := chainhash.HashH([]byte("no-meta"))
	client.On("GetBlockHeader", mock.Anything, &hash).Return((*model.BlockHeader)(nil), (*model.BlockHeaderMeta)(nil), nil)

	guard := CurrentChainGuard(client, nil)
	require.NotNil(t, guard)

	_, err := guard.BlockID(t.Context(), hash)
	require.ErrorContains(t, err, "has no header meta")
}

// At utxostore_laneMigration lanes the guards judge positions on one load of a chain: a row names its
// block, a floor names none, a main block without rows yet reads not mined, as a block list before its
// mined write, and a position the index cannot judge fails the whole check.
func TestLanesOnChain(t *testing.T) {
	ctx := t.Context()

	lanetest.Install(t, lanetest.Options{})

	places, err := lanesOnChain(ctx, lanetest.Hash(lanetest.Tip), []uint64{lanetest.RowPos, lanetest.FloorPos, lanetest.UnminedPos, lanetest.ForkPos})
	require.NoError(t, err)
	require.Equal(t, []utxostore.LanePlace{{BlockID: lanetest.RowHeight, Mined: true}, {Mined: true}, {}, {}}, places)

	places, err = lanesOnChain(ctx, lanetest.Hash(lanetest.ForkBlock), []uint64{lanetest.ForkPos})
	require.NoError(t, err)
	require.Equal(t, []utxostore.LanePlace{{BlockID: lanetest.ForkBlock, Mined: true}}, places)

	_, err = lanesOnChain(ctx, lanetest.Hash(lanetest.Tip), []uint64{lanetest.RowPos, lanetest.UnloadedPos})
	require.ErrorContains(t, err, "cannot say")

	lanetest.Install(t, lanetest.Options{RowlessTip: true})

	places, err = lanesOnChain(ctx, lanetest.Hash(lanetest.Tip+1), []uint64{lanetest.UnminedPos, lanetest.RowPos})
	require.NoError(t, err)
	require.Equal(t, []utxostore.LanePlace{{}, {BlockID: lanetest.RowHeight, Mined: true}}, places)

	// Conflict resolution's ancestry and current-chain guards judge by lane position only where the
	// mined write stopped.
	for migration, judges := range map[settings.LaneMigration]bool{settings.LaneMigrationShadow: false, settings.LaneMigrationLanes: true} {
		tSettings := test.CreateBaseTestSettings(t)
		tSettings.UtxoStore.LaneMigration = migration

		require.Equal(t, judges, AncestryGuard(&blockchain.Mock{}, tSettings).JudgesLanes(), string(migration))
		require.Equal(t, judges, CurrentChainGuard(&blockchain.Mock{}, tSettings).JudgesLanes(), string(migration))
	}
}
