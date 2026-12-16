package repository_test

import (
	"context"
	"net/url"
	"strconv"
	"testing"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/asset/repository"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader/lanetest"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// At utxostore_laneMigration lanes a transaction mined since the switch lists no block: the main
// chain's lane row names its block and height, and the block's proof file its subtree. A floor answer
// is mined with no block; a position the index cannot judge is an error, never "not mined".
func TestGetTxMetaPlaced(t *testing.T) {
	opts := lanetest.Options{IDBase: 5_000}
	lanetest.Install(t, opts)
	rowID := opts.ID(lanetest.RowHeight)

	header := &model.BlockHeader{Version: 1, Nonce: 250, HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}}
	proof, err := lane.EncodeProofFile(lane.ProofFile{BlockHash: *header.Hash(), Subtrees: []lane.SubtreeBitmaps{
		{SubtreeHash: chainhash.Hash{1}, Lanes: lane.LaneBitmaps{lanetest.Lane: roaring64.BitmapOf(1)}},
		{SubtreeHash: chainhash.Hash{2}, Lanes: lane.LaneBitmaps{lanetest.Lane: roaring64.BitmapOf(uint64(lanetest.RowHeight))}},
	}})
	require.NoError(t, err)

	for i, tc := range []struct {
		name      string
		migration settings.LaneMigration
		record    *meta.Data
		position  uint64
		want      *meta.Data
		settled   bool
		wantErr   error
	}{
		{name: "lanes, a row took it", migration: settings.LaneMigrationLanes, record: &meta.Data{}, position: lanetest.RowPos,
			want: &meta.Data{BlockIDs: []uint32{rowID}, BlockHeights: []uint32{lanetest.RowHeight}, SubtreeIdxs: []int{1}}},
		{name: "lanes, a coinbase is in the first subtree", migration: settings.LaneMigrationLanes, record: &meta.Data{}, position: lane.CoinbasePosition(rowID),
			want: &meta.Data{BlockIDs: []uint32{rowID}, BlockHeights: []uint32{lanetest.RowHeight}, SubtreeIdxs: []int{0}}},
		{name: "lanes, the floor took it", migration: settings.LaneMigrationLanes, record: &meta.Data{}, position: lanetest.FloorPos, want: &meta.Data{}, settled: true},
		{name: "lanes, not mined", migration: settings.LaneMigrationLanes, record: &meta.Data{}, position: lanetest.UnminedPos, want: &meta.Data{}},
		{name: "lanes, the index cannot judge it", migration: settings.LaneMigrationLanes, record: &meta.Data{}, position: lanetest.UnloadedPos, wantErr: errors.ErrServiceUnavailable},
		{name: "lanes, no lane position", migration: settings.LaneMigrationLanes, record: &meta.Data{}, wantErr: errors.ErrServiceUnavailable},
		{name: "lanes, mined before the switch keeps its record", migration: settings.LaneMigrationLanes, record: &meta.Data{BlockIDs: []uint32{9}, BlockHeights: []uint32{9}, SubtreeIdxs: []int{0}},
			want: &meta.Data{BlockIDs: []uint32{9}, BlockHeights: []uint32{9}, SubtreeIdxs: []int{0}}},
		{name: "shadow reads the record alone", migration: settings.LaneMigrationShadow, record: &meta.Data{}, want: &meta.Data{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logger := ulogger.NewErrorTestLogger(t)
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.UtxoStore.LaneMigration = tc.migration

			memoryURL, err := url.Parse("memory://")
			require.NoError(t, err)

			subtreeStore, err := blob.NewStore(logger, memoryURL)
			require.NoError(t, err)
			require.NoError(t, subtreeStore.Set(context.Background(), header.Hash()[:], fileformat.FileTypeLaneProof, proof))

			chain := &blockchain.Mock{}
			chain.On("GetBlockByID", mock.Anything, uint64(rowID)).Return(&model.Block{Header: header}, nil).Maybe()

			// A real store holds the record: the lane position and any block it was mined in before the switch.
			storeURL, err := url.Parse("sqlitememory:///lane_tx_meta_" + strconv.Itoa(i))
			require.NoError(t, err)

			store, err := sql.New(context.Background(), logger, test.CreateBaseTestSettings(t), storeURL)
			require.NoError(t, err)

			tx := laneMetaTx(t)
			createOpts := make([]utxo.CreateOption, 0, 1+len(tc.record.BlockIDs))
			createOpts = append(createOpts, utxo.WithLanePosition(tc.position))

			for j, blockID := range tc.record.BlockIDs {
				createOpts = append(createOpts, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: blockID, BlockHeight: tc.record.BlockHeights[j], SubtreeIdx: tc.record.SubtreeIdxs[j]}))
			}

			_, err = store.Create(context.Background(), tx, 0, createOpts...)
			require.NoError(t, err)

			hash := tx.TxIDChainHash()

			repo, err := repository.NewRepository(logger, tSettings, store, subtreeStore, chain, nil, subtreeStore, subtreeStore, nil, nil)
			require.NoError(t, err)

			got, settled, err := repo.GetTxMetaPlaced(context.Background(), hash)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)

				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.settled, settled)
			require.Equal(t, tc.want.BlockIDs, got.BlockIDs)
			require.Equal(t, tc.want.BlockHeights, got.BlockHeights)
			require.Equal(t, tc.want.SubtreeIdxs, got.SubtreeIdxs)
		})
	}
}

// laneMetaTx is an extended-format transaction the SQL store can create (it needs the input fees).
func laneMetaTx(t *testing.T) *bt.Tx {
	tx, err := bt.NewTxFromString("010000000000000000ef01032e38e9c0a84c6046d687d10556dcacc41d275ec55fc00779ac88fdf357a18700000000" +
		"8c493046022100c352d3dd993a981beba4a63ad15c209275ca9470abfcd57da93b58e4eb5dce82022100840792bc1f456062819f15d33ee7055cf7b5" +
		"ee1af1ebcc6028d9cdb1c3af7748014104f46db5e9d61a9dc27b8d64ad23e7383a4e6ca164593c2527c038c0857eb67ee8e825dca65046b82c933158" +
		"6c82e0fd1f633f25f87c161bc6f8a630121df2b3d3ffffffff00f2052a010000001976a91471d7dd96d9edda09180fe9d57a477b5acc9cad1188ac02" +
		"00e32321000000001976a914c398efa9c392ba6013c5e04ee729755ef7f58b3288ac000fe208010000001976a914948c765a6914d43f2a7ac177da2c" +
		"2f6b52de3d7c88ac00000000")
	require.NoError(t, err)

	return tx
}
