package blockchain

import (
	"context"
	"fmt"
	"testing"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockchain/blockchain_api"
	"github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"
)

func TestLaneMapRowsRoundTripOverAddBlock(t *testing.T) {
	rows := []lane.MapRow{
		{Lane: 0, First: 1, Last: 90_000, Tag: lane.RowTagRange},
		{Lane: 255, First: 5, Last: 9, FirstHole: 6, Tag: lane.RowTagRoaring64, HoleData: []byte{1, 2, 3}},
	}

	back, err := laneMapRowsFromProto(laneMapRowsToProto(rows))
	require.NoError(t, err)
	require.Equal(t, rows, back)

	none, err := laneMapRowsFromProto(laneMapRowsToProto(nil))
	require.NoError(t, err)
	require.Nil(t, none)
}

func TestLaneMapRowsFromProtoRefusesFieldsThatDoNotFit(t *testing.T) {
	_, err := laneMapRowsFromProto([]*blockchain_api.LaneMapRow{{Lane: 256, First: 1, Last: 1}})
	require.Error(t, err)

	_, err = laneMapRowsFromProto([]*blockchain_api.LaneMapRow{{Lane: 1, First: 1, Last: 1, Tag: 256}})
	require.Error(t, err)
}

// AddBlock stores the block and no lane map rows a request carries, our own block's, a peer's or
// rows that do not parse: the mined step writes a block's rows, and other rows stored first would
// make its insert fail on every retry.
func TestAddBlockStoresNoLaneMapRowsItCarries(t *testing.T) {
	for _, tc := range []struct {
		name string
		rows []*blockchain_api.LaneMapRow
		own  bool
	}{
		{"a peer's rows", laneMapRowsToProto([]lane.MapRow{{Lane: 7, First: 1, Last: 90_000, Tag: lane.RowTagRange}}), false},
		{"our own block's rows", laneMapRowsToProto([]lane.MapRow{{Lane: 7, First: 1, Last: 9, Tag: lane.RowTagRange}}), true},
		{"rows that do not parse", []*blockchain_api.LaneMapRow{{Lane: 256, First: 1, Last: 1}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := setup(t)
			blk := mockBlock(s, t)

			subtreeHashes := make([][]byte, len(blk.Subtrees))
			for i, hash := range blk.Subtrees {
				subtreeHashes[i] = hash[:]
			}

			inserts := laneSeries(t, "teranode_lane_gate_seconds", lane.BlockPeer, lane.GateStageInsert) +
				laneSeries(t, "teranode_lane_gate_seconds", lane.BlockOwn, lane.GateStageInsert)
			failures := laneSeries(t, "teranode_lane_row_insert_failures_total", lane.BlockPeer, "") +
				laneSeries(t, "teranode_lane_row_insert_failures_total", lane.BlockOwn, "")

			_, err := s.server.AddBlock(context.Background(), &blockchain_api.AddBlockRequest{
				Header:              blk.Header.Bytes(),
				CoinbaseTx:          blk.CoinbaseTx.Bytes(),
				SubtreeHashes:       subtreeHashes,
				TransactionCount:    blk.TransactionCount,
				SizeInBytes:         blk.SizeInBytes,
				PeerId:              "test-peer",
				LaneMapRows:         tc.rows,
				LaneMapRowsOwnBlock: tc.own,
			})
			require.NoError(t, err, "the block is stored")

			_, meta, err := s.server.store.GetBlockHeader(context.Background(), blk.Hash())
			require.NoError(t, err)

			got, err := s.server.store.LaneMapRows(context.Background(), meta.ID)
			require.NoError(t, err)
			require.Empty(t, got)

			require.Equal(t, inserts, laneSeries(t, "teranode_lane_gate_seconds", lane.BlockPeer, lane.GateStageInsert)+
				laneSeries(t, "teranode_lane_gate_seconds", lane.BlockOwn, lane.GateStageInsert))
			require.Equal(t, failures, laneSeries(t, "teranode_lane_row_insert_failures_total", lane.BlockPeer, "")+
				laneSeries(t, "teranode_lane_row_insert_failures_total", lane.BlockOwn, ""))
		})
	}
}

// Lane 255 and tag 255 fit; only past a byte is refused.
func TestLaneMapRowsFromProtoTakesTheWidestFields(t *testing.T) {
	got, err := laneMapRowsFromProto([]*blockchain_api.LaneMapRow{{Lane: 255, First: 1, Last: 1, Tag: 255}})
	require.NoError(t, err)
	require.Equal(t, uint8(255), got[0].Lane)
	require.Equal(t, lane.RowTag(255), got[0].Tag)
}

// addBlockCapture records the AddBlock request a Client sends.
type addBlockCapture struct {
	blockchain_api.BlockchainAPIClient
	req *blockchain_api.AddBlockRequest
}

func (c *addBlockCapture) AddBlock(_ context.Context, in *blockchain_api.AddBlockRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	c.req = in
	return &emptypb.Empty{}, nil
}

// The client puts the rows WithLaneMapRows names on the request, and none without it.
func TestClientAddBlockSendsTheLaneMapRows(t *testing.T) {
	tc := setup(t)
	blk := mockBlock(tc, t)

	rows := []lane.MapRow{{Lane: 7, First: 1, Last: 9, Tag: lane.RowTagRange}}

	capture := &addBlockCapture{}
	c := &Client{client: capture, logger: tc.logger}

	require.NoError(t, c.AddBlock(context.Background(), blk, "peer", options.WithLaneMapRows(rows)))

	got, err := laneMapRowsFromProto(capture.req.GetLaneMapRows())
	require.NoError(t, err)
	require.Equal(t, rows, got)

	require.NoError(t, c.AddBlock(context.Background(), blk, "peer"))
	require.Empty(t, capture.req.GetLaneMapRows())
}


func laneInsertFailures(t *testing.T) float64 {
	t.Helper()

	return laneSeries(t, "teranode_lane_row_insert_failures_total", lane.BlockPeer, "")
}

// laneSeries is the counter value, or the histogram's observation count, of metric's series for
// block and, when not empty, stage.
func laneSeries(t *testing.T, metric, block, stage string) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	var sum float64

	for _, f := range families {
		if f.GetName() != metric {
			continue
		}

		for _, m := range f.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}

			if labels["block"] != block || (stage != "" && labels["stage"] != stage) {
				continue
			}

			if m.GetCounter() != nil {
				sum += m.GetCounter().GetValue()
			}

			if m.GetHistogram() != nil {
				sum += float64(m.GetHistogram().GetSampleCount())
			}
		}
	}

	return sum
}

// The client marks rows given WithOwnBlockLaneMapRows as our own block's, and sends the mark only
// with rows, so a block stored without lanes is the same on the wire.
func TestClientAddBlockMarksOurOwnBlocksLaneMapRows(t *testing.T) {
	tc := setup(t)
	blk := mockBlock(tc, t)

	rows := []lane.MapRow{{Lane: 7, First: 1, Last: 9, Tag: lane.RowTagRange}}

	capture := &addBlockCapture{}
	c := &Client{client: capture, logger: tc.logger}

	require.NoError(t, c.AddBlock(context.Background(), blk, "", options.WithOwnBlockLaneMapRows(rows)))
	require.True(t, capture.req.GetLaneMapRowsOwnBlock())
	require.Len(t, capture.req.GetLaneMapRows(), 1)

	require.NoError(t, c.AddBlock(context.Background(), blk, "peer", options.WithLaneMapRows(rows)))
	require.False(t, capture.req.GetLaneMapRowsOwnBlock(), "a peer's block")

	require.NoError(t, c.AddBlock(context.Background(), blk, "", options.WithOwnBlockLaneMapRows(nil)))
	require.False(t, capture.req.GetLaneMapRowsOwnBlock(), "no mark without rows")
}


// laneRowsServer answers a Client's GetLaneMapRows from a server, as gRPC would.
type laneRowsServer struct {
	blockchain_api.BlockchainAPIClient
	server *Blockchain
}

func (c *laneRowsServer) GetLaneMapRows(ctx context.Context, in *blockchain_api.GetLaneMapRowsRequest, _ ...grpc.CallOption) (*blockchain_api.GetLaneMapRowsResponse, error) {
	return c.server.GetLaneMapRows(ctx, in)
}

func (c *laneRowsServer) InsertLaneMapRows(ctx context.Context, in *blockchain_api.InsertLaneMapRowsRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	return c.server.InsertLaneMapRows(ctx, in)
}

// A reader reads back the rows AddBlock stored, through the server and a client, and nothing for a
// block without rows.
func TestGetLaneMapRowsReturnsTheRowsStoredWithTheBlock(t *testing.T) {
	tc := setup(t)
	blk := mockBlock(tc, t)

	rows := []lane.MapRow{
		{Lane: 3, First: 1, Last: 10, Tag: lane.RowTagRange},
		{Lane: 7, First: 1, Last: 90_000, Tag: lane.RowTagRange},
	}

	_, _, err := tc.server.store.StoreBlock(context.Background(), blk, "peer", options.WithLaneMapRows(rows))
	require.NoError(t, err)

	_, meta, err := tc.server.store.GetBlockHeader(context.Background(), blk.Hash())
	require.NoError(t, err)

	c := &Client{client: &laneRowsServer{server: tc.server}, logger: tc.logger}

	got, err := c.LaneMapRows(context.Background(), meta.ID)
	require.NoError(t, err)
	require.Equal(t, rows, got)

	got, err = c.LaneMapRows(context.Background(), meta.ID+1_000)
	require.NoError(t, err)
	require.Empty(t, got)
}

// A block stored without rows takes them later under the ID it was stored with, through a client
// and the server or a local client. The same rows again write nothing, other rows are refused, and
// a block not stored, or stored as invalid, takes none.
func TestInsertLaneMapRowsStoresTheRowsOfAStoredBlock(t *testing.T) {
	rows := []lane.MapRow{{Lane: 7, First: 1, Last: 9, Tag: lane.RowTagRange}}
	other := []lane.MapRow{{Lane: 7, First: 1, Last: 10, Tag: lane.RowTagRange}}

	for _, local := range []bool{false, true} {
		t.Run(fmt.Sprintf("local=%t", local), func(t *testing.T) {
			tc := setup(t)
			blk := mockBlock(tc, t)
			ctx := context.Background()

			var c ClientI = &Client{client: &laneRowsServer{server: tc.server}, logger: tc.logger}

			if local {
				lc, err := NewLocalClient(tc.logger, tc.server.settings, tc.server.store, nil, nil)
				require.NoError(t, err)

				c = lc
			}

			require.Error(t, c.InsertLaneMapRows(ctx, blk.Hash(), rows), "a block not stored takes no rows")

			_, _, err := tc.server.store.StoreBlock(ctx, blk, "peer")
			require.NoError(t, err)

			_, meta, err := tc.server.store.GetBlockHeader(ctx, blk.Hash())
			require.NoError(t, err)

			if !local {
				resp, insertErr := tc.server.InsertLaneMapRows(ctx, &blockchain_api.InsertLaneMapRowsRequest{BlockHash: blk.Hash()[:], Rows: laneMapRowsToProto(rows)})
				require.NoError(t, insertErr)
				require.NotNil(t, resp, "the server answers with an empty message, which gRPC needs")
			}

			require.NoError(t, c.InsertLaneMapRows(ctx, blk.Hash(), rows))
			require.NoError(t, c.InsertLaneMapRows(ctx, blk.Hash(), rows), "the same rows again write nothing")
			require.Error(t, c.InsertLaneMapRows(ctx, blk.Hash(), other), "other rows are refused")

			got, err := tc.server.store.LaneMapRows(ctx, meta.ID)
			require.NoError(t, err)
			require.Equal(t, rows, got)
		})
	}

	t.Run("a block stored as invalid", func(t *testing.T) {
		tc := setup(t)
		blk := mockBlock(tc, t)
		ctx := context.Background()

		_, _, err := tc.server.store.StoreBlock(ctx, blk, "peer", options.WithInvalid(true))
		require.NoError(t, err)

		_, err = tc.server.InsertLaneMapRows(ctx, &blockchain_api.InsertLaneMapRowsRequest{BlockHash: blk.Hash()[:], Rows: laneMapRowsToProto(rows)})
		require.ErrorIs(t, errors.UnwrapGRPC(err), errors.ErrInvalidArgument)

		_, meta, err := tc.server.store.GetBlockHeader(ctx, blk.Hash())
		require.NoError(t, err)

		got, err := tc.server.store.LaneMapRows(ctx, meta.ID)
		require.NoError(t, err)
		require.Empty(t, got)
	})

	t.Run("a request that does not parse", func(t *testing.T) {
		tc := setup(t)
		blk := mockBlock(tc, t)
		ctx := context.Background()

		_, _, err := tc.server.store.StoreBlock(ctx, blk, "peer")
		require.NoError(t, err)

		_, err = tc.server.InsertLaneMapRows(ctx, &blockchain_api.InsertLaneMapRowsRequest{BlockHash: []byte{1, 2}, Rows: laneMapRowsToProto(rows)})
		require.ErrorIs(t, errors.UnwrapGRPC(err), errors.ErrInvalidArgument, "a hash of the wrong length")

		_, err = tc.server.InsertLaneMapRows(ctx, &blockchain_api.InsertLaneMapRowsRequest{BlockHash: blk.Hash()[:], Rows: []*blockchain_api.LaneMapRow{{Lane: 256, First: 1, Last: 1}}})
		require.Error(t, err, "a row that does not fit")

		_, meta, err := tc.server.store.GetBlockHeader(ctx, blk.Hash())
		require.NoError(t, err)

		got, err := tc.server.store.LaneMapRows(ctx, meta.ID)
		require.NoError(t, err)
		require.Empty(t, got)
	})
}
