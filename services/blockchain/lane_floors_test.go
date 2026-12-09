package blockchain

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockchain/blockchain_api"
	"github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// floorListed is a floor's Listed bytes for positions.
func floorListed(t *testing.T, positions ...uint64) []byte {
	t.Helper()

	out, err := lane.EncodeListed(roaring64.BitmapOf(positions...))
	require.NoError(t, err)

	return out
}

// spreadLaneRows is count rows of lane laneNum, each taking every other position of its own
// 131,072, 200,000 apart, so each row's hole data is about 16 KB.
func spreadLaneRows(t *testing.T, laneNum uint8, count int) []lane.MapRow {
	t.Helper()

	var rows []lane.MapRow

	for k := uint64(0); k < uint64(count); k++ { //nolint:gosec // count is small
		taken := roaring64.New()
		for p := k*200_000 + 1; p <= k*200_000+2*65_536; p += 2 {
			taken.Add(p)
		}

		built, err := lane.BuildMapRows(laneNum, taken)
		require.NoError(t, err)

		rows = append(rows, built...)
	}

	return rows
}

// largeFloors is one floor per lane for lanes 1 to lanes, each listing every other position of the
// lane's first 131,072, so each list is two plain Roaring containers, about 16 KB.
func largeFloors(t *testing.T, lanes int) []lane.Floor {
	t.Helper()

	floors := make([]lane.Floor, 0, lanes)

	for l := 1; l <= lanes; l++ {
		bm := roaring64.New()
		for p := uint64(1); p <= 2*65_536; p += 2 {
			bm.Add(p)
		}

		listed, err := lane.EncodeListed(bm)
		require.NoError(t, err)

		floors = append(floors, lane.Floor{Lane: uint8(l), Position: 200_000, Listed: listed}) //nolint:gosec // l is at most lanes
	}

	return floors
}

// Floors written at a stored anchor, through a client and the server or a local client, are listed
// by anchor and each reads back alone with its anchor. The same floors again write nothing, a differing floor is refused, and an
// anchor not stored, or stored as invalid, takes none.
func TestLaneFloorsStoreAndReadAtAStoredAnchor(t *testing.T) {
	floors := []lane.Floor{
		{Lane: 7, Position: 200_000_000, Listed: floorListed(t, 1_200, 88_001)},
		{Lane: 255, Position: 10},
	}

	for _, local := range []bool{false, true} {
		t.Run(fmt.Sprintf("local=%t", local), func(t *testing.T) {
			tc := setup(t)
			blk := mockBlock(tc, t)
			ctx := context.Background()

			var c ClientI = laneRowsClient(t, tc, tc.server, 1<<20)

			if local {
				lc, err := NewLocalClient(tc.logger, tc.server.settings, tc.server.store, nil, nil)
				require.NoError(t, err)

				c = lc
			}

			require.Error(t, c.InsertLaneFloors(ctx, blk.Hash(), 0, floors), "an anchor not stored takes no floor")
			require.Error(t, c.InsertLaneFloors(ctx, blk.Hash(), 0, nil), "an anchor not stored is refused with no floor too")

			_, _, err := tc.server.store.StoreBlock(ctx, blk, "peer")
			require.NoError(t, err)

			_, meta, err := tc.server.store.GetBlockHeader(ctx, blk.Hash())
			require.NoError(t, err)

			lateRows, err := c.LaneLateRows(ctx)
			require.NoError(t, err)
			require.Zero(t, lateRows, "no row insert was late")
			require.Error(t, c.InsertLaneFloors(ctx, blk.Hash(), 1, floors), "floors sent with another late-rows count are refused")

			require.NoError(t, c.InsertLaneFloors(ctx, blk.Hash(), 0, floors))
			require.NoError(t, c.InsertLaneFloors(ctx, blk.Hash(), 0, floors), "the same floors again write nothing")
			require.Error(t, c.InsertLaneFloors(ctx, blk.Hash(), 0, []lane.Floor{{Lane: 7, Position: 200_000_001}}), "a differing floor is refused")

			anchors, err := c.LaneFloorAnchors(ctx, 0)
			require.NoError(t, err)
			require.Equal(t, []lane.FloorAnchor{
				{Lane: 7, AnchorBlockID: meta.ID, AnchorHeight: meta.Height, AnchorHash: *blk.Hash()},
				{Lane: 255, AnchorBlockID: meta.ID, AnchorHeight: meta.Height, AnchorHash: *blk.Hash()},
			}, anchors)

			for _, f := range floors {
				got, err := c.LaneFloor(ctx, f.Lane, meta.ID)
				require.NoError(t, err)
				require.Equal(t, &lane.StoredFloor{Floor: f, AnchorBlockID: meta.ID, AnchorHeight: meta.Height, AnchorHash: *blk.Hash()}, got)
			}

			none, err := c.LaneFloor(ctx, 8, meta.ID)
			require.NoError(t, err)
			require.Nil(t, none, "lane 8 has no floor")

			newest, err := c.NewestLaneFloors(ctx, meta.Height+1)
			require.NoError(t, err)
			require.Len(t, newest, len(floors))

			for i, f := range floors {
				require.Equal(t, lane.StoredFloor{Floor: f, AnchorBlockID: meta.ID, AnchorHeight: meta.Height, AnchorHash: *blk.Hash()}, newest[i])
			}

			newest, err = c.NewestLaneFloors(ctx, meta.Height)
			require.NoError(t, err)
			require.Empty(t, newest, "no floor anchored below the anchor")

			anchors, err = c.LaneFloorAnchors(ctx, meta.Height+1)
			require.NoError(t, err)
			require.Empty(t, anchors, "no anchor at that height or above")
		})
	}

	t.Run("an anchor stored as invalid", func(t *testing.T) {
		tc := setup(t)
		blk := mockBlock(tc, t)
		ctx := context.Background()

		_, _, err := tc.server.store.StoreBlock(ctx, blk, "peer", options.WithInvalid(true))
		require.NoError(t, err)

		_, err = tc.server.InsertLaneFloors(ctx, &blockchain_api.InsertLaneFloorsRequest{AnchorHash: blk.Hash()[:], Floors: laneFloorsToProto(floors)})
		require.ErrorIs(t, errors.UnwrapGRPC(err), errors.ErrInvalidArgument)

		anchors, err := tc.server.store.LaneFloorAnchors(ctx, 0)
		require.NoError(t, err)
		require.Empty(t, anchors)
	})

	t.Run("a request that does not parse", func(t *testing.T) {
		tc := setup(t)
		blk := mockBlock(tc, t)
		ctx := context.Background()

		_, _, err := tc.server.store.StoreBlock(ctx, blk, "peer")
		require.NoError(t, err)

		_, err = tc.server.InsertLaneFloors(ctx, &blockchain_api.InsertLaneFloorsRequest{AnchorHash: []byte{1, 2}, Floors: laneFloorsToProto(floors)})
		require.ErrorIs(t, errors.UnwrapGRPC(err), errors.ErrInvalidArgument, "a hash of the wrong length")

		_, err = tc.server.InsertLaneFloors(ctx, &blockchain_api.InsertLaneFloorsRequest{AnchorHash: blk.Hash()[:], Floors: []*blockchain_api.LaneFloor{{Lane: 256, Floor: 10}}})
		require.Error(t, err, "a lane that does not fit")

		_, err = tc.server.GetLaneFloor(ctx, &blockchain_api.GetLaneFloorRequest{Lane: 256})
		require.ErrorIs(t, errors.UnwrapGRPC(err), errors.ErrInvalidArgument, "a floor read for a lane that does not fit")

		anchors, err := tc.server.store.LaneFloorAnchors(ctx, 0)
		require.NoError(t, err)
		require.Empty(t, anchors)
	})
}

// Floors and the rows ending above a floor larger than one gRPC message travel in parts: floors are
// written in several calls and each read back alone, and the rows are read back as parts.
func TestLaneFloorsAndRowsEndingAboveTravelInPartsPastTheMessageLimit(t *testing.T) {
	const maxMessage = 64 << 10

	setLaneMapRowsPartBytes(t, 32<<10)

	tc := setup(t)
	blk, id := storedLaneRowsBlock(t, tc)
	ctx := context.Background()
	c := laneRowsClient(t, tc, tc.server, maxMessage)

	floors := largeFloors(t, 6)
	require.GreaterOrEqual(t, len(splitParts(laneFloorsToProto(floors), laneMapRowsPartBytes)), 3)

	_, err := c.client.InsertLaneFloors(ctx, &blockchain_api.InsertLaneFloorsRequest{AnchorHash: blk.Hash()[:], Floors: laneFloorsToProto(floors)})
	require.Equal(t, codes.ResourceExhausted, status.Code(err), "one message cannot carry the floors")

	// The whole list is checked before the first part goes: a second floor of lane 1, or a bad
	// floor, in the last part stores nothing.
	require.Error(t, c.InsertLaneFloors(ctx, blk.Hash(), 0, append(append([]lane.Floor{}, floors...), floors[0])))
	require.Error(t, c.InsertLaneFloors(ctx, blk.Hash(), 0, append(append([]lane.Floor{}, floors...), lane.Floor{Lane: 200})))

	stored, err := c.LaneFloorAnchors(ctx, 0)
	require.NoError(t, err)
	require.Empty(t, stored)

	require.NoError(t, c.InsertLaneFloors(ctx, blk.Hash(), 0, floors))

	anchors, err := c.LaneFloorAnchors(ctx, 0)
	require.NoError(t, err)
	require.Len(t, anchors, len(floors))

	for i, a := range anchors {
		require.Equal(t, floors[i].Lane, a.Lane)
		require.Equal(t, id, a.AnchorBlockID)

		f, err := c.LaneFloor(ctx, a.Lane, a.AnchorBlockID)
		require.NoError(t, err)
		require.Equal(t, floors[i], f.Floor)
	}

	// The listing travels in parts too: at 100 bytes a part, the six anchors take three or more.
	setLaneMapRowsPartBytes(t, 100)
	require.GreaterOrEqual(t, len(splitParts(laneFloorAnchorsToProto(anchors), laneMapRowsPartBytes)), 3)

	again, err := c.LaneFloorAnchors(ctx, 0)
	require.NoError(t, err)
	require.Equal(t, anchors, again)

	setLaneMapRowsPartBytes(t, 32<<10)

	// Six rows of lane 1 in the block, each about 16 KB: all end above 0, so all come back in parts.
	rows := spreadLaneRows(t, 1, 6)
	require.NoError(t, tc.server.store.InsertLaneMapRows(ctx, id, rows))

	blockRows := make([]lane.BlockMapRow, len(rows))
	for i, r := range rows {
		blockRows[i] = lane.BlockMapRow{BlockID: id, MapRow: r}
	}

	require.GreaterOrEqual(t, len(splitParts(blockMapRowsToProto(blockRows), laneMapRowsPartBytes)), 3)

	above, err := c.LaneMapRowsEndingAbove(ctx, 1, 0, 1)
	require.NoError(t, err)
	require.Len(t, above, len(rows))

	for i, r := range above {
		require.Equal(t, id, r.BlockID)
		require.Equal(t, rows[i], r.MapRow)
	}

	none, err := c.LaneMapRowsEndingAbove(ctx, 1, rows[len(rows)-1].Last, 1)
	require.NoError(t, err)
	require.Empty(t, none, "no row ends above the last")

	none, err = c.LaneMapRowsEndingAbove(ctx, 1, 0, 0)
	require.NoError(t, err)
	require.Empty(t, none, "the block is above height 0")

	batched, err := c.LaneMapRowsEndingAboveFloors(ctx, []lane.RowsAbove{{Lane: 1, MaxHeight: 1}, {Lane: 2, MaxHeight: 1}})
	require.NoError(t, err)
	require.Equal(t, above, batched, "several lanes in one call, in parts")

	batched, err = c.LaneMapRowsEndingAboveFloors(ctx, nil)
	require.NoError(t, err)
	require.Nil(t, batched)

	// Whether a lane has a row answers in one message, however large the lane's rows.
	for _, q := range []struct {
		lane      uint8
		maxHeight uint32
		want      bool
	}{{1, 1, true}, {1, 0, false}, {2, 1, false}} {
		has, err := c.LaneHasRowsAtOrBelow(ctx, q.lane, q.maxHeight)
		require.NoError(t, err)
		require.Equal(t, q.want, has, "lane %d to height %d", q.lane, q.maxHeight)
	}
}

// laneFloorsFlakyServer fails its first failures floor-anchor and rows-ending-above reads with
// Unavailable, after sending one part, as a service restarting mid-stream does.
type laneFloorsFlakyServer struct {
	*Blockchain
	failures int
	calls    int
}

func (s *laneFloorsFlakyServer) GetLaneFloorAnchors(req *blockchain_api.GetLaneFloorAnchorsRequest, stream grpc.ServerStreamingServer[blockchain_api.GetLaneFloorAnchorsResponse]) error {
	s.calls++
	if s.calls <= s.failures {
		if err := stream.Send(&blockchain_api.GetLaneFloorAnchorsResponse{Anchors: []*blockchain_api.LaneFloorAnchor{{Lane: 9, AnchorHash: make([]byte, chainhash.HashSize)}}}); err != nil {
			return err
		}

		return status.Error(codes.Unavailable, "restarting")
	}

	return s.Blockchain.GetLaneFloorAnchors(req, stream)
}

func (s *laneFloorsFlakyServer) GetLaneMapRowsEndingAbove(req *blockchain_api.GetLaneMapRowsEndingAboveRequest, stream grpc.ServerStreamingServer[blockchain_api.GetLaneMapRowsEndingAboveResponse]) error {
	s.calls++
	if s.calls <= s.failures {
		return status.Error(codes.Unavailable, "restarting")
	}

	return s.Blockchain.GetLaneMapRowsEndingAbove(req, stream)
}

// A read retries its stream from the start on a transient error, so a part from a broken attempt is
// not kept, and gives up after grpc_max_retries attempts.
func TestLaneFloorsReadRetriesTheStreamOnATransientError(t *testing.T) {
	for _, tc := range []struct {
		name     string
		failures int
		calls    int
		err      bool
	}{
		{"one failure after a part, then the anchors once", 1, 2, false},
		{"failing every attempt", 10, 3, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := setup(t)
			s.server.settings.GRPCMaxRetries = 3
			s.server.settings.GRPCRetryBackoff = time.Millisecond

			ctx := context.Background()
			blk, id := storedLaneRowsBlock(t, s)
			floors := []lane.Floor{{Lane: 7, Position: 100}}
			require.NoError(t, s.server.store.InsertLaneFloors(ctx, id, 0, floors))

			srv := &laneFloorsFlakyServer{Blockchain: s.server, failures: tc.failures}
			client := laneRowsClient(t, s, srv, 1<<20)

			got, err := client.LaneFloorAnchors(ctx, 0)
			require.Equal(t, tc.calls, srv.calls)

			if tc.err {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			require.Equal(t, []lane.FloorAnchor{{Lane: floors[0].Lane, AnchorBlockID: id, AnchorHeight: 1, AnchorHash: *blk.Hash()}}, got)
		})
	}

	t.Run("rows ending above", func(t *testing.T) {
		s := setup(t)
		s.server.settings.GRPCMaxRetries = 3
		s.server.settings.GRPCRetryBackoff = time.Millisecond

		ctx := context.Background()
		_, id := storedLaneRowsBlock(t, s)
		rows := []lane.MapRow{{Lane: 7, First: 1, Last: 9, Tag: lane.RowTagRange}}
		require.NoError(t, s.server.store.InsertLaneMapRows(ctx, id, rows))

		srv := &laneFloorsFlakyServer{Blockchain: s.server, failures: 1}
		client := laneRowsClient(t, s, srv, 1<<20)

		got, err := client.LaneMapRowsEndingAbove(ctx, 7, 0, 1)
		require.NoError(t, err)
		require.Equal(t, 2, srv.calls)
		require.Equal(t, []lane.BlockMapRow{{BlockID: id, MapRow: rows[0]}}, got)
	})
}

// What the client decodes is checked: a lane past a byte, an anchor hash of the wrong length, a
// floor or row that does not check, and a row entry without its row are refused.
func TestLaneFloorsFromProtoRefuseWhatDoesNotFit(t *testing.T) {
	hash := make([]byte, chainhash.HashSize)

	_, err := laneFloorsFromProto([]*blockchain_api.LaneFloor{{Lane: 256, Floor: 10}})
	require.Error(t, err)

	got, err := laneFloorsFromProto([]*blockchain_api.LaneFloor{{Lane: 255, Floor: 10, Listed: []byte{}}})
	require.NoError(t, err)
	require.Equal(t, []lane.Floor{{Lane: 255, Position: 10}}, got, "an empty list is none")

	for name, f := range map[string]*blockchain_api.LaneFloor{
		"lane past a byte":    {Lane: 256, Floor: 10, AnchorHash: hash},
		"short anchor hash":   {Lane: 1, Floor: 10, AnchorHash: []byte{1}},
		"floor 0":             {Lane: 1, Floor: 0, AnchorHash: hash},
		"listed at the floor": {Lane: 1, Floor: 10, Listed: floorListed(t, 10), AnchorHash: hash},
	} {
		_, err = storedLaneFloorFromProto(f)
		require.Error(t, err, name)
	}

	for name, a := range map[string]*blockchain_api.LaneFloorAnchor{
		"anchor lane past a byte": {Lane: 256, AnchorHash: hash},
		"anchor hash too short":   {Lane: 1, AnchorHash: []byte{1}},
	} {
		_, err = laneFloorAnchorsFromProto([]*blockchain_api.LaneFloorAnchor{a})
		require.Error(t, err, name)
	}

	_, err = blockMapRowsFromProto([]*blockchain_api.LaneBlockMapRow{{BlockId: 5}})
	require.ErrorContains(t, err, "is missing", "a row entry without its row")

	_, err = blockMapRowsFromProto([]*blockchain_api.LaneBlockMapRow{{BlockId: 5, Row: &blockchain_api.LaneMapRow{Lane: 7, First: 10, Last: 9}}})
	require.Error(t, err, "a row that does not check")

	_, err = blockMapRowsFromProto([]*blockchain_api.LaneBlockMapRow{{BlockId: 5, Row: &blockchain_api.LaneMapRow{Lane: 256, First: 1, Last: 9}}})
	require.Error(t, err, "a lane past a byte")
}

// The server refuses a lane past a byte before it reads the store, and a position past the largest
// floor; the largest floor itself has no row ending above it.
func TestGetLaneMapRowsEndingAboveRefusesWhatDoesNotFit(t *testing.T) {
	tc := setup(t)
	c := laneRowsClient(t, tc, tc.server, 1<<20)

	stream, err := c.client.GetLaneMapRowsEndingAbove(context.Background(), &blockchain_api.GetLaneMapRowsEndingAboveRequest{Lane: 256})
	require.NoError(t, err, "the stream opens")

	_, err = stream.Recv()
	require.ErrorIs(t, errors.UnwrapGRPC(err), errors.ErrInvalidArgument)

	batch, err := c.client.GetLaneMapRowsEndingAboveFloors(context.Background(), &blockchain_api.GetLaneMapRowsEndingAboveFloorsRequest{Bounds: []*blockchain_api.GetLaneMapRowsEndingAboveRequest{{Lane: 7}, {Lane: 256}}})
	require.NoError(t, err, "the stream opens")

	_, err = batch.Recv()
	require.ErrorIs(t, errors.UnwrapGRPC(err), errors.ErrInvalidArgument)

	_, err = c.LaneMapRowsEndingAboveFloors(context.Background(), []lane.RowsAbove{{Lane: 7, Above: lane.MaxPosition + 2}})
	require.Error(t, err, "a position past the largest floor, in one call for several lanes")

	_, err = c.client.GetLaneHasRowsAtOrBelow(context.Background(), &blockchain_api.GetLaneHasRowsAtOrBelowRequest{Lane: 256})
	require.ErrorIs(t, errors.UnwrapGRPC(err), errors.ErrInvalidArgument, "whether lane 256 has rows")

	got, err := c.LaneMapRowsEndingAbove(context.Background(), 7, lane.MaxPosition+1, 1)
	require.NoError(t, err, "the largest floor")
	require.Empty(t, got)

	_, err = c.LaneMapRowsEndingAbove(context.Background(), 7, lane.MaxPosition+2, 1)
	require.Error(t, err, "a position past the largest floor")
}
