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

// Floors written at a stored anchor, through a client and the server or a local client, come back
// with their anchor. The same floors again write nothing, a differing floor is refused, and an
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

			require.Error(t, c.InsertLaneFloors(ctx, blk.Hash(), floors), "an anchor not stored takes no floor")
			require.Error(t, c.InsertLaneFloors(ctx, blk.Hash(), nil), "an anchor not stored is refused with no floor too")

			_, _, err := tc.server.store.StoreBlock(ctx, blk, "peer")
			require.NoError(t, err)

			_, meta, err := tc.server.store.GetBlockHeader(ctx, blk.Hash())
			require.NoError(t, err)

			require.NoError(t, c.InsertLaneFloors(ctx, blk.Hash(), floors))
			require.NoError(t, c.InsertLaneFloors(ctx, blk.Hash(), floors), "the same floors again write nothing")
			require.Error(t, c.InsertLaneFloors(ctx, blk.Hash(), []lane.Floor{{Lane: 7, Position: 200_000_001}}), "a differing floor is refused")

			got, err := c.LaneFloors(ctx, 0)
			require.NoError(t, err)
			require.Equal(t, []lane.StoredFloor{
				{Floor: floors[0], AnchorBlockID: meta.ID, AnchorHeight: meta.Height, AnchorHash: *blk.Hash()},
				{Floor: floors[1], AnchorBlockID: meta.ID, AnchorHeight: meta.Height, AnchorHash: *blk.Hash()},
			}, got)

			got, err = c.LaneFloors(ctx, meta.Height+1)
			require.NoError(t, err)
			require.Empty(t, got, "no anchor at that height or above")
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

		got, err := tc.server.store.LaneFloors(ctx, 0)
		require.NoError(t, err)
		require.Empty(t, got)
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

		got, err := tc.server.store.LaneFloors(ctx, 0)
		require.NoError(t, err)
		require.Empty(t, got)
	})
}

// Floors and the rows ending above a floor larger than one gRPC message travel in parts: floors are
// written in several calls and read back as parts, and so are the rows.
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
	require.Error(t, c.InsertLaneFloors(ctx, blk.Hash(), append(append([]lane.Floor{}, floors...), floors[0])))
	require.Error(t, c.InsertLaneFloors(ctx, blk.Hash(), append(append([]lane.Floor{}, floors...), lane.Floor{Lane: 200})))

	stored, err := c.LaneFloors(ctx, 0)
	require.NoError(t, err)
	require.Empty(t, stored)

	require.NoError(t, c.InsertLaneFloors(ctx, blk.Hash(), floors))

	got, err := c.LaneFloors(ctx, 0)
	require.NoError(t, err)
	require.Len(t, got, len(floors))

	for i, f := range got {
		require.Equal(t, floors[i], f.Floor)
		require.Equal(t, id, f.AnchorBlockID)
	}

	// Lane 1's rows over 4 blocks: each ends above 0, so all four come back, by block.
	rows := largeLaneRows(t, 1)
	blockIDs := []uint32{id, id + 100, id + 101, id + 102}

	for _, b := range blockIDs {
		require.NoError(t, tc.server.store.InsertLaneMapRows(ctx, b, rows))
	}

	above, err := c.LaneMapRowsEndingAbove(ctx, 1, 0)
	require.NoError(t, err)
	require.Len(t, above, len(blockIDs))

	for i, r := range above {
		require.Equal(t, blockIDs[i], r.BlockID)
		require.Equal(t, rows[0], r.MapRow)
	}

	none, err := c.LaneMapRowsEndingAbove(ctx, 1, rows[0].Last)
	require.NoError(t, err)
	require.Empty(t, none)
}

// laneFloorsFlakyServer fails its first failures floor and rows-ending-above reads with
// Unavailable, after sending one part, as a service restarting mid-stream does.
type laneFloorsFlakyServer struct {
	*Blockchain
	failures int
	calls    int
}

func (s *laneFloorsFlakyServer) GetLaneFloors(req *blockchain_api.GetLaneFloorsRequest, stream grpc.ServerStreamingServer[blockchain_api.GetLaneFloorsResponse]) error {
	s.calls++
	if s.calls <= s.failures {
		if err := stream.Send(&blockchain_api.GetLaneFloorsResponse{Floors: []*blockchain_api.LaneFloor{{Lane: 9, Floor: 5, AnchorHash: make([]byte, chainhash.HashSize)}}}); err != nil {
			return err
		}

		return status.Error(codes.Unavailable, "restarting")
	}

	return s.Blockchain.GetLaneFloors(req, stream)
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
		{"one failure after a part, then the floors once", 1, 2, false},
		{"failing every attempt", 10, 3, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := setup(t)
			s.server.settings.GRPCMaxRetries = 3
			s.server.settings.GRPCRetryBackoff = time.Millisecond

			ctx := context.Background()
			blk, id := storedLaneRowsBlock(t, s)
			floors := []lane.Floor{{Lane: 7, Position: 100}}
			require.NoError(t, s.server.store.InsertLaneFloors(ctx, id, floors))

			srv := &laneFloorsFlakyServer{Blockchain: s.server, failures: tc.failures}
			client := laneRowsClient(t, s, srv, 1<<20)

			got, err := client.LaneFloors(ctx, 0)
			require.Equal(t, tc.calls, srv.calls)

			if tc.err {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			require.Equal(t, []lane.StoredFloor{{Floor: floors[0], AnchorBlockID: id, AnchorHeight: 1, AnchorHash: *blk.Hash()}}, got)
		})
	}

	t.Run("rows ending above", func(t *testing.T) {
		s := setup(t)
		s.server.settings.GRPCMaxRetries = 3
		s.server.settings.GRPCRetryBackoff = time.Millisecond

		ctx := context.Background()
		rows := []lane.MapRow{{Lane: 7, First: 1, Last: 9, Tag: lane.RowTagRange}}
		require.NoError(t, s.server.store.InsertLaneMapRows(ctx, 42, rows))

		srv := &laneFloorsFlakyServer{Blockchain: s.server, failures: 1}
		client := laneRowsClient(t, s, srv, 1<<20)

		got, err := client.LaneMapRowsEndingAbove(ctx, 7, 0)
		require.NoError(t, err)
		require.Equal(t, 2, srv.calls)
		require.Equal(t, []lane.BlockMapRow{{BlockID: 42, MapRow: rows[0]}}, got)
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
		_, err = storedLaneFloorsFromProto([]*blockchain_api.LaneFloor{f})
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

	got, err := c.LaneMapRowsEndingAbove(context.Background(), 7, lane.MaxPosition+1)
	require.NoError(t, err, "the largest floor")
	require.Empty(t, got)

	_, err = c.LaneMapRowsEndingAbove(context.Background(), 7, lane.MaxPosition+2)
	require.Error(t, err, "a position past the largest floor")
}
