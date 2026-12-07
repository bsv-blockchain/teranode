package blockchain

import (
	"context"
	"io"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockchain/blockchain_api"
	blockchain_store "github.com/bsv-blockchain/teranode/stores/blockchain"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/tracing"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"
)

// Lane floors over the blockchain service, and the rows a reader loads with them: every row of a
// lane whose range ends above a floor. A lane's floor is one listed bitmap of at most
// lane.MaxFloorListedBytes, and rows ending above a floor can come from many blocks, so both are
// read as parts on a stream within laneMapRowsPartBytes each. Floors are written in calls of at most
// laneMapRowsPartBytes each: every lane's floor stands alone, so the floors of one anchor need not
// go in one call.

// laneFloorsToProto encodes floors for an InsertLaneFloors request. The bytes are shared.
func laneFloorsToProto(floors []lane.Floor) []*blockchain_api.LaneFloor {
	out := make([]*blockchain_api.LaneFloor, len(floors))

	for i, f := range floors {
		out[i] = &blockchain_api.LaneFloor{Lane: uint32(f.Lane), Floor: f.Position, Listed: f.Listed}
	}

	return out
}

// storedLaneFloorsToProto encodes floors with their anchors for a GetLaneFloors part.
func storedLaneFloorsToProto(floors []lane.StoredFloor) []*blockchain_api.LaneFloor {
	out := make([]*blockchain_api.LaneFloor, len(floors))

	for i, f := range floors {
		out[i] = &blockchain_api.LaneFloor{
			Lane:          uint32(f.Lane),
			Floor:         f.Position,
			Listed:        f.Listed,
			AnchorBlockId: f.AnchorBlockID,
			AnchorHeight:  f.AnchorHeight,
			AnchorHash:    f.AnchorHash[:],
		}
	}

	return out
}

// laneFloorFromProto decodes one floor's own fields. It checks only that each fits; the store
// checks the floor itself.
func laneFloorFromProto(f *blockchain_api.LaneFloor) (lane.Floor, error) {
	if f.GetLane() > lane.MaxLane {
		return lane.Floor{}, errors.NewInvalidArgumentError("lane floor lane %d is out of range", f.GetLane())
	}

	listed := f.GetListed()
	if len(listed) == 0 {
		listed = nil
	}

	return lane.Floor{Lane: uint8(f.GetLane()), Position: f.GetFloor(), Listed: listed}, nil //nolint:gosec // checked above
}

// laneFloorsFromProto decodes the floors of an InsertLaneFloors request, ignoring their anchor fields.
func laneFloorsFromProto(floors []*blockchain_api.LaneFloor) ([]lane.Floor, error) {
	out := make([]lane.Floor, len(floors))

	for i, f := range floors {
		var err error
		if out[i], err = laneFloorFromProto(f); err != nil {
			return nil, err
		}
	}

	return out, nil
}

// storedLaneFloorsFromProto decodes floors with their anchors from GetLaneFloors parts, each checked.
func storedLaneFloorsFromProto(floors []*blockchain_api.LaneFloor) ([]lane.StoredFloor, error) {
	out := make([]lane.StoredFloor, 0, len(floors))

	for _, f := range floors {
		own, err := laneFloorFromProto(f)
		if err != nil {
			return nil, err
		}

		if _, err = own.Check(); err != nil {
			return nil, err
		}

		hash, err := chainhash.NewHash(f.GetAnchorHash())
		if err != nil {
			return nil, errors.NewProcessingError("lane %d floor's anchor hash", own.Lane, err)
		}

		out = append(out, lane.StoredFloor{Floor: own, AnchorBlockID: f.GetAnchorBlockId(), AnchorHeight: f.GetAnchorHeight(), AnchorHash: *hash})
	}

	return out, nil
}

// blockMapRowsToProto encodes rows with their blocks for a GetLaneMapRowsEndingAbove part.
func blockMapRowsToProto(rows []lane.BlockMapRow) []*blockchain_api.LaneBlockMapRow {
	out := make([]*blockchain_api.LaneBlockMapRow, len(rows))

	for i, r := range rows {
		out[i] = &blockchain_api.LaneBlockMapRow{BlockId: r.BlockID, Row: laneMapRowsToProto([]lane.MapRow{r.MapRow})[0]}
	}

	return out
}

// blockMapRowsFromProto decodes rows with their blocks, each checked.
func blockMapRowsFromProto(rows []*blockchain_api.LaneBlockMapRow) ([]lane.BlockMapRow, error) {
	out := make([]lane.BlockMapRow, 0, len(rows))

	for _, r := range rows {
		if r.GetRow() == nil {
			return nil, errors.NewProcessingError("lane map row of block %d is missing", r.GetBlockId())
		}

		decoded, err := laneMapRowsFromProto([]*blockchain_api.LaneMapRow{r.GetRow()})
		if err != nil {
			return nil, err
		}

		row := lane.BlockMapRow{BlockID: r.GetBlockId(), MapRow: decoded[0]}

		if _, err = row.Check(); err != nil {
			return nil, errors.NewProcessingError("lane map row of block %d", r.GetBlockId(), err)
		}

		out = append(out, row)
	}

	return out, nil
}

// insertStoredBlockLaneFloors stores the floors computed at the anchor block hash names, under the
// ID the store gave it. It refuses an anchor it does not find stored, or finds stored as invalid.
func insertStoredBlockLaneFloors(ctx context.Context, store blockchain_store.Store, anchorHash *chainhash.Hash, floors []lane.Floor) error {
	_, meta, err := store.GetBlockHeader(ctx, anchorHash)
	if err != nil {
		return err
	}

	if meta.Invalid {
		return errors.NewInvalidArgumentError("block %s is stored as invalid, so it anchors no lane floor", anchorHash.String())
	}

	return store.InsertLaneFloors(ctx, meta.ID, floors)
}

// GetLaneMapRowsEndingAbove sends every lane map row of a lane whose range ends above a position,
// from every stored block at the requested height or below, as parts within laneMapRowsPartBytes.
// No row sends no part.
func (b *Blockchain) GetLaneMapRowsEndingAbove(req *blockchain_api.GetLaneMapRowsEndingAboveRequest, stream grpc.ServerStreamingServer[blockchain_api.GetLaneMapRowsEndingAboveResponse]) error {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(stream.Context(), "GetLaneMapRowsEndingAbove",
		tracing.WithParentStat(b.stats),
	)
	defer deferFn()

	if req.GetLane() > lane.MaxLane {
		return errors.WrapGRPC(errors.NewInvalidArgumentError("lane %d is out of range", req.GetLane()))
	}

	rows, err := b.store.LaneMapRowsEndingAbove(ctx, uint8(req.GetLane()), req.GetAbove(), req.GetMaxHeight()) //nolint:gosec // checked above
	if err != nil {
		return errors.WrapGRPC(err)
	}

	for _, part := range splitParts(blockMapRowsToProto(rows), laneMapRowsPartBytes) {
		if err = stream.Send(&blockchain_api.GetLaneMapRowsEndingAboveResponse{Rows: part}); err != nil {
			return err
		}
	}

	return nil
}

// InsertLaneFloors stores the floors computed at an anchor block already stored, insert-only.
func (b *Blockchain) InsertLaneFloors(ctx context.Context, req *blockchain_api.InsertLaneFloorsRequest) (*emptypb.Empty, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "InsertLaneFloors",
		tracing.WithParentStat(b.stats),
	)
	defer deferFn()

	hash, err := chainhash.NewHash(req.GetAnchorHash())
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("lane floors anchor hash", err))
	}

	floors, err := laneFloorsFromProto(req.GetFloors())
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	if err = insertStoredBlockLaneFloors(ctx, b.store, hash, floors); err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &emptypb.Empty{}, nil
}

// GetLaneFloors sends every floor whose anchor block is stored at the requested height or above,
// with its anchor, as parts within laneMapRowsPartBytes. No floor sends no part.
func (b *Blockchain) GetLaneFloors(req *blockchain_api.GetLaneFloorsRequest, stream grpc.ServerStreamingServer[blockchain_api.GetLaneFloorsResponse]) error {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(stream.Context(), "GetLaneFloors",
		tracing.WithParentStat(b.stats),
	)
	defer deferFn()

	floors, err := b.store.LaneFloors(ctx, req.GetMinAnchorHeight())
	if err != nil {
		return errors.WrapGRPC(err)
	}

	for _, part := range splitParts(storedLaneFloorsToProto(floors), laneMapRowsPartBytes) {
		if err = stream.Send(&blockchain_api.GetLaneFloorsResponse{Floors: part}); err != nil {
			return err
		}
	}

	return nil
}

// readStream reads every part of a server stream that open starts, and returns what each part
// holds in order. Each attempt, retried through util.RetryTransient as the connection retries a
// one-message call, reads from the start again.
func readStream[Part any, Item any](ctx context.Context, c *Client, open func(context.Context) (grpc.ServerStreamingClient[Part], error), items func(*Part) []Item) ([]Item, error) {
	var out []Item

	err := util.RetryTransient(ctx, c.settings.GRPCMaxRetries, c.settings.GRPCRetryBackoff, "blockchain", func(ctx context.Context) error {
		out = nil

		streamCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		stream, err := open(streamCtx)
		if err != nil {
			return err
		}

		for {
			part, recvErr := stream.Recv()
			if errors.Is(recvErr, io.EOF) {
				return nil
			}

			if recvErr != nil {
				return recvErr
			}

			out = append(out, items(part)...)
		}
	})
	if err != nil {
		return nil, errors.UnwrapGRPC(err)
	}

	return out, nil
}

// LaneMapRowsEndingAbove returns every lane map row of a lane whose range ends above a position,
// from every stored block at maxHeight or below, by block and first position, each checked.
func (c *Client) LaneMapRowsEndingAbove(ctx context.Context, laneNum uint8, above uint64, maxHeight uint32) ([]lane.BlockMapRow, error) {
	rows, err := readStream(ctx, c, func(ctx context.Context) (grpc.ServerStreamingClient[blockchain_api.GetLaneMapRowsEndingAboveResponse], error) {
		return c.client.GetLaneMapRowsEndingAbove(ctx, &blockchain_api.GetLaneMapRowsEndingAboveRequest{Lane: uint32(laneNum), Above: above, MaxHeight: maxHeight})
	}, (*blockchain_api.GetLaneMapRowsEndingAboveResponse).GetRows)
	if err != nil {
		return nil, err
	}

	return blockMapRowsFromProto(rows)
}

// InsertLaneFloors stores the floors computed at an anchor block already stored, insert-only, in
// calls of at most laneMapRowsPartBytes each, after checking them all with lane.CheckFloors. No
// floor is still one call, so the server checks the anchor. A call that fails leaves the floors of
// the calls before it stored; the insert is insert-only, so the caller's retry settles the rest.
func (c *Client) InsertLaneFloors(ctx context.Context, anchorHash *chainhash.Hash, floors []lane.Floor) error {
	if err := lane.CheckFloors(floors); err != nil {
		return err
	}

	parts := splitParts(laneFloorsToProto(floors), laneMapRowsPartBytes)
	if len(parts) == 0 {
		parts = [][]*blockchain_api.LaneFloor{nil}
	}

	for _, part := range parts {
		if _, err := c.client.InsertLaneFloors(ctx, &blockchain_api.InsertLaneFloorsRequest{AnchorHash: anchorHash[:], Floors: part}); err != nil {
			return errors.UnwrapGRPC(err)
		}
	}

	return nil
}

// LaneFloors returns every floor whose anchor block is stored at minAnchorHeight or above, with its
// anchor, by lane and newest anchor first, each checked.
func (c *Client) LaneFloors(ctx context.Context, minAnchorHeight uint32) ([]lane.StoredFloor, error) {
	floors, err := readStream(ctx, c, func(ctx context.Context) (grpc.ServerStreamingClient[blockchain_api.GetLaneFloorsResponse], error) {
		return c.client.GetLaneFloors(ctx, &blockchain_api.GetLaneFloorsRequest{MinAnchorHeight: minAnchorHeight})
	}, (*blockchain_api.GetLaneFloorsResponse).GetFloors)
	if err != nil {
		return nil, err
	}

	return storedLaneFloorsFromProto(floors)
}

func (c *LocalClient) LaneMapRowsEndingAbove(ctx context.Context, laneNum uint8, above uint64, maxHeight uint32) ([]lane.BlockMapRow, error) {
	return c.store.LaneMapRowsEndingAbove(ctx, laneNum, above, maxHeight)
}

func (c *LocalClient) InsertLaneFloors(ctx context.Context, anchorHash *chainhash.Hash, floors []lane.Floor) error {
	return insertStoredBlockLaneFloors(ctx, c.store, anchorHash, floors)
}

func (c *LocalClient) LaneFloors(ctx context.Context, minAnchorHeight uint32) ([]lane.StoredFloor, error) {
	return c.store.LaneFloors(ctx, minAnchorHeight)
}
