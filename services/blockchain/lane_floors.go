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
// lane whose range ends above a floor. Floors accumulate, one per changed lane per anchor, so they
// are listed without their listed bitmaps, and a reader reads only the floor it picks, one bitmap
// of at most lane.MaxFloorListedBytes in one message. Rows ending above a floor can come from many
// blocks, so they, and the floor anchors, are read as parts on a stream within laneMapRowsPartBytes
// each. Floors are written in calls whose encoded floors come to at most laneMapRowsPartBytes,
// plus the anchor hash each call carries: every lane's floor stands alone, so the floors of one
// anchor need not go in one call.

// laneOutOfRange is the refusal of a lane number past a byte.
const laneOutOfRange = "lane %d is out of range"

// laneFloorsToProto encodes floors for an InsertLaneFloors request. The bytes are shared.
func laneFloorsToProto(floors []lane.Floor) []*blockchain_api.LaneFloor {
	out := make([]*blockchain_api.LaneFloor, len(floors))

	for i, f := range floors {
		out[i] = &blockchain_api.LaneFloor{Lane: uint32(f.Lane), Floor: f.Position, Listed: f.Listed}
	}

	return out
}

// storedLaneFloorToProto encodes a floor with its anchor for a GetLaneFloor response.
func storedLaneFloorToProto(f *lane.StoredFloor) *blockchain_api.LaneFloor {
	return &blockchain_api.LaneFloor{
		Lane:          uint32(f.Lane),
		Floor:         f.Position,
		Listed:        f.Listed,
		AnchorBlockId: f.AnchorBlockID,
		AnchorHeight:  f.AnchorHeight,
		AnchorHash:    f.AnchorHash[:],
	}
}

// laneFloorAnchorsToProto encodes floor anchors for a GetLaneFloorAnchors part.
func laneFloorAnchorsToProto(anchors []lane.FloorAnchor) []*blockchain_api.LaneFloorAnchor {
	out := make([]*blockchain_api.LaneFloorAnchor, len(anchors))

	for i, a := range anchors {
		out[i] = &blockchain_api.LaneFloorAnchor{Lane: uint32(a.Lane), AnchorBlockId: a.AnchorBlockID, AnchorHeight: a.AnchorHeight, AnchorHash: a.AnchorHash[:]}
	}

	return out
}

// laneFloorAnchorsFromProto decodes floor anchors from GetLaneFloorAnchors parts, each checked to fit.
func laneFloorAnchorsFromProto(anchors []*blockchain_api.LaneFloorAnchor) ([]lane.FloorAnchor, error) {
	out := make([]lane.FloorAnchor, 0, len(anchors))

	for _, a := range anchors {
		if a.GetLane() > lane.MaxLane {
			return nil, errors.NewProcessingError("lane floor anchor lane %d is out of range", a.GetLane())
		}

		hash, err := chainhash.NewHash(a.GetAnchorHash())
		if err != nil {
			return nil, errors.NewProcessingError("lane %d floor's anchor hash", a.GetLane(), err)
		}

		out = append(out, lane.FloorAnchor{Lane: uint8(a.GetLane()), AnchorBlockID: a.GetAnchorBlockId(), AnchorHeight: a.GetAnchorHeight(), AnchorHash: *hash}) //nolint:gosec // checked above
	}

	return out, nil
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

// storedLaneFloorFromProto decodes a floor with its anchor from a GetLaneFloor response, checked.
func storedLaneFloorFromProto(f *blockchain_api.LaneFloor) (*lane.StoredFloor, error) {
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

	return &lane.StoredFloor{Floor: own, AnchorBlockID: f.GetAnchorBlockId(), AnchorHeight: f.GetAnchorHeight(), AnchorHash: *hash}, nil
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
func insertStoredBlockLaneFloors(ctx context.Context, store blockchain_store.Store, anchorHash *chainhash.Hash, lateRows uint64, floors []lane.Floor) error {
	_, meta, err := store.GetBlockHeader(ctx, anchorHash)
	if err != nil {
		return err
	}

	if meta.Invalid {
		return errors.NewInvalidArgumentError("block %s is stored as invalid, so it anchors no lane floor", anchorHash.String())
	}

	return store.InsertLaneFloors(ctx, meta.ID, lateRows, floors)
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
		return errors.WrapGRPC(errors.NewInvalidArgumentError(laneOutOfRange, req.GetLane()))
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

// GetLaneHasRowsAtOrBelow reports whether a lane has any lane map row of a stored block at the
// requested height or below. The store stops at the first such row.
func (b *Blockchain) GetLaneHasRowsAtOrBelow(ctx context.Context, req *blockchain_api.GetLaneHasRowsAtOrBelowRequest) (*blockchain_api.GetLaneHasRowsAtOrBelowResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetLaneHasRowsAtOrBelow",
		tracing.WithParentStat(b.stats),
	)
	defer deferFn()

	if req.GetLane() > lane.MaxLane {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("lane %d is out of range", req.GetLane()))
	}

	has, err := b.store.LaneHasRowsAtOrBelow(ctx, uint8(req.GetLane()), req.GetMaxHeight()) //nolint:gosec // checked above
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &blockchain_api.GetLaneHasRowsAtOrBelowResponse{HasRows: has}, nil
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

	if err = insertStoredBlockLaneFloors(ctx, b.store, hash, req.GetLateRows(), floors); err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &emptypb.Empty{}, nil
}

// GetLaneLateRows returns the count of late lane map row inserts so far.
func (b *Blockchain) GetLaneLateRows(ctx context.Context, _ *emptypb.Empty) (*blockchain_api.GetLaneLateRowsResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetLaneLateRows",
		tracing.WithParentStat(b.stats),
	)
	defer deferFn()

	n, err := b.store.LaneLateRows(ctx)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &blockchain_api.GetLaneLateRowsResponse{LateRows: n}, nil
}

// GetLaneFloorAnchors sends the lane and anchor of every floor whose anchor block is stored at the
// requested height or above, without the floors, as parts within laneMapRowsPartBytes. No floor
// sends no part.
func (b *Blockchain) GetLaneFloorAnchors(req *blockchain_api.GetLaneFloorAnchorsRequest, stream grpc.ServerStreamingServer[blockchain_api.GetLaneFloorAnchorsResponse]) error {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(stream.Context(), "GetLaneFloorAnchors",
		tracing.WithParentStat(b.stats),
	)
	defer deferFn()

	anchors, err := b.store.LaneFloorAnchors(ctx, req.GetMinAnchorHeight())
	if err != nil {
		return errors.WrapGRPC(err)
	}

	for _, part := range splitParts(laneFloorAnchorsToProto(anchors), laneMapRowsPartBytes) {
		if err = stream.Send(&blockchain_api.GetLaneFloorAnchorsResponse{Anchors: part}); err != nil {
			return err
		}
	}

	return nil
}

// GetLaneFloor returns one lane's floor at an anchor block, with its anchor; no floor when none is
// stored.
func (b *Blockchain) GetLaneFloor(ctx context.Context, req *blockchain_api.GetLaneFloorRequest) (*blockchain_api.GetLaneFloorResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetLaneFloor",
		tracing.WithParentStat(b.stats),
	)
	defer deferFn()

	if req.GetLane() > lane.MaxLane {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError(laneOutOfRange, req.GetLane()))
	}

	f, err := b.store.LaneFloor(ctx, uint8(req.GetLane()), req.GetAnchorBlockId()) //nolint:gosec // checked above
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	if f == nil {
		return &blockchain_api.GetLaneFloorResponse{}, nil
	}

	return &blockchain_api.GetLaneFloorResponse{Floor: storedLaneFloorToProto(f)}, nil
}

// GetNewestLaneFloors sends each lane's newest floor that settles something anchored below the
// requested height, with its anchor, as parts within laneMapRowsPartBytes. No floor sends no part.
func (b *Blockchain) GetNewestLaneFloors(req *blockchain_api.GetNewestLaneFloorsRequest, stream grpc.ServerStreamingServer[blockchain_api.GetNewestLaneFloorsResponse]) error {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(stream.Context(), "GetNewestLaneFloors",
		tracing.WithParentStat(b.stats),
	)
	defer deferFn()

	floors, err := b.store.NewestLaneFloors(ctx, req.GetBelowHeight())
	if err != nil {
		return errors.WrapGRPC(err)
	}

	out := make([]*blockchain_api.LaneFloor, len(floors))
	for i := range floors {
		out[i] = storedLaneFloorToProto(&floors[i])
	}

	for _, part := range splitParts(out, laneMapRowsPartBytes) {
		if err = stream.Send(&blockchain_api.GetNewestLaneFloorsResponse{Floors: part}); err != nil {
			return err
		}
	}

	return nil
}

// GetLaneMapRowsEndingAboveFloors sends what GetLaneMapRowsEndingAbove sends for each lane asked,
// by lane, as parts within laneMapRowsPartBytes. No row sends no part.
func (b *Blockchain) GetLaneMapRowsEndingAboveFloors(req *blockchain_api.GetLaneMapRowsEndingAboveFloorsRequest, stream grpc.ServerStreamingServer[blockchain_api.GetLaneMapRowsEndingAboveResponse]) error {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(stream.Context(), "GetLaneMapRowsEndingAboveFloors",
		tracing.WithParentStat(b.stats),
	)
	defer deferFn()

	bounds := make([]lane.RowsAbove, len(req.GetBounds()))

	for i, r := range req.GetBounds() {
		if r.GetLane() > lane.MaxLane {
			return errors.WrapGRPC(errors.NewInvalidArgumentError(laneOutOfRange, r.GetLane()))
		}

		bounds[i] = lane.RowsAbove{Lane: uint8(r.GetLane()), Above: r.GetAbove(), MaxHeight: r.GetMaxHeight()} //nolint:gosec // checked above
	}

	rows, err := b.store.LaneMapRowsEndingAboveFloors(ctx, bounds)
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

// LaneHasRowsAtOrBelow reports whether a lane has any lane map row of a stored block at maxHeight
// or below. The reply is one bool, whatever the lane's history.
func (c *Client) LaneHasRowsAtOrBelow(ctx context.Context, laneNum uint8, maxHeight uint32) (bool, error) {
	resp, err := c.client.GetLaneHasRowsAtOrBelow(ctx, &blockchain_api.GetLaneHasRowsAtOrBelowRequest{Lane: uint32(laneNum), MaxHeight: maxHeight})
	if err != nil {
		return false, errors.UnwrapGRPC(err)
	}

	return resp.GetHasRows(), nil
}

// InsertLaneFloors stores the floors computed at an anchor block already stored, insert-only,
// after checking them all with lane.CheckFloors. It sends them in calls whose encoded floors come to
// at most laneMapRowsPartBytes each, plus the anchor hash each call carries. No floor is still one
// call, so the server checks the anchor. A call that fails leaves the floors of
// the calls before it stored; the insert is insert-only, so the caller's retry settles the rest.
// Every call carries lateRows, LaneLateRows as read before the floors were computed.
func (c *Client) InsertLaneFloors(ctx context.Context, anchorHash *chainhash.Hash, lateRows uint64, floors []lane.Floor) error {
	if err := lane.CheckFloors(floors); err != nil {
		return err
	}

	parts := splitParts(laneFloorsToProto(floors), laneMapRowsPartBytes)
	if len(parts) == 0 {
		parts = [][]*blockchain_api.LaneFloor{nil}
	}

	for _, part := range parts {
		if _, err := c.client.InsertLaneFloors(ctx, &blockchain_api.InsertLaneFloorsRequest{AnchorHash: anchorHash[:], Floors: part, LateRows: lateRows}); err != nil {
			return errors.UnwrapGRPC(err)
		}
	}

	return nil
}

// LaneLateRows returns the count of late lane map row inserts so far.
func (c *Client) LaneLateRows(ctx context.Context) (uint64, error) {
	resp, err := c.client.GetLaneLateRows(ctx, &emptypb.Empty{})
	if err != nil {
		return 0, errors.UnwrapGRPC(err)
	}

	return resp.GetLateRows(), nil
}

// LaneFloorAnchors returns the lane and anchor of every floor whose anchor block is stored at
// minAnchorHeight or above, without the floors, by lane and newest anchor first.
func (c *Client) LaneFloorAnchors(ctx context.Context, minAnchorHeight uint32) ([]lane.FloorAnchor, error) {
	anchors, err := readStream(ctx, c, func(ctx context.Context) (grpc.ServerStreamingClient[blockchain_api.GetLaneFloorAnchorsResponse], error) {
		return c.client.GetLaneFloorAnchors(ctx, &blockchain_api.GetLaneFloorAnchorsRequest{MinAnchorHeight: minAnchorHeight})
	}, (*blockchain_api.GetLaneFloorAnchorsResponse).GetAnchors)
	if err != nil {
		return nil, err
	}

	return laneFloorAnchorsFromProto(anchors)
}

// LaneFloor returns a lane's floor at an anchor block, with its anchor, checked; nil when none is
// stored.
func (c *Client) LaneFloor(ctx context.Context, laneNum uint8, anchorBlockID uint32) (*lane.StoredFloor, error) {
	resp, err := c.client.GetLaneFloor(ctx, &blockchain_api.GetLaneFloorRequest{Lane: uint32(laneNum), AnchorBlockId: anchorBlockID})
	if err != nil {
		return nil, errors.UnwrapGRPC(err)
	}

	if resp.GetFloor() == nil {
		return nil, nil
	}

	return storedLaneFloorFromProto(resp.GetFloor())
}

// NewestLaneFloors returns each lane's newest floor that settles something anchored below
// belowHeight, with its anchor, checked, by lane.
func (c *Client) NewestLaneFloors(ctx context.Context, belowHeight uint32) ([]lane.StoredFloor, error) {
	floors, err := readStream(ctx, c, func(ctx context.Context) (grpc.ServerStreamingClient[blockchain_api.GetNewestLaneFloorsResponse], error) {
		return c.client.GetNewestLaneFloors(ctx, &blockchain_api.GetNewestLaneFloorsRequest{BelowHeight: belowHeight})
	}, (*blockchain_api.GetNewestLaneFloorsResponse).GetFloors)
	if err != nil {
		return nil, err
	}

	out := make([]lane.StoredFloor, 0, len(floors))

	for _, f := range floors {
		sf, err := storedLaneFloorFromProto(f)
		if err != nil {
			return nil, err
		}

		out = append(out, *sf)
	}

	return out, nil
}

// LaneMapRowsEndingAboveFloors returns what LaneMapRowsEndingAbove returns for each of several
// lanes, in one call, by lane, then block and first position, each checked.
func (c *Client) LaneMapRowsEndingAboveFloors(ctx context.Context, bounds []lane.RowsAbove) ([]lane.BlockMapRow, error) {
	if len(bounds) == 0 {
		return nil, nil
	}

	req := &blockchain_api.GetLaneMapRowsEndingAboveFloorsRequest{Bounds: make([]*blockchain_api.GetLaneMapRowsEndingAboveRequest, len(bounds))}
	for i, b := range bounds {
		req.Bounds[i] = &blockchain_api.GetLaneMapRowsEndingAboveRequest{Lane: uint32(b.Lane), Above: b.Above, MaxHeight: b.MaxHeight}
	}

	rows, err := readStream(ctx, c, func(ctx context.Context) (grpc.ServerStreamingClient[blockchain_api.GetLaneMapRowsEndingAboveResponse], error) {
		return c.client.GetLaneMapRowsEndingAboveFloors(ctx, req)
	}, (*blockchain_api.GetLaneMapRowsEndingAboveResponse).GetRows)
	if err != nil {
		return nil, err
	}

	return blockMapRowsFromProto(rows)
}

func (c *LocalClient) NewestLaneFloors(ctx context.Context, belowHeight uint32) ([]lane.StoredFloor, error) {
	return c.store.NewestLaneFloors(ctx, belowHeight)
}

func (c *LocalClient) LaneMapRowsEndingAboveFloors(ctx context.Context, bounds []lane.RowsAbove) ([]lane.BlockMapRow, error) {
	return c.store.LaneMapRowsEndingAboveFloors(ctx, bounds)
}

func (c *LocalClient) LaneMapRowsEndingAbove(ctx context.Context, laneNum uint8, above uint64, maxHeight uint32) ([]lane.BlockMapRow, error) {
	return c.store.LaneMapRowsEndingAbove(ctx, laneNum, above, maxHeight)
}

func (c *LocalClient) LaneHasRowsAtOrBelow(ctx context.Context, laneNum uint8, maxHeight uint32) (bool, error) {
	return c.store.LaneHasRowsAtOrBelow(ctx, laneNum, maxHeight)
}

func (c *LocalClient) InsertLaneFloors(ctx context.Context, anchorHash *chainhash.Hash, lateRows uint64, floors []lane.Floor) error {
	return insertStoredBlockLaneFloors(ctx, c.store, anchorHash, lateRows, floors)
}

func (c *LocalClient) LaneLateRows(ctx context.Context) (uint64, error) {
	return c.store.LaneLateRows(ctx)
}

func (c *LocalClient) LaneFloorAnchors(ctx context.Context, minAnchorHeight uint32) ([]lane.FloorAnchor, error) {
	return c.store.LaneFloorAnchors(ctx, minAnchorHeight)
}

func (c *LocalClient) LaneFloor(ctx context.Context, laneNum uint8, anchorBlockID uint32) (*lane.StoredFloor, error) {
	return c.store.LaneFloor(ctx, laneNum, anchorBlockID)
}
