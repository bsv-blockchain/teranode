package blockchain

import (
	"bytes"
	"context"
	"io"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockchain/blockchain_api"
	blockchain_store "github.com/bsv-blockchain/teranode/stores/blockchain"
	"github.com/bsv-blockchain/teranode/util/lane"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

// laneMapRowsPartBytes bounds the encoded rows of one part of a block's lane map rows on the
// InsertLaneMapRowsInParts and GetLaneMapRowsInParts streams. A block's rows together can pass
// gRPC's 1 GB message limit (util/grpc_helper.go): the design's worst blocks come to 1.3 to 1.8 GB
// of hole data. One row's hole data is at most lane.MaxRowHoleDataBytes (64 MB), so every row fits
// in a part. A variable so a test can make it small.
var laneMapRowsPartBytes = 256 << 20

// laneMapRowsStreamMaxBytes bounds the total encoded size of the parts one InsertLaneMapRowsInParts
// stream may send, counted as each part arrives. The service holds the decoded rows, which take more
// memory than their encoding, and gRPC decodes a part in full before it is counted, so what a stream
// holds when it is refused can pass this by one part and the decoding overhead. 4 GiB is more than
// twice the design's widest block. A variable so a test can make it small.
var laneMapRowsStreamMaxBytes uint64 = 4 << 30

// laneMapRowsStreamMaxRows bounds the row count one InsertLaneMapRowsInParts stream may give, so the
// decoded rows it holds stay small however few bytes each row is encoded in. A block has a row per
// lane it took from, at most 256, plus a row each time a lane's hole data passes another 64 MB, about
// 64 more within laneMapRowsStreamMaxBytes, so 65,536 is far above any block.
const laneMapRowsStreamMaxRows = 1 << 16

// laneMapRowsToProto encodes lane map rows for an InsertLaneMapRows request or a GetLaneMapRows
// response. The bytes are shared, not copied.
func laneMapRowsToProto(rows []lane.MapRow) []*blockchain_api.LaneMapRow {
	if len(rows) == 0 {
		return nil
	}

	out := make([]*blockchain_api.LaneMapRow, len(rows))

	for i, r := range rows {
		out[i] = &blockchain_api.LaneMapRow{
			Lane:      uint32(r.Lane),
			First:     r.First,
			Last:      r.Last,
			FirstHole: r.FirstHole,
			Tag:       uint32(r.Tag),
			HoleData:  r.HoleData,
		}
	}

	return out
}

// laneMapRowsFromProto decodes lane map rows from an InsertLaneMapRows request or a GetLaneMapRows
// response. It checks only that each field fits; the store checks the rows themselves before it
// inserts them.
func laneMapRowsFromProto(rows []*blockchain_api.LaneMapRow) ([]lane.MapRow, error) {
	if len(rows) == 0 {
		return nil, nil
	}

	out := make([]lane.MapRow, len(rows))

	for i, r := range rows {
		if r.GetLane() > lane.MaxLane || r.GetTag() > 255 {
			return nil, errors.NewInvalidArgumentError("lane map row %d: lane %d or tag %d out of range", i, r.GetLane(), r.GetTag())
		}

		out[i] = lane.MapRow{
			Lane:      uint8(r.GetLane()), //nolint:gosec // checked above
			First:     r.GetFirst(),
			Last:      r.GetLast(),
			FirstHole: r.GetFirstHole(),
			Tag:       lane.RowTag(r.GetTag()), //nolint:gosec // checked above
			HoleData:  r.GetHoleData(),
		}
	}

	return out, nil
}

// insertStoredBlockLaneMapRows stores the lane map rows of the block hash names under the ID the
// store gave it. It refuses a block it does not find stored, or finds stored as invalid. The read
// and the insert are separate, so a block invalidated or deleted in between keeps the rows, as a
// block invalidated after its rows went in does. The store's insert is insert-only, so rows that
// say what is stored already write nothing and rows that differ fail.
func insertStoredBlockLaneMapRows(ctx context.Context, store blockchain_store.Store, hash *chainhash.Hash, rows []lane.MapRow) error {
	_, meta, err := store.GetBlockHeader(ctx, hash)
	if err != nil {
		return err
	}

	if meta.Invalid {
		return errors.NewInvalidArgumentError("block %s is stored as invalid, so it takes no lane map rows", hash.String())
	}

	return store.InsertLaneMapRows(ctx, meta.ID, rows)
}

// splitLaneMapRows cuts rows, in order, into parts whose encoded rows come to at most maxBytes. A
// row larger than maxBytes on its own takes a part of its own. No rows make no parts.
func splitLaneMapRows(rows []*blockchain_api.LaneMapRow, maxBytes int) [][]*blockchain_api.LaneMapRow {
	return splitParts(rows, maxBytes)
}

// splitParts cuts messages, in order, into parts whose encoding as a repeated field comes to at most
// maxBytes. A message larger than maxBytes on its own takes a part of its own. None make no parts.
func splitParts[T proto.Message](rows []T, maxBytes int) [][]T {
	var (
		parts [][]T
		start int
		size  int
	)

	for i, r := range rows {
		// A repeated message field: its tag, a length and the message.
		rowSize := protowire.SizeTag(1) + protowire.SizeBytes(proto.Size(r))

		if i > start && size+rowSize > maxBytes {
			parts = append(parts, rows[start:i])
			start, size = i, 0
		}

		size += rowSize
	}

	if start < len(rows) {
		parts = append(parts, rows[start:])
	}

	return parts
}

// receiveLaneMapRowsParts reads an InsertLaneMapRowsInParts stream to its end and returns the block
// it names and its rows. It returns rows only when the client ended the stream after its last part:
// a stream that breaks first or holds no part, a first part whose block hash does not parse, a part
// that names another block or another row count, a row count past laneMapRowsStreamMaxRows, parts
// holding more or fewer rows than the count they give, and parts past laneMapRowsStreamMaxBytes are
// errors, so nothing is inserted. It stops reading at the first part with a bad hash, too many rows
// or too many bytes.
func receiveLaneMapRowsParts(stream grpc.ClientStreamingServer[blockchain_api.InsertLaneMapRowsPart, emptypb.Empty]) (*chainhash.Hash, []lane.MapRow, error) {
	var (
		blockHash *chainhash.Hash
		rowCount  uint32
		protoRows []*blockchain_api.LaneMapRow
		parts     int
		received  uint64
	)

	for {
		part, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}

		if err != nil {
			return nil, nil, errors.NewServiceError("lane map rows stream ended before its last part", err)
		}

		if parts == 0 {
			if blockHash, err = chainhash.NewHash(part.GetBlockHash()); err != nil {
				return nil, nil, errors.NewInvalidArgumentError("lane map rows block hash", err)
			}

			rowCount = part.GetRowCount()

			if rowCount > laneMapRowsStreamMaxRows {
				return nil, nil, errors.NewInvalidArgumentError("lane map rows stream gives %d rows, more than %d", rowCount, laneMapRowsStreamMaxRows)
			}
		} else if !bytes.Equal(part.GetBlockHash(), blockHash[:]) || part.GetRowCount() != rowCount {
			return nil, nil, errors.NewInvalidArgumentError("lane map rows part %d names another block or row count than the first part", parts)
		}

		parts++

		received += uint64(proto.Size(part)) //nolint:gosec // a size is never negative
		if received > laneMapRowsStreamMaxBytes {
			return nil, nil, errors.NewInvalidArgumentError("lane map rows stream passes %d bytes", laneMapRowsStreamMaxBytes)
		}

		if uint64(len(protoRows))+uint64(len(part.GetRows())) > uint64(rowCount) {
			return nil, nil, errors.NewInvalidArgumentError("lane map rows parts hold more than the %d rows they give", rowCount)
		}

		protoRows = append(protoRows, part.GetRows()...)
	}

	if parts == 0 {
		return nil, nil, errors.NewInvalidArgumentError("lane map rows stream holds no part")
	}

	if uint64(len(protoRows)) != uint64(rowCount) {
		return nil, nil, errors.NewInvalidArgumentError("lane map rows parts hold %d rows, not the %d they give", len(protoRows), rowCount)
	}

	rows, err := laneMapRowsFromProto(protoRows)
	if err != nil {
		return nil, nil, err
	}

	return blockHash, rows, nil
}
