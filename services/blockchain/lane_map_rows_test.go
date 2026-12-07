package blockchain

import (
	"context"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockchain/blockchain_api"
	"github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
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

// laneRowsClient serves srv over an in-memory gRPC connection whose messages are limited to
// maxMessage bytes both ways, and returns a Client on it.
func laneRowsClient(t *testing.T, tc *testContext, srv blockchain_api.BlockchainAPIServer, maxMessage int) *Client {
	t.Helper()

	lis := bufconn.Listen(1 << 20)
	s := grpc.NewServer(grpc.MaxRecvMsgSize(maxMessage), grpc.MaxSendMsgSize(maxMessage))
	blockchain_api.RegisterBlockchainAPIServer(s, srv)

	go func() { _ = s.Serve(lis) }()

	t.Cleanup(s.Stop)

	conn, err := grpc.NewClient("passthrough:///lanerows",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxMessage), grpc.MaxCallSendMsgSize(maxMessage)))
	require.NoError(t, err)

	t.Cleanup(func() { _ = conn.Close() })

	return &Client{client: blockchain_api.NewBlockchainAPIClient(conn), logger: tc.logger, settings: tc.server.settings}
}

// laneRowsFlakyServer fails its first failures parts-stream calls with Unavailable, as a service
// restarting does (a read after sending one row first when partial is set), then serves them.
type laneRowsFlakyServer struct {
	*Blockchain
	failures int
	partial  bool
	calls    int
}

func (s *laneRowsFlakyServer) GetLaneMapRowsInParts(req *blockchain_api.GetLaneMapRowsRequest, stream grpc.ServerStreamingServer[blockchain_api.GetLaneMapRowsResponse]) error {
	s.calls++
	if s.calls <= s.failures {
		if s.partial {
			if err := stream.Send(&blockchain_api.GetLaneMapRowsResponse{Rows: []*blockchain_api.LaneMapRow{{Lane: 9, First: 1, Last: 1}}}); err != nil {
				return err
			}
		}

		return status.Error(codes.Unavailable, "restarting")
	}

	return s.Blockchain.GetLaneMapRowsInParts(req, stream)
}

func (s *laneRowsFlakyServer) InsertLaneMapRowsInParts(stream grpc.ClientStreamingServer[blockchain_api.InsertLaneMapRowsPart, emptypb.Empty]) error {
	s.calls++
	if s.calls <= s.failures {
		return status.Error(codes.Unavailable, "restarting")
	}

	return s.Blockchain.InsertLaneMapRowsInParts(stream)
}

// A read, and an insert in parts, retries its stream on a transient error, as the connection retries
// a one-message call, and gives up after grpc_max_retries attempts.
func TestLaneMapRowsRetriesTheStreamOnATransientError(t *testing.T) {
	for _, tc := range []struct {
		name     string
		insert   bool
		failures int
		partial  bool
		calls    int
		err      bool
	}{
		{"one failure, then the rows", false, 1, false, 2, false},
		{"one failure after a row, then the rows once", false, 1, true, 2, false},
		{"failing every attempt", false, 10, false, 3, true},
		{"an insert in parts: one failure, then the rows", true, 1, false, 2, false},
		{"an insert in parts failing every attempt", true, 10, false, 3, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := setup(t)
			s.server.settings.GRPCMaxRetries = 3
			s.server.settings.GRPCRetryBackoff = time.Millisecond

			ctx := context.Background()
			blk, blockID := storedLaneRowsBlock(t, s)
			srv := &laneRowsFlakyServer{Blockchain: s.server, failures: tc.failures, partial: tc.partial}
			client := laneRowsClient(t, s, srv, 1<<20)

			var (
				rows []lane.MapRow
				got  []lane.MapRow
				err  error
			)

			if tc.insert {
				setLaneMapRowsPartBytes(t, 32<<10)

				rows = largeLaneRows(t, 6)
				err = client.InsertLaneMapRows(ctx, blk.Hash(), rows)

				stored, readErr := s.server.store.LaneMapRows(ctx, blockID)
				require.NoError(t, readErr)

				got = stored
			} else {
				rows = largeLaneRows(t, 1)
				require.NoError(t, s.server.store.InsertLaneMapRows(ctx, blockID, rows))

				got, err = client.LaneMapRows(ctx, blockID)
			}

			require.Equal(t, tc.calls, srv.calls)

			if tc.err {
				require.Error(t, err)

				if tc.insert {
					require.Empty(t, got)
				}

				return
			}

			require.NoError(t, err)
			require.Equal(t, rows, got)
		})
	}
}

// laneRowsOldServer is a blockchain service from before the parts streams: it answers the
// one-message lane map rows calls only.
type laneRowsOldServer struct {
	blockchain_api.UnimplementedBlockchainAPIServer
	server *Blockchain
}

func (s *laneRowsOldServer) GetLaneMapRows(ctx context.Context, in *blockchain_api.GetLaneMapRowsRequest) (*blockchain_api.GetLaneMapRowsResponse, error) {
	return s.server.GetLaneMapRows(ctx, in)
}

func (s *laneRowsOldServer) InsertLaneMapRows(ctx context.Context, in *blockchain_api.InsertLaneMapRowsRequest) (*emptypb.Empty, error) {
	return s.server.InsertLaneMapRows(ctx, in)
}

// A reader reads back a block's stored rows, through the server and a client, and nothing for a
// block without rows.
func TestGetLaneMapRowsReturnsTheRowsStoredWithTheBlock(t *testing.T) {
	tc := setup(t)
	blk := mockBlock(tc, t)

	rows := []lane.MapRow{
		{Lane: 3, First: 1, Last: 10, Tag: lane.RowTagRange},
		{Lane: 7, First: 1, Last: 90_000, Tag: lane.RowTagRange},
	}

	_, _, err := tc.server.store.StoreBlock(context.Background(), blk, "peer")
	require.NoError(t, err)

	_, meta, err := tc.server.store.GetBlockHeader(context.Background(), blk.Hash())
	require.NoError(t, err)
	require.NoError(t, tc.server.store.InsertLaneMapRows(context.Background(), meta.ID, rows))

	c := laneRowsClient(t, tc, tc.server, 1<<20)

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

			var c ClientI = laneRowsClient(t, tc, tc.server, 1<<20)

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

// largeLaneRows is one row per lane for lanes 1 to lanes, each holding every other position of the
// lane's first 131,072, so each row's hole data is two plain Roaring containers, about 16 KB.
func largeLaneRows(t *testing.T, lanes int) []lane.MapRow {
	t.Helper()

	var rows []lane.MapRow

	for l := 1; l <= lanes; l++ {
		taken := roaring64.New()
		for p := uint64(1); p <= 2*65_536; p += 2 {
			taken.Add(p)
		}

		laneRows, err := lane.BuildMapRows(uint8(l), taken) //nolint:gosec // l is at most lanes
		require.NoError(t, err)

		rows = append(rows, laneRows...)
	}

	return rows
}

// setLaneMapRowsPartBytes sets the part budget for the test and restores it after.
func setLaneMapRowsPartBytes(t *testing.T, n int) {
	t.Helper()

	before := laneMapRowsPartBytes
	laneMapRowsPartBytes = n

	t.Cleanup(func() { laneMapRowsPartBytes = before })
}

// storedLaneRowsBlock stores a block with no rows and returns it with its ID.
func storedLaneRowsBlock(t *testing.T, tc *testContext) (*model.Block, uint32) {
	t.Helper()

	blk := mockBlock(tc, t)

	_, _, err := tc.server.store.StoreBlock(context.Background(), blk, "peer")
	require.NoError(t, err)

	_, meta, err := tc.server.store.GetBlockHeader(context.Background(), blk.Hash())
	require.NoError(t, err)

	return blk, meta.ID
}

// A block's rows larger than one gRPC message go in parts and come back in parts: one message
// holding them all is refused both ways, and the parts insert and read the same rows.
func TestLaneMapRowsTravelInPartsPastTheMessageLimit(t *testing.T) {
	const maxMessage = 64 << 10

	setLaneMapRowsPartBytes(t, 32<<10)

	tc := setup(t)
	blk, id := storedLaneRowsBlock(t, tc)
	ctx := context.Background()
	rows := largeLaneRows(t, 6)

	require.GreaterOrEqual(t, len(splitLaneMapRows(laneMapRowsToProto(rows), laneMapRowsPartBytes)), 3)

	c := laneRowsClient(t, tc, tc.server, maxMessage)

	_, err := c.client.InsertLaneMapRows(ctx, &blockchain_api.InsertLaneMapRowsRequest{BlockHash: blk.Hash()[:], Rows: laneMapRowsToProto(rows)})
	require.Equal(t, codes.ResourceExhausted, status.Code(err), "one message cannot carry the rows")

	require.NoError(t, c.InsertLaneMapRows(ctx, blk.Hash(), rows))
	require.NoError(t, c.InsertLaneMapRows(ctx, blk.Hash(), rows), "the same rows again write nothing")

	stored, err := tc.server.store.LaneMapRows(ctx, id)
	require.NoError(t, err)
	require.Equal(t, rows, stored)

	_, err = c.client.GetLaneMapRows(ctx, &blockchain_api.GetLaneMapRowsRequest{BlockId: id})
	require.Equal(t, codes.ResourceExhausted, status.Code(err), "one message cannot carry the rows back")

	got, err := c.LaneMapRows(ctx, id)
	require.NoError(t, err)
	require.Equal(t, rows, got)
}

// Against a blockchain service from before the parts streams, rows go and come back in one message,
// as before, including rows that a newer service would take in parts.
func TestLaneMapRowsAgainstAServiceWithoutParts(t *testing.T) {
	setLaneMapRowsPartBytes(t, 32<<10)

	tc := setup(t)
	small, smallID := storedLaneRowsBlock(t, tc)
	ctx := context.Background()
	c := laneRowsClient(t, tc, &laneRowsOldServer{server: tc.server}, 1<<20)

	rows := []lane.MapRow{{Lane: 7, First: 1, Last: 9, Tag: lane.RowTagRange}}
	require.NoError(t, c.InsertLaneMapRows(ctx, small.Hash(), rows))

	got, err := c.LaneMapRows(ctx, smallID)
	require.NoError(t, err)
	require.Equal(t, rows, got)

	tc2 := setup(t)
	large, largeID := storedLaneRowsBlock(t, tc2)
	c2 := laneRowsClient(t, tc2, &laneRowsOldServer{server: tc2.server}, 1<<20)

	largeRows := largeLaneRows(t, 6)
	require.Greater(t, len(splitLaneMapRows(laneMapRowsToProto(largeRows), laneMapRowsPartBytes)), 1)
	require.NoError(t, c2.InsertLaneMapRows(ctx, large.Hash(), largeRows))

	stored, err := tc2.server.store.LaneMapRows(ctx, largeID)
	require.NoError(t, err)
	require.Equal(t, largeRows, stored)

	got, err = c2.LaneMapRows(ctx, largeID)
	require.NoError(t, err)
	require.Equal(t, largeRows, got)
}

// lanePartsStream is the server's end of an InsertLaneMapRowsInParts stream: it hands out parts,
// then end, which is io.EOF for a client that ended the stream after its last part.
type lanePartsStream struct {
	grpc.ClientStreamingServer[blockchain_api.InsertLaneMapRowsPart, emptypb.Empty]
	parts  []*blockchain_api.InsertLaneMapRowsPart
	end    error
	closed bool
}

// unread is how many parts the service did not read.
func (s *lanePartsStream) unread() int { return len(s.parts) }

func (s *lanePartsStream) Recv() (*blockchain_api.InsertLaneMapRowsPart, error) {
	if len(s.parts) == 0 {
		return nil, s.end
	}

	p := s.parts[0]
	s.parts = s.parts[1:]

	return p, nil
}

func (s *lanePartsStream) Context() context.Context { return context.Background() }

func (s *lanePartsStream) SendAndClose(*emptypb.Empty) error {
	s.closed = true
	return nil
}

// The service inserts a block's rows from parts only when the client ended the stream after its last
// part and the parts agree on the block and hold exactly the rows they count; anything else inserts
// nothing.
func TestInsertLaneMapRowsInPartsInsertsOnlyAWholeStream(t *testing.T) {
	rows := laneMapRowsToProto([]lane.MapRow{
		{Lane: 1, First: 1, Last: 9, Tag: lane.RowTagRange},
		{Lane: 2, First: 1, Last: 9, Tag: lane.RowTagRange},
		{Lane: 3, First: 1, Last: 9, Tag: lane.RowTagRange},
	})

	other := chainhash.HashH([]byte("another block"))

	part := func(hash []byte, count uint32, r ...*blockchain_api.LaneMapRow) *blockchain_api.InsertLaneMapRowsPart {
		return &blockchain_api.InsertLaneMapRowsPart{BlockHash: hash, RowCount: count, Rows: r}
	}

	for _, tc := range []struct {
		name     string
		parts    func(hash []byte) []*blockchain_api.InsertLaneMapRowsPart
		end      error
		invalid  bool
		maxBytes uint64
		unread   int
	}{
		{"the whole stream", func(h []byte) []*blockchain_api.InsertLaneMapRowsPart {
			return []*blockchain_api.InsertLaneMapRowsPart{part(h, 3, rows[0], rows[1]), part(h, 3, rows[2])}
		}, io.EOF, false, 0, 0},
		{"a stream that breaks after every row but before its end", func(h []byte) []*blockchain_api.InsertLaneMapRowsPart {
			return []*blockchain_api.InsertLaneMapRowsPart{part(h, 3, rows[0], rows[1]), part(h, 3, rows[2])}
		}, status.Error(codes.Canceled, "client gone"), false, 0, 0},
		{"a part naming another block", func(h []byte) []*blockchain_api.InsertLaneMapRowsPart {
			return []*blockchain_api.InsertLaneMapRowsPart{part(h, 3, rows[0], rows[1]), part(other[:], 3, rows[2])}
		}, io.EOF, true, 0, 0},
		{"a part with another row count", func(h []byte) []*blockchain_api.InsertLaneMapRowsPart {
			return []*blockchain_api.InsertLaneMapRowsPart{part(h, 3, rows[0], rows[1]), part(h, 4, rows[2])}
		}, io.EOF, true, 0, 0},
		{"more rows than the count, refused before the next part", func(h []byte) []*blockchain_api.InsertLaneMapRowsPart {
			return []*blockchain_api.InsertLaneMapRowsPart{part(h, 2, rows[0], rows[1]), part(h, 2, rows[2]), part(h, 2)}
		}, io.EOF, true, 0, 1},
		{"parts past the byte bound, refused before the next part", func(h []byte) []*blockchain_api.InsertLaneMapRowsPart {
			return []*blockchain_api.InsertLaneMapRowsPart{part(h, 3, rows[0]), part(h, 3, rows[1]), part(h, 3, rows[2])}
		}, io.EOF, true, uint64(proto.Size(part(make([]byte, 32), 3, rows[0]))) + 1, 1},
		{"fewer rows than the count", func(h []byte) []*blockchain_api.InsertLaneMapRowsPart {
			return []*blockchain_api.InsertLaneMapRowsPart{part(h, 4, rows[0], rows[1]), part(h, 4, rows[2])}
		}, io.EOF, true, 0, 0},
		{"a first part whose block hash does not parse, refused at once", func([]byte) []*blockchain_api.InsertLaneMapRowsPart {
			return []*blockchain_api.InsertLaneMapRowsPart{part([]byte{1, 2, 3}, 3, rows[0]), part([]byte{1, 2, 3}, 3, rows[1])}
		}, io.EOF, true, 0, 1},
		{"a row count past the bound, refused at the first part", func(h []byte) []*blockchain_api.InsertLaneMapRowsPart {
			return []*blockchain_api.InsertLaneMapRowsPart{part(h, laneMapRowsStreamMaxRows+1, rows[0]), part(h, laneMapRowsStreamMaxRows+1, rows[1])}
		}, io.EOF, true, 0, 1},
		{"no part", func([]byte) []*blockchain_api.InsertLaneMapRowsPart { return nil }, io.EOF, true, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			s := setup(t)
			blk, id := storedLaneRowsBlock(t, s)

			if tc.maxBytes > 0 {
				before := laneMapRowsStreamMaxBytes
				laneMapRowsStreamMaxBytes = tc.maxBytes

				t.Cleanup(func() { laneMapRowsStreamMaxBytes = before })
			}

			stream := &lanePartsStream{parts: tc.parts(blk.Hash()[:]), end: tc.end}
			err := s.server.InsertLaneMapRowsInParts(stream)
			require.Equal(t, tc.unread, stream.unread())

			stored, readErr := s.server.store.LaneMapRows(ctx, id)
			require.NoError(t, readErr)

			if tc.name == "the whole stream" {
				require.NoError(t, err)
				require.True(t, stream.closed)

				want, convErr := laneMapRowsFromProto(rows)
				require.NoError(t, convErr)
				require.Equal(t, want, stored)

				return
			}

			require.Error(t, err)
			require.False(t, stream.closed)
			require.Empty(t, stored)

			if tc.invalid {
				require.ErrorIs(t, errors.UnwrapGRPC(err), errors.ErrInvalidArgument)
			}
		})
	}
}

// Parts keep the rows' order, stay within the budget, and put a row larger than the budget in a
// part of its own; no rows make no parts.
func TestSplitLaneMapRows(t *testing.T) {
	require.Nil(t, splitLaneMapRows(nil, 100))

	row := func(holeBytes int) *blockchain_api.LaneMapRow {
		return &blockchain_api.LaneMapRow{Lane: 1, First: 1, Last: 2, HoleData: make([]byte, holeBytes)}
	}

	rows := []*blockchain_api.LaneMapRow{row(10), row(10), row(500), row(10), row(40), row(40)}
	parts := splitLaneMapRows(rows, 100)

	var joined []*blockchain_api.LaneMapRow

	for _, p := range parts {
		require.NotEmpty(t, p)

		if len(p) > 1 {
			require.LessOrEqual(t, proto.Size(&blockchain_api.GetLaneMapRowsResponse{Rows: p}), 100, "a part of several rows stays within the budget")
		}

		joined = append(joined, p...)
	}

	require.Equal(t, rows, joined)
	require.Len(t, parts, 4, "10+10 | 500 | 10+40 | 40")
	require.Equal(t, []*blockchain_api.LaneMapRow{rows[2]}, parts[1], "the oversized row goes alone")

	exact := []*blockchain_api.LaneMapRow{row(10), row(10)}
	require.Len(t, splitLaneMapRows(exact, proto.Size(&blockchain_api.GetLaneMapRowsResponse{Rows: exact})), 1, "rows that fill the budget exactly make one part")
}

// The production part budget, and a part holding one row of the largest hole data, both fit in
// gRPC's 1 GB message limit with room for the part's block hash and count.
func TestLaneMapRowsPartFitsOneMessage(t *testing.T) {
	const grpcMessageLimit = 1 << 30

	largestRow := proto.Size(&blockchain_api.LaneMapRow{Lane: 255, First: lane.MaxPosition, Last: lane.MaxPosition, FirstHole: lane.MaxPosition, Tag: 255, HoleData: make([]byte, lane.MaxRowHoleDataBytes)})

	require.Equal(t, 256<<20, laneMapRowsPartBytes)
	require.Less(t, max(laneMapRowsPartBytes, largestRow)+1<<10, grpcMessageLimit)
}

// A stream that gives exactly the most rows a stream may give is taken whole.
func TestReceiveLaneMapRowsPartsTakesTheMostRows(t *testing.T) {
	hash := chainhash.HashH([]byte("block"))

	rows := make([]*blockchain_api.LaneMapRow, laneMapRowsStreamMaxRows)
	for i := range rows {
		rows[i] = &blockchain_api.LaneMapRow{}
	}

	stream := &lanePartsStream{parts: []*blockchain_api.InsertLaneMapRowsPart{{BlockHash: hash[:], RowCount: laneMapRowsStreamMaxRows, Rows: rows}}, end: io.EOF}

	got, gotRows, err := receiveLaneMapRowsParts(stream)
	require.NoError(t, err)
	require.Equal(t, hash, *got)
	require.Len(t, gotRows, laneMapRowsStreamMaxRows)
}
