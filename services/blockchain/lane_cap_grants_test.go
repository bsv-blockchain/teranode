package blockchain

import (
	"context"
	"net"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/services/blockchain/blockchain_api"
	blockchain_store "github.com/bsv-blockchain/teranode/stores/blockchain"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// capGrantsStore answers LaneCapGrants with fixed grants, or err, and records the height it was
// asked for.
type capGrantsStore struct {
	blockchain_store.Store
	grants []lane.CapGrant
	err    error
	height uint32
}

func (s *capGrantsStore) LaneCapGrants(_ context.Context, height uint32) ([]lane.CapGrant, error) {
	s.height = height

	return s.grants, s.err
}

// rawCapGrants answers GetLaneCapGrants with a fixed response, as a server that sent it would.
type rawCapGrants struct {
	blockchain_api.BlockchainAPIClient
	resp *blockchain_api.GetLaneCapGrantsResponse
}

func (c *rawCapGrants) GetLaneCapGrants(context.Context, *blockchain_api.GetLaneCapGrantsRequest, ...grpc.CallOption) (*blockchain_api.GetLaneCapGrantsResponse, error) {
	return c.resp, nil
}

// capGrantsServer answers a Client's GetLaneCapGrants from a server, as gRPC would.
type capGrantsServer struct {
	blockchain_api.BlockchainAPIClient
	server *Blockchain
}

func (c *capGrantsServer) GetLaneCapGrants(ctx context.Context, in *blockchain_api.GetLaneCapGrantsRequest, _ ...grpc.CallOption) (*blockchain_api.GetLaneCapGrantsResponse, error) {
	return c.server.GetLaneCapGrants(ctx, in)
}

// Block assembly in a process of its own reads the grants through the server and a client: each
// field arrives as the store gave it, the hand-out time to the nanosecond, and a grant out of range
// is refused.
func TestGetLaneCapGrantsRoundTrip(t *testing.T) {
	tc := setup(t)

	handedAt := time.Unix(1_700_000_000, 123_456_789)
	store := &capGrantsStore{Store: tc.server.store, grants: []lane.CapGrant{
		{Lane: 3, First: 2_001, Height: 996, HandedAt: handedAt},
		{Lane: 255, First: lane.MaxPosition, Height: 1_000, HandedAt: handedAt.Add(time.Minute)},
	}}
	tc.server.store = store

	c := &Client{client: &capGrantsServer{server: tc.server}, logger: tc.logger}

	got, err := c.LaneCapGrants(context.Background(), 995)
	require.NoError(t, err)
	require.Equal(t, uint32(995), store.height)
	require.Len(t, got, 2)

	for i, want := range store.grants {
		require.Equal(t, want.Lane, got[i].Lane)
		require.Equal(t, want.First, got[i].First)
		require.Equal(t, want.Height, got[i].Height)
		require.True(t, want.HandedAt.Equal(got[i].HandedAt), "%s, want %s", got[i].HandedAt, want.HandedAt)
	}

	// A lane that caps nothing has First lane.FirstPosition, and it crosses the wire with its height and time.
	store.grants = []lane.CapGrant{{Lane: 1, First: lane.FirstPosition, Height: 996, HandedAt: handedAt}}

	got, err = c.LaneCapGrants(context.Background(), 995)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, lane.FirstPosition, got[0].First)
	require.Equal(t, uint32(996), got[0].Height)
	require.True(t, handedAt.Equal(got[0].HandedAt))

	store.grants, store.err = nil, context.DeadlineExceeded

	_, err = c.LaneCapGrants(context.Background(), 995)
	require.Error(t, err, "the store's error reaches the client")

	// A client refuses a grant whose lane or first position does not fit, whatever sent it.
	for name, g := range map[string]*blockchain_api.LaneCapGrant{
		"lane above 255":       {Lane: lane.MaxLane + 1, First: 1},
		"first above the lane": {Lane: 1, First: lane.MaxPosition + 1},
		"first 0":              {Lane: 1, First: 0},
	} {
		raw := &Client{client: &rawCapGrants{resp: &blockchain_api.GetLaneCapGrantsResponse{Grants: []*blockchain_api.LaneCapGrant{g}}}, logger: tc.logger}

		_, err = raw.LaneCapGrants(context.Background(), 995)
		require.Error(t, err, name)
	}
}

// A block assembly in the blockchain service's process reads the grants from the store directly,
// at the height it asks for.
func TestLocalClientLaneCapGrants(t *testing.T) {
	tc := setup(t)

	store := &capGrantsStore{Store: tc.server.store, grants: []lane.CapGrant{{Lane: 3, First: 9, Height: 7}}}
	c := &LocalClient{store: store}

	got, err := c.LaneCapGrants(context.Background(), 7)
	require.NoError(t, err)
	require.Equal(t, store.grants, got)
	require.Equal(t, uint32(7), store.height)
}

// conversionStore is a real blockchain store with the two conversion reads observed: it records the
// segment each completion check asks about, fails a read when the row asks for a fault, and lists
// the segments in listOrder (indexes into the store's own list) when the row gives one.
type conversionStore struct {
	blockchain_store.Store
	segmentErr  error
	completeErr error
	listOrder   []int
	checked     []uint32
}

func (s *conversionStore) LaneConversionSegments(ctx context.Context) ([]lane.ConversionSegment, error) {
	if s.segmentErr != nil {
		return nil, s.segmentErr
	}

	segments, err := s.Store.LaneConversionSegments(ctx)
	if err != nil || s.listOrder == nil {
		return segments, err
	}

	listed := make([]lane.ConversionSegment, 0, len(s.listOrder))
	for _, i := range s.listOrder {
		listed = append(listed, segments[i])
	}

	return listed, nil
}

func (s *conversionStore) LaneConversionComplete(ctx context.Context, segment uint32) (bool, error) {
	s.checked = append(s.checked, segment)

	if s.completeErr != nil {
		return false, s.completeErr
	}

	return s.Store.LaneConversionComplete(ctx, segment)
}

// recordConversion records segments 1 to segments in a fresh sqlitememory blockchain store, each
// with its block list, and completes those listed in complete.
func recordConversion(t *testing.T, name string, segments uint32, complete []uint32) blockchain_store.Store {
	t.Helper()

	ctx := context.Background()

	storeURL, err := url.Parse("sqlitememory:///lane_conversion_" + strings.ReplaceAll(name, " ", "_"))
	require.NoError(t, err)

	store, err := blockchainsql.New(ulogger.TestLogger{}, storeURL, test.CreateBaseTestSettings(t))
	require.NoError(t, err)

	for id := uint32(1); id <= segments; id++ {
		first := uint64(id)*1_000_000 + 1

		require.NoError(t, store.InsertLaneConversionSegment(ctx, lane.ConversionSegment{
			ID: id, First: first, PrefixLast: first + 2, Last: first + 2,
			SourceTipBlockID: 900_000, SourceTipHash: chainhash.Hash{0xEE}, ManifestDigest: chainhash.Hash{byte(id)},
		}))
		require.NoError(t, store.InsertLaneConversionBlocks(ctx, id, []lane.ConversionBlock{{Seq: 0, BlockID: 700_000 + id, Height: 700_000 + id, First: first, Count: 3}}))
	}

	for _, id := range complete {
		require.NoError(t, store.CompleteLaneConversionSegment(ctx, id, chainhash.Hash{byte(id)}))
	}

	return store
}

// Strict lane input at shadow turns on only when the newest conversion segment is complete, whether
// the answer comes from the store, the local client or the gRPC client.
func TestLaneConversionFinished(t *testing.T) {
	tc := setup(t)

	// The service over a real gRPC server and connection, so the call's registration and wire
	// mapping are exercised; each row swaps the store under it.
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	grpcServer := grpc.NewServer()
	blockchain_api.RegisterBlockchainAPIServer(grpcServer, tc.server)

	go grpcServer.Serve(lis) //nolint:errcheck // ends with Stop

	t.Cleanup(grpcServer.Stop)

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	t.Cleanup(func() { _ = conn.Close() })

	remote := &Client{client: blockchain_api.NewBlockchainAPIClient(conn), logger: tc.logger}

	tests := []struct {
		name        string
		segments    uint32
		complete    []uint32
		segmentErr  error
		completeErr error
		listOrder   []int
		want        bool
		wantChecked []uint32
	}{
		{name: "no segment", want: false},
		{name: "newest incomplete", segments: 1, want: false, wantChecked: []uint32{1}},
		{name: "newest complete", segments: 1, complete: []uint32{1}, want: true, wantChecked: []uint32{1}},
		{name: "older complete, newer incomplete", segments: 2, complete: []uint32{1}, want: false, wantChecked: []uint32{2}},
		{name: "older incomplete, newer complete", segments: 2, complete: []uint32{2}, want: true, wantChecked: []uint32{2}},
		{name: "newest listed first", segments: 2, complete: []uint32{2}, listOrder: []int{1, 0}, want: true, wantChecked: []uint32{2}},
		{name: "newest listed in the middle", segments: 3, complete: []uint32{1, 2}, listOrder: []int{0, 2, 1}, want: false, wantChecked: []uint32{3}},
		{name: "store error", segmentErr: context.DeadlineExceeded, want: false},
		{name: "completion record unreadable", segments: 1, completeErr: context.DeadlineExceeded, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := &conversionStore{Store: recordConversion(t, tt.name, tt.segments, tt.complete), segmentErr: tt.segmentErr, completeErr: tt.completeErr, listOrder: tt.listOrder}
			tc.server.store = store

			local := &LocalClient{store: store}

			for name, finished := range map[string]func(context.Context) (bool, error){
				"local": local.LaneConversionFinished,
				"grpc":  remote.LaneConversionFinished,
			} {
				store.checked = nil

				got, err := finished(context.Background())
				if tt.segmentErr != nil || tt.completeErr != nil {
					require.Error(t, err, name)
					require.False(t, got, name)

					continue
				}

				require.NoError(t, err, name)
				require.Equal(t, tt.want, got, name)
				require.Equal(t, tt.wantChecked, store.checked, "%s asks about the newest segment only", name)
			}
		})
	}
}

// The decision read from the store's own records: false with no segment, false until the newest
// segment is recorded complete, and false again once a newer segment starts.
func TestLaneConversionFinishedFromTheStore(t *testing.T) {
	tc := setup(t)
	ctx := context.Background()
	local := &LocalClient{store: tc.server.store}

	segment := func(id, first, last uint32) lane.ConversionSegment {
		return lane.ConversionSegment{
			ID: id, First: uint64(first), PrefixLast: uint64(last), Last: uint64(last),
			SourceTipBlockID: 900_000, SourceTipHash: chainhash.Hash{0xEE}, ManifestDigest: chainhash.Hash{byte(id)},
		}
	}

	finished := func() bool {
		t.Helper()

		got, err := local.LaneConversionFinished(ctx)
		require.NoError(t, err)

		return got
	}

	require.False(t, finished(), "no segment")

	require.NoError(t, tc.server.store.InsertLaneConversionSegment(ctx, segment(1, 1_000_001, 1_000_003)))
	require.NoError(t, tc.server.store.InsertLaneConversionBlocks(ctx, 1, []lane.ConversionBlock{{Seq: 0, BlockID: 700_000, Height: 700_000, First: 1_000_001, Count: 3}}))
	require.False(t, finished(), "the newest segment is not complete")

	require.NoError(t, tc.server.store.CompleteLaneConversionSegment(ctx, 1, chainhash.Hash{1}))
	require.True(t, finished(), "the newest segment is complete")

	require.NoError(t, tc.server.store.InsertLaneConversionSegment(ctx, segment(2, 1_000_004, 1_000_004)))
	require.False(t, finished(), "a newer segment has started")

	// An empty segment, as a store synced at shadow records, finishes the conversion once complete.
	empty := lane.ConversionSegment{
		ID: 3, First: 1_000_005, PrefixLast: 1_000_004, Last: 1_000_004,
		SourceTipBlockID: 900_001, SourceTipHash: chainhash.Hash{0xEF}, ManifestDigest: chainhash.Hash{3},
	}
	require.NoError(t, tc.server.store.InsertLaneConversionSegment(ctx, empty))
	require.False(t, finished(), "the empty segment is not complete yet")

	require.NoError(t, tc.server.store.CompleteLaneConversionSegment(ctx, 3, chainhash.Hash{3}))
	require.True(t, finished(), "the empty segment is complete")
}
