package alert

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/alert/alert_api"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

// TestClient_ListAlerts pins the proto-to-native mapping end to end against a real
// alert store, including the zero Timestamp of an undecodable row.
func TestClient_ListAlerts(t *testing.T) {
	client, _ := newBufconnClient(t, seedListAlerts(t))

	list, err := client.ListAlerts(context.Background(), 0, 0)
	require.NoError(t, err)
	require.Equal(t, uint32(5), list.Total)
	require.Equal(t, uint32(4), list.LatestSequence)
	require.Len(t, list.Alerts, 5)

	undecodable, first := list.Alerts[0], list.Alerts[3]

	require.Equal(t, uint32(4), undecodable.SequenceNumber)
	require.Equal(t, "unknown", undecodable.TypeName)
	require.True(t, undecodable.Timestamp.IsZero())

	require.Equal(t, uint32(1), first.SequenceNumber)
	require.NotZero(t, first.ID)
	require.Equal(t, "informational", first.TypeName)
	require.Equal(t, "Informational: first", first.Summary)
	require.Equal(t, time.Unix(1_700_000_000, 0).UTC(), first.Timestamp)
	require.False(t, first.ReceivedAt.IsZero())
	require.True(t, first.Processed)

	paged, err := client.ListAlerts(context.Background(), 1, 3)
	require.NoError(t, err)
	require.Len(t, paged.Alerts, 1)
	require.Equal(t, uint32(1), paged.Alerts[0].SequenceNumber)

	seq, ok, err := client.LatestAlertSequence(context.Background())
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, uint32(4), seq)

	// An empty store answers with sequence 0 too, so only ok tells it from the genesis alert.
	empty, _ := newBufconnClient(t, loadTestServer(t, t.TempDir(), &chaincfg.TestNetParams))
	_, ok, err = empty.LatestAlertSequence(context.Background())
	require.NoError(t, err)
	require.False(t, ok)
}

// TestClient_Errors pins that a missing address and an unreachable alert service
// both surface as errors, which the asset endpoint maps to 503.
func TestClient_Errors(t *testing.T) {
	tests := []struct {
		name    string
		call    func(t *testing.T) error
		wantErr error
	}{
		{
			name: "NewClient without alert_grpcAddress",
			call: func(t *testing.T) error {
				_, err := NewClient(context.Background(), ulogger.TestLogger{}, &settings.Settings{})
				return err
			},
			wantErr: errors.ErrConfiguration,
		},
		{
			name: "LatestAlertSequence without an alert store",
			call: func(t *testing.T) error {
				client, _ := newBufconnClient(t, &Server{})
				_, _, err := client.LatestAlertSequence(context.Background())

				return err
			},
			wantErr: errors.ErrServiceUnavailable,
		},
		{
			name: "ListAlerts after the server stops",
			call: func(t *testing.T) error {
				client, grpcServer := newBufconnClient(t, &Server{})
				grpcServer.Stop()

				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()

				_, err := client.ListAlerts(ctx, 0, 0)

				return err
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.call(t)
			require.Error(t, err)

			if tt.wantErr != nil {
				require.True(t, errors.Is(err, tt.wantErr), "got %v", err)
			}
		})
	}
}

// newBufconnClient serves server's alert API over an in-memory listener and returns
// a Client connected to it, plus the gRPC server so a test can stop it early.
func newBufconnClient(t *testing.T, server *Server) (*Client, *grpc.Server) {
	t.Helper()

	lis := bufconn.Listen(1 << 20)
	grpcServer := grpc.NewServer()
	alert_api.RegisterAlertAPIServer(grpcServer, server)

	go func() { _ = grpcServer.Serve(lis) }()

	t.Cleanup(grpcServer.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	client := newClientFromConn(conn, ulogger.TestLogger{})
	t.Cleanup(func() { _ = client.Close() })

	return client, grpcServer
}
