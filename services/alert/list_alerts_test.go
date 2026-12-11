package alert

import (
	"context"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-alert-system/app/models"
	"github.com/bsv-blockchain/go-alert-system/app/models/model"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/teranode/services/alert/alert_api"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

const unknownAlertType models.AlertType = 0x63

// seedListAlerts stores the genesis alert (0), two informational alerts (1, 2), an
// alert of an unknown type (3) and an undecodable row (4).
func seedListAlerts(t *testing.T) *Server {
	t.Helper()

	server := loadTestServer(t, t.TempDir(), &chaincfg.TestNetParams)
	require.NoError(t, models.CreateGenesisAlert(context.Background(), model.WithAllDependencies(server.appConfig)))

	saveTestAlert(t, server, 1, encodeTestAlert(1, 1_700_000_000, models.AlertTypeInformational, informationalPayload("first")))
	saveTestAlert(t, server, 2, encodeTestAlert(2, 1_700_000_100, models.AlertTypeInformational, informationalPayload("second")))
	saveTestAlert(t, server, 3, encodeTestAlert(3, 1_700_000_200, unknownAlertType, []byte{0, 0}))
	saveTestAlert(t, server, 4, "zz")

	return server
}

func sequences(alerts []*alert_api.AlertInfo) []uint32 {
	out := make([]uint32, 0, len(alerts))
	for _, a := range alerts {
		out = append(out, a.SequenceNumber)
	}

	return out
}

// TestServer_ListAlerts pins newest-first paging and that an alert which cannot be
// decoded is still listed, so one bad row never hides the others.
func TestServer_ListAlerts(t *testing.T) {
	server := seedListAlerts(t)

	tests := []struct {
		name   string
		limit  uint32
		offset uint32
		want   []uint32
	}{
		{name: "default limit lists all, newest first", want: []uint32{4, 3, 2, 1, 0}},
		{name: "limit and offset page", limit: 2, offset: 1, want: []uint32{3, 2}},
		{name: "offset past the end is empty", offset: 10, want: []uint32{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resp, err := server.ListAlerts(context.Background(), &alert_api.ListAlertsRequest{Limit: tt.limit, Offset: tt.offset})
			require.NoError(t, err)
			require.Equal(t, tt.want, sequences(resp.Alerts))
			require.Equal(t, uint32(5), resp.Total)
			require.Equal(t, uint32(4), resp.LatestSequence)
		})
	}

	resp, err := server.ListAlerts(context.Background(), &alert_api.ListAlertsRequest{})
	require.NoError(t, err)

	byID := map[uint32]*alert_api.AlertInfo{}
	for _, a := range resp.Alerts {
		byID[a.SequenceNumber] = a
	}

	first := byID[1]
	require.Equal(t, "informational", first.TypeName)
	require.Equal(t, uint32(models.AlertTypeInformational), first.AlertType)
	require.Equal(t, "Informational: first", first.Summary)
	require.Equal(t, time.Unix(1_700_000_000, 0).UTC(), first.Timestamp.AsTime())
	require.True(t, first.Processed)
	require.False(t, first.ReceivedAt.AsTime().IsZero())
	require.Equal(t, encodeTestAlert(1, 1_700_000_000, models.AlertTypeInformational, informationalPayload("first")), first.Raw)
	require.Equal(t, "0000000000000000000000000000000000000000000000000000000000000001", first.Hash)

	genesis := byID[0]
	require.Equal(t, "set_keys", genesis.TypeName)
	require.Equal(t, uint32(models.AlertTypeSetKeys), genesis.AlertType)
	require.Equal(t, time.Date(2923, time.November, 1, 1, 1, 1, 0, time.UTC), genesis.Timestamp.AsTime())
	require.Equal(t, "Genesis alert", genesis.Summary)

	require.Equal(t, "unknown", byID[3].TypeName)
	require.Equal(t, uint32(unknownAlertType), byID[3].AlertType)
	require.Empty(t, byID[3].Summary)

	require.Equal(t, "unknown", byID[4].TypeName)
	require.Nil(t, byID[4].Timestamp)
	require.Empty(t, byID[4].Summary)
	require.Equal(t, "zz", byID[4].Raw)
}

// TestServer_ListAlerts_storeNotLoaded pins that a server whose store is not loaded
// refuses instead of panicking.
func TestServer_ListAlerts_storeNotLoaded(t *testing.T) {
	server := New(ulogger.TestLogger{}, test.CreateBaseTestSettings(t), nil, nil, nil, nil, nil)

	_, err := server.ListAlerts(context.Background(), &alert_api.ListAlertsRequest{})
	require.Error(t, err)
}

// TestListAlertsLimit pins the default and the cap on the page size.
func TestListAlertsLimit(t *testing.T) {
	require.Equal(t, 100, listAlertsLimit(0))
	require.Equal(t, 7, listAlertsLimit(7))
	require.Equal(t, 1000, listAlertsLimit(5000))
}
