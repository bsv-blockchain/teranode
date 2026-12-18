package alert

import (
	"context"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-alert-system/app/models"
	"github.com/bsv-blockchain/go-alert-system/app/models/model"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/teranode/services/alert/alert_api"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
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

// TestServer_ListAlerts_legacyTextAndRepeatedSequence pins that an informational alert
// whose text is not UTF-8 still lists (protobuf rejects invalid strings, failing the
// whole page), and that two rows sharing a sequence number keep distinct ids.
func TestServer_ListAlerts_legacyTextAndRepeatedSequence(t *testing.T) {
	ctx := context.Background()
	server := loadTestServer(t, t.TempDir(), &chaincfg.TestNetParams)

	legacy := encodeTestAlert(1, 1_700_000_000, models.AlertTypeInformational, informationalPayload("caf\xe9"))
	saveTestAlert(t, server, 1, legacy)

	repeated := models.NewAlertMessage(model.WithAllDependencies(server.appConfig), model.New())
	repeated.SequenceNumber = 1
	repeated.Hash = fmt.Sprintf("%064x", 101)
	repeated.Raw = encodeTestAlert(1, 1_700_000_100, models.AlertTypeInformational, informationalPayload("again"))
	require.NoError(t, repeated.Save(ctx))

	resp, err := server.ListAlerts(ctx, &alert_api.ListAlertsRequest{})
	require.NoError(t, err)

	_, err = proto.Marshal(resp)
	require.NoError(t, err, "the page must survive protobuf encoding")

	require.Len(t, resp.Alerts, 2)
	require.NotEqual(t, resp.Alerts[0].Id, resp.Alerts[1].Id)

	byRaw := map[string]*alert_api.AlertInfo{}
	for _, a := range resp.Alerts {
		require.NotZero(t, a.Id)
		byRaw[a.Raw] = a
	}

	require.Equal(t, "Informational: caf\uFFFD", byRaw[legacy].Summary)
	require.Equal(t, "Informational: again", byRaw[repeated.Raw].Summary)
}

// TestServer_ListAlerts_storeNotLoaded pins that a server whose store is not loaded
// refuses instead of panicking.
func TestServer_ListAlerts_storeNotLoaded(t *testing.T) {
	server := New(ulogger.TestLogger{}, test.CreateBaseTestSettings(t), nil, nil, nil, nil, nil)

	_, err := server.ListAlerts(context.Background(), &alert_api.ListAlertsRequest{})
	require.Error(t, err)
}

// TestServer_ListAlerts_edgeStores pins that an empty store lists nothing, and that a
// row with a short header or an out-of-range signed time is still listed, without a time.
func TestServer_ListAlerts_edgeStores(t *testing.T) {
	type wantAlert struct {
		typeName     string
		alertType    uint32
		hasTimestamp bool
	}

	tests := []struct {
		name string
		rows []string // stored as sequences 1, 2, ...
		want map[uint32]wantAlert
	}{
		{name: "empty store", want: map[uint32]wantAlert{}},
		{
			name: "short header and out-of-range timestamps",
			rows: []string{
				"00",
				encodeTestAlert(2, math.MaxUint64, models.AlertTypeInformational, informationalPayload("late")),
				encodeTestAlert(3, 253_402_300_800, models.AlertTypeInformational, informationalPayload("year 10000")),
			},
			want: map[uint32]wantAlert{
				1: {typeName: "unknown"},
				2: {typeName: "informational", alertType: uint32(models.AlertTypeInformational)},
				3: {typeName: "informational", alertType: uint32(models.AlertTypeInformational)},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := loadTestServer(t, t.TempDir(), &chaincfg.TestNetParams)
			for i, raw := range tt.rows {
				saveTestAlert(t, server, uint32(i+1), raw) //nolint:gosec // a handful of test rows
			}

			resp, err := server.ListAlerts(context.Background(), &alert_api.ListAlertsRequest{})
			require.NoError(t, err)
			require.NotNil(t, resp.Alerts)
			require.Len(t, resp.Alerts, len(tt.want))
			require.Equal(t, uint32(len(tt.rows)), resp.Total)          //nolint:gosec // a handful of test rows
			require.Equal(t, uint32(len(tt.rows)), resp.LatestSequence) //nolint:gosec // a handful of test rows

			for _, a := range resp.Alerts {
				want, ok := tt.want[a.SequenceNumber]
				require.True(t, ok, "unexpected sequence %d", a.SequenceNumber)
				require.Equal(t, want.typeName, a.TypeName, "sequence %d", a.SequenceNumber)
				require.Equal(t, want.alertType, a.AlertType, "sequence %d", a.SequenceNumber)
				require.Equal(t, want.hasTimestamp, a.Timestamp != nil, "sequence %d", a.SequenceNumber)
			}
		})
	}
}

// TestListAlertsLimit pins the default and the cap on the page size.
func TestListAlertsLimit(t *testing.T) {
	tests := []struct {
		requested uint32
		want      int
	}{
		{requested: 0, want: defaultListAlertsLimit},
		{requested: 7, want: 7},
		{requested: maxListAlertsLimit, want: maxListAlertsLimit},
		{requested: 5000, want: maxListAlertsLimit},
	}

	for _, tt := range tests {
		require.Equal(t, tt.want, listAlertsLimit(tt.requested), "requested %d", tt.requested)
	}
}
