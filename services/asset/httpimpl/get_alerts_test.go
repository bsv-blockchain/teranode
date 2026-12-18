package httpimpl

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/alert"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"
)

// fakeAlertClient returns a fixed list or error and records the paging it was asked for.
type fakeAlertClient struct {
	list          *alert.AlertList
	err           error
	limit, offset uint32
}

func (f *fakeAlertClient) ListAlerts(_ context.Context, limit, offset uint32) (*alert.AlertList, error) {
	f.limit, f.offset = limit, offset
	return f.list, f.err
}

// TestGetAlerts pins the JSON shape and that a missing or failing alert service is a
// 503 the dashboard can show, never a 500 or the internal gRPC error text.
func TestGetAlerts(t *testing.T) {
	signed := time.Unix(1_700_000_000, 0).UTC()
	received := time.Unix(1_700_000_050, 0).UTC()

	list := &alert.AlertList{
		Total:          2,
		LatestSequence: 2,
		Alerts: []*alert.AlertInfo{
			{ID: 8, SequenceNumber: 2, Hash: "h2", TypeName: "unknown", ReceivedAt: received, Raw: "zz"},
			{ID: 7, SequenceNumber: 1, Hash: "h1", AlertType: 1, TypeName: "informational", Timestamp: signed,
				ReceivedAt: received, Processed: true, Summary: "Informational: hi", Raw: "01"},
		},
	}

	tests := []struct {
		name       string
		client     alert.ClientI
		query      string
		wantStatus int
		wantError  string
		wantLimit  uint32
		wantOffset uint32
	}{
		{name: "not configured", client: nil, wantStatus: http.StatusServiceUnavailable, wantError: "alert service not configured"},
		{name: "unavailable", client: &fakeAlertClient{err: errors.NewServiceError("dial failed 10.0.0.1:8093")}, wantStatus: http.StatusServiceUnavailable, wantError: "alert service unavailable"},
		{name: "bad limit", client: &fakeAlertClient{list: list}, query: "?limit=abc", wantStatus: http.StatusBadRequest},
		{name: "ok", client: &fakeAlertClient{list: list}, query: "?limit=10&offset=5", wantStatus: http.StatusOK, wantLimit: 10, wantOffset: 5},
		{name: "caps limit and offset", client: &fakeAlertClient{list: list}, query: "?limit=500&offset=99999999999", wantStatus: http.StatusOK, wantLimit: 100, wantOffset: math.MaxUint32},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := &HTTP{logger: ulogger.TestLogger{}, settings: DefaultAssetTestSettings(), e: echo.New(), alertClient: tt.client}

			req := httptest.NewRequest(http.MethodGet, "/api/v1/alerts"+tt.query, nil)
			rec := httptest.NewRecorder()

			err := h.GetAlerts(h.e.NewContext(req, rec))
			if httpErr, ok := err.(*echo.HTTPError); ok {
				require.Equal(t, tt.wantStatus, httpErr.Code)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.wantStatus, rec.Code)

			if tt.wantError != "" {
				require.Contains(t, rec.Body.String(), tt.wantError)
				require.NotContains(t, rec.Body.String(), "dial failed")

				return
			}

			var body AlertsResponse
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
			require.Equal(t, uint32(2), body.Total)
			require.Equal(t, uint32(2), body.LatestSequence)
			require.Len(t, body.Alerts, 2)
			require.Equal(t, uint64(8), body.Alerts[0].ID)
			require.Nil(t, body.Alerts[0].Timestamp)
			require.Equal(t, signed, *body.Alerts[1].Timestamp)
			require.Equal(t, "Informational: hi", body.Alerts[1].Summary)
			require.True(t, body.Alerts[1].Processed)

			fake := tt.client.(*fakeAlertClient)
			require.Equal(t, tt.wantLimit, fake.limit)
			require.Equal(t, tt.wantOffset, fake.offset)
		})
	}
}
