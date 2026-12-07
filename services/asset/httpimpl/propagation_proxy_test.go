package httpimpl

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"
)

// TestProxyPropagationTxForwardsResolvedClientIP: Propagation must see the client
// Asset resolved, as the only X-Forwarded-For entry, whatever chain arrived, so
// it keys bans and limits on that client behind any proxy in front of Asset.
func TestProxyPropagationTxForwardsResolvedClientIP(t *testing.T) {
	tests := []struct {
		name       string
		remoteAddr string
		xff        string
		connection string
		wantXFF    string
	}{
		{name: "trusted public load balancer: forged hop left of it is dropped", remoteAddr: "203.0.113.5:1111", xff: "192.0.2.66, 198.51.100.7", wantXFF: "198.51.100.7"},
		{name: "untrusted client: forged header does not survive", remoteAddr: "198.51.100.8:1111", xff: "192.0.2.66", wantXFF: "198.51.100.8"},
		{name: "client cannot strip the chain with a Connection header", remoteAddr: "203.0.113.5:1111", xff: "198.51.100.7", connection: "X-Forwarded-For", wantXFF: "198.51.100.7"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var gotXFF []string

			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotXFF = r.Header.Values(echo.HeaderXForwardedFor)

				w.WriteHeader(http.StatusOK)
			}))
			defer backend.Close()

			tSettings := baseTestSettings()
			tSettings.Asset.TrustedProxyCIDRs = "203.0.113.0/24"
			tSettings.Asset.PropagationProxyEnabled = true
			tSettings.Asset.PropagationProxyAddress = backend.URL

			srv := newTestServer(t, tSettings)

			req := httptest.NewRequest(http.MethodPost, "/api/v1/tx", strings.NewReader("tx"))
			req.RemoteAddr = tt.remoteAddr
			req.Header.Set(echo.HeaderXForwardedFor, tt.xff)

			if tt.connection != "" {
				req.Header.Set("Connection", tt.connection)
			}

			rec := httptest.NewRecorder()
			srv.e.ServeHTTP(rec, req)

			require.Equal(t, http.StatusOK, rec.Code)
			require.Equal(t, []string{tt.wantXFF}, gotXFF)
		})
	}
}
