package httpimpl

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"
)

// TestProxyPropagationTxForwardsResolvedClientIP: Propagation must get the route's
// backend path and host, and the client Asset resolved as the only X-Forwarded-For
// entry whatever chain arrived, so it keys bans and limits on that client.
func TestProxyPropagationTxForwardsResolvedClientIP(t *testing.T) {
	tests := []struct {
		name       string
		route      string
		remoteAddr string
		xff        string
		connection string
		wantPath   string
		wantXFF    string
	}{
		{name: "trusted public load balancer: forged hop left of it is dropped", route: "/api/v1/tx", remoteAddr: "203.0.113.5:1111", xff: "192.0.2.66, 198.51.100.7", wantPath: "/tx", wantXFF: "198.51.100.7"},
		{name: "untrusted client: forged header does not survive", route: "/api/v1/tx", remoteAddr: "198.51.100.8:1111", xff: "192.0.2.66", wantPath: "/tx", wantXFF: "198.51.100.8"},
		{name: "client cannot strip the chain with a Connection header", route: "/api/v1/tx", remoteAddr: "203.0.113.5:1111", xff: "198.51.100.7", connection: "X-Forwarded-For", wantPath: "/tx", wantXFF: "198.51.100.7"},
		{name: "batch route goes to /txs", route: "/api/v1/txs", remoteAddr: "203.0.113.5:1111", xff: "192.0.2.66, 198.51.100.7", wantPath: "/txs", wantXFF: "198.51.100.7"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var (
				gotPath, gotHost string
				gotXFF           []string
			)

			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotPath, gotHost = r.URL.Path, r.Host
				gotXFF = r.Header.Values(echo.HeaderXForwardedFor)

				w.WriteHeader(http.StatusOK)
			}))
			defer backend.Close()

			tSettings := baseTestSettings()
			tSettings.Asset.TrustedProxyCIDRs = "203.0.113.0/24"
			tSettings.Asset.PropagationProxyEnabled = true
			tSettings.Asset.PropagationProxyAddress = backend.URL

			srv := newTestServer(t, tSettings)

			req := httptest.NewRequest(http.MethodPost, tt.route, strings.NewReader("tx"))
			req.RemoteAddr = tt.remoteAddr
			req.Header.Set(echo.HeaderXForwardedFor, tt.xff)

			if tt.connection != "" {
				req.Header.Set("Connection", tt.connection)
			}

			rec := httptest.NewRecorder()
			srv.e.ServeHTTP(rec, req)

			require.Equal(t, http.StatusOK, rec.Code)
			require.Equal(t, tt.wantPath, gotPath)
			require.Equal(t, strings.TrimPrefix(backend.URL, "http://"), gotHost)
			require.Equal(t, []string{tt.wantXFF}, gotXFF)
		})
	}
}
