package clientip

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"
)

// TestConfigure pins the trust rule each http_trustedProxies value gives:
// which peers may report the client IP in X-Forwarded-For and the scheme in
// X-Forwarded-Proto. Ban lists and rate limits key on that IP.
func TestConfigure(t *testing.T) {
	tests := []struct {
		name       string
		value      string
		remoteAddr string
		xff        string
		wantIP     string
		wantScheme string
	}{
		{name: "default: public client cannot set its own IP", value: "", remoteAddr: "198.51.100.7:1234", xff: "192.0.2.50", wantIP: "198.51.100.7", wantScheme: "http"},
		{name: "default: private proxy is trusted", value: "", remoteAddr: "10.0.0.5:1234", xff: "198.51.100.7", wantIP: "198.51.100.7", wantScheme: "https"},
		{name: "default: loopback proxy is trusted", value: "", remoteAddr: "127.0.0.1:1234", xff: "198.51.100.7", wantIP: "198.51.100.7", wantScheme: "https"},
		{name: "default: client-supplied hop left of the proxy is ignored", value: "", remoteAddr: "10.0.0.5:1234", xff: "192.0.2.50, 198.51.100.7", wantIP: "198.51.100.7", wantScheme: "https"},
		{name: "default: public proxy is not trusted", value: "", remoteAddr: "203.0.113.5:1234", xff: "198.51.100.7", wantIP: "203.0.113.5", wantScheme: "http"},
		{name: "direct: private proxy is not trusted", value: "direct", remoteAddr: "10.0.0.5:1234", xff: "198.51.100.7", wantIP: "10.0.0.5", wantScheme: "http"},
		{name: "direct: loopback proxy is not trusted", value: " DIRECT ", remoteAddr: "127.0.0.1:1234", xff: "198.51.100.7", wantIP: "127.0.0.1", wantScheme: "http"},
		{name: "CIDRs: listed public proxy is trusted", value: "203.0.113.0/24|2001:db8::/32", remoteAddr: "203.0.113.5:1234", xff: "198.51.100.7", wantIP: "198.51.100.7", wantScheme: "https"},
		{name: "CIDRs: listed IPv6 proxy is trusted", value: "203.0.113.0/24|2001:db8::/32", remoteAddr: "[2001:db8::1]:1234", xff: "198.51.100.7", wantIP: "198.51.100.7", wantScheme: "https"},
		{name: "CIDRs: unlisted private proxy is not trusted", value: "203.0.113.0/24", remoteAddr: "10.0.0.5:1234", xff: "198.51.100.7", wantIP: "10.0.0.5", wantScheme: "http"},
		{name: "CIDRs: unlisted link-local proxy is not trusted", value: "203.0.113.0/24", remoteAddr: "169.254.1.1:1234", xff: "198.51.100.7", wantIP: "169.254.1.1", wantScheme: "http"},
		{name: "CIDRs: loopback stays trusted", value: "203.0.113.0/24", remoteAddr: "127.0.0.1:1234", xff: "198.51.100.7", wantIP: "198.51.100.7", wantScheme: "https"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := echo.New()
			require.NoError(t, Configure(e, tt.value, "http_trustedProxies"))

			req := httptest.NewRequest(http.MethodGet, "/", nil)
			req.RemoteAddr = tt.remoteAddr
			req.Header.Set(echo.HeaderXForwardedFor, tt.xff)
			req.Header.Set(echo.HeaderXRealIP, "192.0.2.99")
			req.Header.Set(echo.HeaderXForwardedProto, "https")

			c := e.NewContext(req, httptest.NewRecorder())
			require.Equal(t, tt.wantIP, c.RealIP())
			require.Equal(t, tt.wantScheme, c.Scheme())
		})
	}
}

// TestConfigureRejectsInvalidValues: a typo must fail startup and name the
// setting, never fall back to a wider or different trust rule.
func TestConfigureRejectsInvalidValues(t *testing.T) {
	for _, value := range []string{"not-a-cidr", "10.0.0.0/8|not-a-cidr", "direct|10.0.0.0/8", "10.0.0.1", "|"} {
		t.Run(value, func(t *testing.T) {
			e := echo.New()

			err := Configure(e, value, "asset_trustedProxyCIDRs")
			require.Error(t, err)
			require.Contains(t, err.Error(), "asset_trustedProxyCIDRs")
			require.Nil(t, e.IPExtractor)
		})
	}
}
