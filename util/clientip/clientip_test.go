package clientip

import (
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"
)

// TestConfigure pins which peers may report the client IP (X-Forwarded-For)
// and scheme (X-Forwarded-Proto) per http_trustedProxies value. Past
// maxXFFBytes, reading only the rightmost entries keeps the proxy's client.
func TestConfigure(t *testing.T) {
	tests := []struct {
		name       string
		value      string
		remoteAddr string
		xff        string
		moreXFF    []string // further X-Forwarded-For lines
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
		{name: "cap: chain of exactly maxXFFBytes is parsed whole", value: "", remoteAddr: "10.0.0.5:1234", xff: padXFF(maxXFFBytes, "10.0.0.9, "+strings.Repeat("10.0.0.1, ", 40)+"10.0.0.2"), wantIP: "10.0.0.9", wantScheme: "https"},
		{name: "cap: chain one byte over resolves the same", value: "", remoteAddr: "10.0.0.5:1234", xff: padXFF(maxXFFBytes+1, "192.0.2.50, 198.51.100.7"), wantIP: "198.51.100.7", wantScheme: "https"},
		{name: "cap: padding cannot move a client onto its proxy", value: "203.0.113.0/24", remoteAddr: "203.0.113.5:1234", xff: strings.Repeat("192.0.2.50, ", 100) + "198.51.100.7", wantIP: "198.51.100.7", wantScheme: "https"},
		{name: "cap: client on the last of several lines", value: "", remoteAddr: "10.0.0.5:1234", xff: padXFF(300, "192.0.2.50"), moreXFF: []string{padXFF(300, "198.51.100.7")}, wantIP: "198.51.100.7", wantScheme: "https"},
		{name: "cap: separators between lines count", value: "", remoteAddr: "10.0.0.5:1234", xff: " ", moreXFF: append(slices.Repeat([]string{" "}, 299), "198.51.100.7"), wantIP: "198.51.100.7", wantScheme: "https"},
		{name: "cap: one entry over the cap is not an IP", value: "", remoteAddr: "10.0.0.5:1234", xff: strings.Repeat("1", maxXFFBytes+1), wantIP: "10.0.0.5", wantScheme: "https"},
		{name: "cap: all-trusted window gives its furthest hop", value: "", remoteAddr: "10.0.0.5:1234", xff: "198.51.100.7, " + strings.Repeat("10.0.0.1, ", 60) + "10.0.0.2", wantIP: "10.0.0.1", wantScheme: "https"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := echo.New()
			require.NoError(t, Configure(e, tt.value, "http_trustedProxies"))

			req := httptest.NewRequest(http.MethodGet, "/", nil)
			req.RemoteAddr = tt.remoteAddr
			req.Header.Set(echo.HeaderXForwardedFor, tt.xff)

			for _, xff := range tt.moreXFF {
				req.Header.Add(echo.HeaderXForwardedFor, xff)
			}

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

// TestConfigureOversizedXFFIsBounded: echo splits the whole X-Forwarded-For
// before the ban list or rate limiter runs, so a ~1 MiB value of any shape
// must cost what 512 bytes can (worst case ~23 KiB), not a full split.
func TestConfigureOversizedXFFIsBounded(t *testing.T) {
	longLine := []string{strings.Repeat("192.0.2.50,", 1<<20/11) + "198.51.100.7"}
	emptyLines := append(make([]string, 60000), "198.51.100.7")
	longLastEntry := []string{strings.Repeat(",", 1<<20) + strings.Repeat("1", maxXFFBytes+1)}
	// The first line and its separator total exactly maxXFFBytes.
	capThenLongLine := append([]string{strings.Repeat(" ", maxXFFBytes-2) + "1"}, longLine...)

	for name, value := range map[string]string{"default": "", "CIDRs": "10.0.0.0/8"} {
		for shape, tc := range map[string]struct {
			xffs   []string
			wantIP string
		}{
			"long line":       {longLine, "198.51.100.7"},
			"empty lines":     {emptyLines, "198.51.100.7"},
			"long last entry": {longLastEntry, "10.0.0.5"},
			"cap then long":   {capThenLongLine, "198.51.100.7"},
		} {
			t.Run(name+"/"+shape, func(t *testing.T) {
				e := echo.New()
				require.NoError(t, Configure(e, value, "http_trustedProxies"))

				req := httptest.NewRequest(http.MethodGet, "/", nil)
				req.RemoteAddr = "10.0.0.5:1234"
				req.Header[echo.HeaderXForwardedFor] = tc.xffs

				require.Equal(t, tc.wantIP, e.IPExtractor(req))
				require.Less(t, allocBytesPerCall(func() { _ = e.IPExtractor(req) }), uint64(64<<10))
			})
		}
	}
}

// allocBytesPerCall reports the mean heap bytes fn allocates per call.
func allocBytesPerCall(fn func()) uint64 {
	const calls = 10

	var before, after runtime.MemStats

	runtime.ReadMemStats(&before)

	for range calls {
		fn()
	}

	runtime.ReadMemStats(&after)

	return (after.TotalAlloc - before.TotalAlloc) / calls
}

// padXFF left-pads chain with spaces, which the extractor trims, to n bytes.
func padXFF(n int, chain string) string {
	return strings.Repeat(" ", n-len(chain)) + chain
}
