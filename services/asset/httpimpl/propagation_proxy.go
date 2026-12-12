package httpimpl

import (
	"fmt"
	"net/http"
	"net/http/httputil"
	"net/url"

	"github.com/labstack/echo/v4"
)

// ProxyPropagationTx creates an Echo handler that reverse-proxies transaction
// submissions to the propagation service. The backendPath parameter specifies
// the path on the propagation service to proxy to (e.g. "/tx" or "/txs").
// The target URL must be pre-validated by the caller.
//
// X-Forwarded-For carries one address, the client IP Asset itself resolved
// (the key its own ban list and rate limits use), replacing any incoming chain,
// so it is only as trustworthy as Asset's own trusted-proxy setting.
// Propagation keys on it when its http_trustedProxies trusts Asset's address
// (the default trusts private networks; a CIDR list also trusts loopback).
// When it does not, as with direct, every proxied request shares Asset's key.
func (h *HTTP) ProxyPropagationTx(target *url.URL, backendPath string) echo.HandlerFunc {
	proxy := &httputil.ReverseProxy{
		// Rewrite, unlike Director, drops the incoming X-Forwarded-* headers and
		// runs after hop-by-hop removal, so the value set here always arrives.
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.Out.URL.Scheme = target.Scheme
			pr.Out.URL.Host = target.Host
			pr.Out.URL.Path = backendPath
			pr.Out.URL.RawPath = ""
			pr.Out.URL.RawQuery = ""
			pr.Out.Host = target.Host
			pr.Out.Header.Set(echo.HeaderXForwardedFor, h.ClientIP(pr.In))
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			h.logger.Errorf("[Asset] propagation proxy error: %v", err)
			prometheusAssetHTTPProxyPropagationTx.WithLabelValues("ERROR", http.StatusText(http.StatusBadGateway)).Inc()
			w.WriteHeader(http.StatusBadGateway)
		},
	}

	return func(c echo.Context) error {
		proxy.ServeHTTP(c.Response(), c.Request())
		status := c.Response().Status
		statusStr := fmt.Sprintf("%d", status)
		if status >= 200 && status < 400 {
			prometheusAssetHTTPProxyPropagationTx.WithLabelValues("OK", statusStr).Inc()
		} else if status >= 400 {
			prometheusAssetHTTPProxyPropagationTx.WithLabelValues("ERROR", http.StatusText(status)).Inc()
		}
		return nil
	}
}
