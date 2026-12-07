// Package clientip decides which peers an Echo server trusts to report the
// client's address in forwarding headers.
//
// Without an Echo#IPExtractor, echo.Context.RealIP() falls back to the
// connection peer (echo v4.16.3 and later), so every client behind a load
// balancer shares one rate-limit and ban key. Before v4.16.3 it trusted
// X-Forwarded-For and X-Real-IP from any caller, so a client could pick its
// own key by sending a header. Configure gives every Teranode HTTP server one
// explicit trust rule instead.
package clientip

import (
	"fmt"
	"net"
	"strings"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/labstack/echo/v4"
)

// ModeDirect is the trusted-proxies value that ignores forwarding headers
// and uses the connection peer as the client.
const ModeDirect = "direct"

// Configure sets e.IPExtractor and e.SchemeExtractor from a trusted-proxies
// value:
//   - empty: trust X-Forwarded-For and X-Forwarded-Proto only from loopback,
//     link-local and private-network peers (echo's default trust ranges);
//   - "direct": ignore forwarding headers, the connection peer is the client;
//   - pipe-separated CIDRs: trust those ranges and loopback only.
//
// key names the setting the value came from, for the error message. A value
// that is neither empty, "direct" nor a list of valid CIDRs is an error: a typo
// must not widen or silently change the trust boundary.
func Configure(e *echo.Echo, value, key string) error {
	value = strings.TrimSpace(value)

	if value == "" {
		e.IPExtractor = echo.ExtractIPFromXFFHeader()
		e.SchemeExtractor = echo.ExtractSchemeFromHeaders()

		return nil
	}

	if strings.EqualFold(value, ModeDirect) {
		e.IPExtractor = echo.ExtractIPDirect()
		e.SchemeExtractor = echo.ExtractSchemeDirect()

		return nil
	}

	trustOpts, err := trustOptions(value, key)
	if err != nil {
		return err
	}

	e.IPExtractor = echo.ExtractIPFromXFFHeader(trustOpts...)
	// Since echo v4.16.0, Context.Scheme trusts X-Forwarded-Proto only from
	// peers its SchemeExtractor trusts, separately from IPExtractor. Give it
	// the same trust list, so a TLS-terminating proxy listed here still gets
	// wss:// from the dashboard's WebSocket config.
	e.SchemeExtractor = echo.ExtractSchemeFromHeaders(trustOpts...)

	return nil
}

// trustOptions parses a pipe-separated CIDR list into echo trust options.
//
// echo.TrustIPRange is additive: link-local and private networks stay trusted
// unless explicitly disabled, which would leave an explicit allowlist trusting
// every RFC1918 source. Loopback stays trusted: a loopback peer is same-host
// by definition and cannot be a remote attacker forging X-Forwarded-For, and
// dropping it would collapse RealIP to 127.0.0.1 for every request in a
// sidecar deployment.
func trustOptions(value, key string) ([]echo.TrustOption, error) {
	trustOpts := []echo.TrustOption{
		echo.TrustLinkLocal(false),
		echo.TrustPrivateNet(false),
	}

	var (
		parseErrors []string
		validCIDRs  int
	)

	for _, cidrStr := range strings.Split(value, "|") {
		cidrStr = strings.TrimSpace(cidrStr)
		if cidrStr == "" {
			continue
		}

		_, ipNet, err := net.ParseCIDR(cidrStr)
		if err != nil {
			parseErrors = append(parseErrors, fmt.Sprintf("%q (%v)", cidrStr, err))
			continue
		}

		trustOpts = append(trustOpts, echo.TrustIPRange(ipNet))
		validCIDRs++
	}

	if validCIDRs == 0 {
		return nil, errors.NewConfigurationError("%s is set but no valid CIDRs were parsed: %s", key, strings.Join(parseErrors, ", "))
	}

	if len(parseErrors) > 0 {
		// Some valid, some invalid: still fail. Mixed input is almost always
		// a typo and silently using only the valid subset masks it.
		return nil, errors.NewConfigurationError("%s contains invalid entries: %s", key, strings.Join(parseErrors, ", "))
	}

	return trustOpts, nil
}
