package util

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/urlutil"
	"github.com/ordishs/gocore"
)

// ssrfSafeDialer holds the connection settings used by the dialers built by
// NewSSRFSafeDialContext, which reject connections to unsafe IPs after DNS resolution.
// That closes the DNS-rebinding gap the static IP-literal check in ValidateURL cannot
// cover: a peer could pass http://internal.cluster.local/ whose hostname resolves to
// 169.254.169.254 (the cloud metadata endpoint) only at dial time.
var ssrfSafeDialer = &net.Dialer{
	Timeout:   30 * time.Second,
	KeepAlive: 30 * time.Second,
}

// ssrfLookupHost resolves a hostname to its IP addresses. It is a package var so tests can
// substitute a resolver that reproduces DNS-rebinding behaviour (e.g. returning a private
// address for a name that "looks" public).
var ssrfLookupHost = net.DefaultResolver.LookupHost

// SSRFDialPolicy reports why an IP resolved from a peer-supplied hostname is unsafe to
// connect to, or "" when it is safe. It is a parameter rather than a fixed rule so a caller
// can reuse the resolve-then-dial machinery below with its own address rules; callers
// fetching peer-supplied URLs should pass DefaultSSRFDialPolicy so every such path enforces
// one policy. Note that a policy stricter than the fetch path's is usually a mistake: it
// makes a peer unusable that block and subtree fetches would have talked to happily.
type SSRFDialPolicy func(net.IP) string

// NewSSRFSafeDialContext returns a DialContext that resolves the target hostname, rejects
// the dial if policy flags any resolved address, and otherwise connects to a validated IP.
// Install it as http.Transport.DialContext so every outgoing connection is checked,
// including connections made while following HTTP redirects.
//
// Critically, after validating the resolved addresses we dial those exact IPs rather than
// the hostname. Dialing by hostname would let net.Dialer perform a SECOND, independent DNS
// resolution at connect time — the classic DNS-rebinding TOCTOU bypass: a peer-controlled
// authoritative server with TTL=0 can return a public IP for our validation lookup and
// 169.254.169.254 / 127.0.0.1 for the dialer's lookup. Connecting to the already-validated
// IP closes that window. (The Transport still derives the TLS ServerName and Host header
// from the original URL, so dialing by IP does not break virtual hosting or HTTPS.)
//
// The returned dialer is a no-op passthrough when SSRF protection is disabled via
// SetSSRFProtection(false), which test daemons use to talk to localhost nodes.
func NewSSRFSafeDialContext(policy SSRFDialPolicy) func(ctx context.Context, network, addr string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		if !ssrfProtectionEnabled.Load() {
			return ssrfSafeDialer.DialContext(ctx, network, addr)
		}

		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, errors.NewInvalidArgumentError("SSRF dial check: cannot split host/port from %q: %v", addr, err)
		}

		ips, err := ssrfLookupHost(ctx, host)
		if err != nil {
			return nil, errors.NewServiceError("SSRF dial check: failed to resolve %q", host, err)
		}

		// Validate every resolved address first; reject outright if any is blocked so a
		// mixed public/private answer cannot smuggle an internal target through failover.
		validated := make([]net.IP, 0, len(ips))

		for _, ipStr := range ips {
			ip := net.ParseIP(ipStr)
			if ip == nil {
				continue
			}

			if reason := policy(ip); reason != "" {
				return nil, errors.NewInvalidArgumentError("SSRF dial check: resolved address %s for host %q is a %s", ipStr, host, reason)
			}

			validated = append(validated, ip)
		}

		if len(validated) == 0 {
			return nil, errors.NewServiceError("SSRF dial check: no usable addresses resolved for host %q", host)
		}

		// The policy judges this one answer. The guard compares it with earlier answers for
		// the same hostname, which is what stops a peer's DNS flipping a name from a public
		// address to a private one between two requests (issue 4843).
		if net.ParseIP(host) == nil {
			if reason := ssrfRebind.check(host, validated, time.Now()); reason != "" {
				return nil, errors.NewInvalidArgumentError("SSRF dial check: %s", reason)
			}
		}

		// Dial the validated IPs directly (no re-resolution), trying each to preserve
		// multi-A-record failover. Dialing by IP loses net.Dialer's dual-stack fast
		// fallback, so each attempt gets a slice of the remaining budget: without that, a
		// blackholed first address would consume the caller's whole deadline and a
		// reachable second address would never be tried. That matters most for short
		// budgets such as the p2p peer health probe.
		var lastErr error

		for i, ip := range validated {
			attemptCtx, cancelAttempt := dialAttemptContext(ctx, len(validated)-i)

			conn, dialErr := ssrfSafeDialer.DialContext(attemptCtx, network, net.JoinHostPort(ip.String(), port))

			cancelAttempt() // established connections are unaffected by cancelling the dial context

			if dialErr != nil {
				lastErr = dialErr
				continue
			}

			return conn, nil
		}

		return nil, lastErr
	}
}

// minDialAttemptBudget floors the per-address share of the deadline. An even split alone
// punishes well-behaved multi-address peers: under the 2s peer probe timeout, a hostname with
// four A records would give the first (usually working) address only 500ms, where a plain
// sequential dial would have let it use the whole remaining budget. The floor keeps the
// failover intent - a blackholed address cannot eat the entire deadline - without failing a
// reachable address that merely has an unremarkable RTT.
const minDialAttemptBudget = 500 * time.Millisecond

// dialAttemptContext bounds one dial attempt: each address gets its even share of the
// remaining deadline, floored at minDialAttemptBudget and never more than what remains. With
// no deadline set it returns the context unchanged.
func dialAttemptContext(ctx context.Context, remainingCandidates int) (context.Context, context.CancelFunc) {
	deadline, ok := ctx.Deadline()
	if !ok || remainingCandidates <= 1 {
		return context.WithCancel(ctx)
	}

	remaining := time.Until(deadline)
	if remaining <= 0 {
		return context.WithCancel(ctx)
	}

	budget := remaining / time.Duration(remainingCandidates)
	if budget < minDialAttemptBudget {
		budget = minDialAttemptBudget
	}

	if budget >= remaining {
		// The share (or the floor) covers everything left; no sub-deadline to impose.
		return context.WithCancel(ctx)
	}

	return context.WithTimeout(ctx, budget)
}

// DefaultSSRFDialPolicy is the dial policy applied to peer-supplied URLs by this package's
// shared client, returning the reason an address is unsafe or "" when it is safe. Services
// fetching peer-supplied URLs should reuse it so every such path enforces the same rules.
//
// It always blocks:
//   - link-local (169.254.0.0/16, fe80::/10), since the cloud metadata endpoint
//     169.254.169.254 lives here;
//   - loopback (127.0.0.0/8, ::1), since a peer should never make us dial our own
//     localhost admin/RPC services, and no legitimate peer advertises a loopback source;
//   - unspecified (0.0.0.0, ::) and the rest of 0.0.0.0/8, which net.IP's predicates do
//     not classify and which a peer's hostname could otherwise resolve to.
//
// Private-network ranges (RFC1918, IPv6 ULA fc00::/7 and shared address space
// 100.64.0.0/10) are blocked unless SetSSRFAllowPrivateNetworks(true), which the daemon
// sets from p2p_allow_private_ips. That matches the static check on announced DataHub
// URLs, so a hostname resolving to a private address is treated like a private IP literal.
// Before issue 4843 private ranges were always allowed here, and a peer-controlled hostname
// could steer a request carrying a chosen body into an internal service such as a Kafka
// admin API.
func DefaultSSRFDialPolicy(ip net.IP) string {
	switch {
	case ip.IsLoopback():
		return "loopback address"
	case ip.IsLinkLocalUnicast(), ip.IsLinkLocalMulticast():
		return "link-local address"
	case ip.IsUnspecified():
		return "unspecified address"
	case thisNetwork.Contains(ip):
		return "this-network address"
	default:
		return privateNetworkDialPolicy(ip)
	}
}

// privateNetworkDialPolicy is the part of DefaultSSRFDialPolicy that follows
// SetSSRFAllowPrivateNetworks.
func privateNetworkDialPolicy(ip net.IP) string {
	if !ssrfAllowPrivateNetworks.Load() && ssrfIsPrivateNetwork(ip) {
		return "private-network address (set p2p_allow_private_ips to allow)"
	}

	return ""
}

// ssrfAllowPrivateNetworks holds whether peer-supplied URLs may resolve to private-network
// addresses. The zero value refuses them, so a process that never configures it fails closed.
var ssrfAllowPrivateNetworks atomic.Bool

// SetSSRFAllowPrivateNetworks sets whether connections for peer-supplied URLs may go to
// private-network addresses (RFC1918, fc00::/7, 100.64.0.0/10). The daemon calls it at
// startup with p2p_allow_private_ips.
func SetSSRFAllowPrivateNetworks(allowed bool) {
	ssrfAllowPrivateNetworks.Store(allowed)
}

// SSRFAllowPrivateNetworks reports the value last set by SetSSRFAllowPrivateNetworks.
func SSRFAllowPrivateNetworks() bool {
	return ssrfAllowPrivateNetworks.Load()
}

// thisNetwork is RFC 1122's 0.0.0.0/8. Contains also matches the IPv4-mapped form.
var thisNetwork = &net.IPNet{IP: net.IPv4zero.To4(), Mask: net.CIDRMask(8, 32)}

// sharedAddressSpace is RFC 6598's 100.64.0.0/10. Carrier NAT and some Kubernetes pod
// networks (EKS custom networking among them) use it for internal addresses, which
// net.IP.IsPrivate does not cover.
var sharedAddressSpace = &net.IPNet{IP: net.IPv4(100, 64, 0, 0).To4(), Mask: net.CIDRMask(10, 32)}

func isPrivateNetworkIP(ip net.IP) bool {
	return ip.IsPrivate() || sharedAddressSpace.Contains(ip)
}

// ssrfIsPrivateNetwork classifies an address as private-network. It is a package var so
// tests can have a loopback address stand in for a private one.
var ssrfIsPrivateNetwork = isPrivateNetworkIP

const (
	// ssrfRebindWindow is how long a hostname that resolved to a public address is barred
	// from resolving to a private-network one. The attack needs the two answers seconds
	// apart; a legitimate move from public to private hosting is rare and can wait.
	ssrfRebindWindow = 10 * time.Minute

	// ssrfRebindMaxHosts bounds the guard's memory.
	ssrfRebindMaxHosts = 10_000
)

// ssrfRebind is the process-wide rebinding guard consulted by every SSRF-safe dialer.
var ssrfRebind = newRebindGuard(ssrfRebindWindow, ssrfRebindMaxHosts)

// rebindGuard catches a hostname whose DNS answer moves from public to private-network
// between connections. Each dial resolves and validates on its own, and when private
// networks are allowed a peer's DNS could answer with its public server for a GET and an
// internal service for the POST that follows (issue 4843). Pinning per fetch would not
// help: subtree validation can reuse a stored subtree and send the POST with no GET first.
//
// It deliberately does not pin a hostname to exact addresses, since legitimate peers move
// between public addresses (failover, CDNs). It also cannot catch a hostname whose first
// answer is already private; only refusing private networks does that.
type rebindGuard struct {
	mu          sync.Mutex
	window      time.Duration
	maxHosts    int
	publicUntil map[string]time.Time
}

func newRebindGuard(window time.Duration, maxHosts int) *rebindGuard {
	return &rebindGuard{
		window:      window,
		maxHosts:    maxHosts,
		publicUntil: make(map[string]time.Time),
	}
}

// check records host's validated answer and returns why it must be refused, or "".
func (g *rebindGuard) check(host string, ips []net.IP, now time.Time) string {
	var public, private bool

	for _, ip := range ips {
		if ssrfIsPrivateNetwork(ip) {
			private = true
		} else {
			public = true
		}
	}

	// A mixed answer lets the dialer's per-address failover reach the private address
	// once the public one refuses the connection.
	if public && private {
		return fmt.Sprintf("host %q resolved to both public and private-network addresses", host)
	}

	key := strings.ToLower(strings.TrimRight(host, "."))

	g.mu.Lock()
	defer g.mu.Unlock()

	if private {
		if until, ok := g.publicUntil[key]; ok && now.Before(until) {
			return fmt.Sprintf("host %q resolved to a public address within the last %s and now to private-network address %s", host, g.window, ips[0])
		}

		return ""
	}

	if _, ok := g.publicUntil[key]; !ok && len(g.publicUntil) >= g.maxHosts {
		g.evictLocked(now)
	}

	g.publicUntil[key] = now.Add(g.window)

	return ""
}

// evictLocked frees room for one entry: expired entries go first, then an arbitrary one.
func (g *rebindGuard) evictLocked(now time.Time) {
	for host, until := range g.publicUntil {
		if !now.Before(until) {
			delete(g.publicUntil, host)
		}
	}

	for host := range g.publicUntil {
		if len(g.publicUntil) < g.maxHosts {
			return
		}

		delete(g.publicUntil, host)
	}
}

// ssrfDialContext is the DialContext installed on httpClient, enforcing
// DefaultSSRFDialPolicy on every connection made for peer-supplied URLs.
var ssrfDialContext = NewSSRFSafeDialContext(DefaultSSRFDialPolicy)

// maxSSRFRedirects bounds redirect chains followed while fetching peer-supplied URLs.
const maxSSRFRedirects = 10

// ssrfCheckRedirect builds the CheckRedirect used for peer-supplied URLs: it refuses any
// redirect of a POST unconditionally, then - when SSRF protection is enabled - bounds the hop
// count and rejects a redirect target that leaves the origin, leaves http/https, carries
// credentials, or names a blocked IP literal. Targets naming a hostname are caught by the
// dialer instead, so this is a cheap pre-check that avoids attempting the connection at all.
//
// Both the shared httpClient and every client from NewSSRFSafeHTTPClient use this, so there is
// one redirect rule for the threat rather than two that can drift apart.
func ssrfCheckRedirect(policy SSRFDialPolicy) func(req *http.Request, via []*http.Request) error {
	return func(req *http.Request, via []*http.Request) error {
		if len(via) >= maxSSRFRedirects {
			return errors.NewInvalidArgumentError("stopped after %d redirects", maxSSRFRedirects)
		}

		// A POST body is built from peer-supplied data, so a redirect of a POST is always a peer
		// choosing a destination for bytes we assembled. A 301, 302 or 303 turns it into a GET
		// wherever the peer points; a 307 or 308 replays method and body verbatim. Neither is ever
		// wanted, so this refusal is not conditional on the SSRF toggle below - test topologies
		// disable that toggle to reach loopback, and must not thereby re-open this. Only POST
		// reaches here today; any other method that is not a plain read (PUT, PATCH, DELETE, ...)
		// is refused on the same grounds, so a future caller does not re-open it. An empty method
		// means GET to net/http.
		if len(via) > 0 && via[0] != nil && !isReadMethod(via[0].Method) {
			return errors.NewInvalidArgumentError("SSRF redirect check: refusing to follow a redirect of a %s", via[0].Method)
		}

		if !ssrfProtectionEnabled.Load() {
			return nil
		}

		if len(via) > 0 && via[0] != nil && via[0].URL != nil && !sameOriginOrUpgrade(via[0].URL, req.URL) {
			return errors.NewInvalidArgumentError("SSRF redirect check: redirect leaves the origin of the requested URL")
		}

		scheme := strings.ToLower(req.URL.Scheme)
		if scheme != "http" && scheme != "https" {
			return errors.NewInvalidArgumentError("SSRF redirect check: invalid scheme %q", scheme)
		}

		// Userinfo has no legitimate use here and can be used to confuse logging or
		// smuggle credentials; ValidateURL rejects it on the initial request too.
		if req.URL.User != nil {
			return errors.NewInvalidArgumentError("SSRF redirect check: target must not contain userinfo (credentials)")
		}

		if ip := net.ParseIP(req.URL.Hostname()); ip != nil {
			if reason := policy(ip); reason != "" {
				return errors.NewInvalidArgumentError("SSRF redirect check: target %s is a %s", ip.String(), reason)
			}
		}

		return nil
	}
}

// isReadMethod reports whether a request method only reads. net/http treats an empty method
// as GET.
func isReadMethod(method string) bool {
	return method == "" || method == http.MethodGet || method == http.MethodHead
}

// sameOriginOrUpgrade reports whether a redirect from one URL to another keeps the same
// origin (scheme, host and port), allowing only an http to https upgrade on the same host
// between the default ports. Teranode's asset service never redirects, so a cross-origin hop
// can only be a peer steering the request somewhere else.
func sameOriginOrUpgrade(from, to *url.URL) bool {
	canonicalHost := func(u *url.URL) string {
		return strings.ToLower(strings.TrimRight(u.Hostname(), "."))
	}

	effectivePort := func(u *url.URL, scheme string) string {
		if p := u.Port(); p != "" {
			return p
		}

		if scheme == "https" {
			return "443"
		}

		return "80"
	}

	if canonicalHost(from) != canonicalHost(to) {
		return false
	}

	fromScheme, toScheme := strings.ToLower(from.Scheme), strings.ToLower(to.Scheme)
	fromPort, toPort := effectivePort(from, fromScheme), effectivePort(to, toScheme)

	if fromScheme == toScheme {
		return fromPort == toPort
	}

	return fromScheme == "http" && toScheme == "https" && fromPort == "80" && toPort == "443"
}

// NewSSRFSafeHTTPClient returns an HTTP client for fetching peer-supplied URLs. Every
// connection it makes - including connections for redirect hops - is checked against
// policy after DNS resolution, and redirect targets are additionally rejected if they
// leave http/https or name a blocked IP literal.
//
// timeout bounds the whole request; pass 0 to rely on the request context instead.
//
// Caveat: the transport keeps http.DefaultTransport's ProxyFromEnvironment, matching the
// shared httpClient below. With HTTP_PROXY/HTTPS_PROXY set, connections are made to the
// proxy - so policy validates the proxy's address and the proxy fetches the peer-supplied
// target on our behalf, outside the reach of this check.
func NewSSRFSafeHTTPClient(timeout time.Duration, policy SSRFDialPolicy) *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DialContext = NewSSRFSafeDialContext(policy)

	return &http.Client{
		Timeout:       timeout,
		Transport:     transport,
		CheckRedirect: ssrfCheckRedirect(policy),
	}
}

var (
	// httpRequestTimeout defines the default HTTP request timeout in milliseconds
	// when no deadline is set on the context.
	httpRequestTimeout, _ = gocore.Config().GetInt("http_timeout", 60000)

	// httpStreamingTimeout defines the default HTTP streaming timeout in milliseconds
	// for operations that stream large responses. This is longer than httpRequestTimeout
	// to accommodate large block/subtree downloads during catchup.
	httpStreamingTimeout, _ = gocore.Config().GetInt("http_streaming_timeout", 300000) // 5 minutes default

	// httpClient is configured with connection pooling optimized for high-concurrency
	// operations like P2P catchup. Default MaxIdleConnsPerHost=2 is far too low for catchup
	// operations that can have 128+ concurrent requests per peer (16 workers * 8 subtree fetchers).
	//
	// The transport uses ssrfDialContext so that DNS-resolved private/loopback IPs are
	// rejected at dial time, closing the SSRF-via-hostname gap. CheckRedirect applies the
	// same policy to redirect targets - the identical check NewSSRFSafeHTTPClient installs -
	// so a peer-controlled server cannot bounce us to an internal address.
	httpClient = &http.Client{
		Transport: func() *http.Transport {
			t := http.DefaultTransport.(*http.Transport).Clone()
			t.MaxIdleConns = 1000       // Total idle connections across all hosts (default: 100)
			t.MaxIdleConnsPerHost = 100 // Per-host idle connections (default: 2)
			t.MaxConnsPerHost = 200     // Per-host total connections (default: 0/unlimited)
			t.DialContext = ssrfDialContext
			return t
		}(),
		CheckRedirect: ssrfCheckRedirect(DefaultSSRFDialPolicy),
	}
)

// localServiceHTTPClient reaches this node's own services at operator-configured
// addresses, which are routinely loopback (the default asset_httpAddress is localhost) or a
// private container address. It has no SSRF dial guard, so it must never be given a
// peer-supplied URL.
var localServiceHTTPClient = &http.Client{
	Transport: func() *http.Transport {
		t := http.DefaultTransport.(*http.Transport).Clone()
		t.MaxIdleConns = 100
		t.MaxIdleConnsPerHost = 100
		return t
	}(),
	// A redirect target is not necessarily loopback or TLS-protected, and this client's
	// requests can carry the legacy peer pool's internal token header. Don't follow: return
	// the redirect response as-is so the token never reaches whatever the target is.
	CheckRedirect: func(req *http.Request, via []*http.Request) error {
		return http.ErrUseLastResponse
	},
}

// DoLocalServiceHTTPRequestBodyReader streams a GET from one of this node's own services,
// such as the legacy service reading blocks from the local asset service. The URL must come
// from this node's settings, never from a peer: unlike DoHTTPRequestBodyReader it does not
// refuse loopback or private addresses. The default timeout matches DoHTTPRequestBodyReader.
//
// headers is optional (existing callers pass none) and, when given, is set on the outgoing
// request as-is - e.g. the legacy peer server's internal pool token header.
func DoLocalServiceHTTPRequestBodyReader(ctx context.Context, url string, headers ...map[string]string) (io.ReadCloser, error) {
	cancelFn := func() {
		// noop
	}

	if _, ok := ctx.Deadline(); !ok {
		ctx, cancelFn = context.WithTimeout(ctx, time.Duration(httpStreamingTimeout)*time.Millisecond)
	}

	bodyReaderCloser, cancelFn, err := executeHTTPRequestWithClient(ctx, cancelFn, localServiceHTTPClient, url, mergeHeaders(headers))
	if err != nil {
		cancelFn()
		return nil, err
	}

	return &readCloserWithCancel{
		ReadCloser: bodyReaderCloser,
		cancelFn:   cancelFn,
	}, nil
}

// DoLocalServiceHTTPRequestBodyReaderWithRetry behaves like DoLocalServiceHTTPRequestBodyReader
// but retries HTTP 429 and 503 exactly as DoHTTPRequestBodyReaderWithRetry does: same backoff,
// same Retry-After handling, and the final error keeps the class of the last rejection. The
// legacy peer server uses it to read blocks from this node's own asset service, whose rate
// limiter may answer 429; returning that 429 would leave the SV peer's getdata unanswered.
func DoLocalServiceHTTPRequestBodyReaderWithRetry(ctx context.Context, url string, headers ...map[string]string) (io.ReadCloser, error) {
	return doLocalServiceHTTPRequestBodyReaderWithRetry(ctx, url, defaultRetryConfig, headers...)
}

func doLocalServiceHTTPRequestBodyReaderWithRetry(ctx context.Context, url string, cfg retryConfig, headers ...map[string]string) (io.ReadCloser, error) {
	reqHeaders := mergeHeaders(headers)

	return retryRejections(ctx, url, cfg, func(ctx context.Context) (io.ReadCloser, time.Duration, int, error) {
		return doRequestWithRetryAfter(ctx, httpStreamingTimeout, localServiceHTTPClient, url, reqHeaders)
	})
}

// mergeHeaders merges every map passed into one; a later map wins on a duplicate key. It
// returns nil when there is no header at all.
func mergeHeaders(headers []map[string]string) map[string]string {
	var merged map[string]string

	for _, h := range headers {
		for k, v := range h {
			if merged == nil {
				merged = make(map[string]string, len(h))
			}

			merged[k] = v
		}
	}

	return merged
}

// HTTPClient returns the shared HTTP client for use with httpmock.ActivateNonDefault() in tests.
func HTTPClient() *http.Client {
	return httpClient
}

// DoHTTPRequest performs an HTTP GET or POST request and returns the response body as bytes.
// Uses GET by default, switches to POST if requestBody is provided.
// Automatically handles timeouts and validates response status codes.
//
// Deprecated: this reads the whole body with io.ReadAll and applies no cap, so a peer-controlled
// response of unbounded size is read into memory in full (bitcoin-sv/teranode#4742). It has no
// production callers left. Use DoHTTPRequestBounded for a caller-known size, or
// DoHTTPRequestBodyReader to stream and bound the parse itself.
func DoHTTPRequest(ctx context.Context, url string, requestBody ...[]byte) ([]byte, error) {
	bodyReaderCloser, cancelFn, err := doHTTPRequest(ctx, url, requestBody...)
	defer cancelFn()

	if err != nil {
		return nil, err
	}

	defer func() {
		if closeErr := bodyReaderCloser.Close(); closeErr != nil {
			// Log the error but don't override the main return value
		}
	}()

	// Read body with context deadline support
	// Create a channel to handle the read operation
	done := make(chan struct{})
	var blockBytes []byte
	var readErr error

	go func() {
		blockBytes, readErr = io.ReadAll(bodyReaderCloser)
		close(done)
	}()

	// Wait for either read completion or context timeout
	select {
	case <-ctx.Done():
		return nil, errors.NewNetworkTimeoutError("http request [%s] timed out while reading body", urlutil.RedactString(url))
	case <-done:
		if readErr != nil {
			return nil, errors.NewServiceError("http request [%s] failed to read body", urlutil.RedactString(url), readErr)
		}
		return blockBytes, nil
	}
}

// DoHTTPRequestBounded behaves like DoHTTPRequest but caps the response body at maxBytes.
//
// Why a separate function: DoHTTPRequest uses io.ReadAll on a peer-supplied response, so a
// hostile peer can stream arbitrary bytes within the request timeout and force the node to
// allocate gigabytes. Callers that fetch peer-controlled data (subtree fetches, etc.) must
// bound the allocation. We read up to maxBytes+1 bytes via io.LimitReader; if the result is
// longer than maxBytes the body was over the cap and we return ErrExternal without retaining
// the bytes for the caller.
func DoHTTPRequestBounded(ctx context.Context, url string, maxBytes int64, requestBody ...[]byte) ([]byte, error) {
	bodyReaderCloser, cancelFn, err := doHTTPRequest(ctx, url, requestBody...)
	defer cancelFn()

	if err != nil {
		return nil, err
	}

	defer func() {
		if closeErr := bodyReaderCloser.Close(); closeErr != nil {
			// Log the error but don't override the main return value
		}
	}()

	return readBodyBounded(ctx, url, bodyReaderCloser, maxBytes)
}

// readBodyBounded reads at most maxBytes from body, failing with ErrExternal when the body is
// longer. Shared by DoHTTPRequestBounded and DoHTTPRequestBoundedWithRetry so the two keep one
// bound.
func readBodyBounded(ctx context.Context, url string, body io.Reader, maxBytes int64) ([]byte, error) {
	bounded := io.LimitReader(body, maxBytes+1)

	done := make(chan struct{})
	var blockBytes []byte
	var readErr error

	go func() {
		blockBytes, readErr = io.ReadAll(bounded)
		close(done)
	}()

	select {
	case <-ctx.Done():
		return nil, errors.NewNetworkTimeoutError("http request [%s] timed out while reading body", urlutil.RedactString(url))
	case <-done:
		if readErr != nil {
			return nil, errors.NewServiceError("http request [%s] failed to read body", urlutil.RedactString(url), readErr)
		}

		if int64(len(blockBytes)) > maxBytes {
			return nil, errors.NewExternalError("http request [%s] response body exceeds %d bytes", urlutil.RedactString(url), maxBytes)
		}

		return blockBytes, nil
	}
}

// readCloserWithCancel wraps an io.ReadCloser and calls a cancel function when closed.
type readCloserWithCancel struct {
	io.ReadCloser
	cancelFn context.CancelFunc
}

func (r *readCloserWithCancel) Close() error {
	defer r.cancelFn()
	return r.ReadCloser.Close()
}

// DoHTTPRequestBodyReader performs an HTTP request and returns the response body as a ReadCloser.
// This is more memory-efficient for large responses as it streams the data.
// Caller is responsible for closing the returned ReadCloser.
// Applies a default timeout of 5 minutes (configurable via http_streaming_timeout) when no
// deadline is set on the context. This timeout is longer than the standard HTTP timeout
// to accommodate large file downloads during operations like P2P catchup.
func DoHTTPRequestBodyReader(ctx context.Context, url string, requestBody ...[]byte) (io.ReadCloser, error) {
	bodyReaderCloser, cancelFn, err := doHTTPRequestForStreaming(ctx, url, requestBody...)
	if err != nil {
		cancelFn()
		return nil, err
	}

	return &readCloserWithCancel{
		ReadCloser: bodyReaderCloser,
		cancelFn:   cancelFn,
	}, nil
}

// trustedHTTPClient is for URLs the OPERATOR configured, never a peer: today the node's
// own asset service (asset_httpAddress), which svp2p and legacy read blocks from to
// serve getdata. Its default is http://localhost, and the SSRF dial policy on httpClient
// exists to stop a PEER steering us at loopback — applying it here made every
// single-process node unable to serve a block. This client keeps the same pool sizing
// and redirect bound but dials without the address policy. ValidateURL still runs in
// executeHTTPRequestWith, so the scheme check is unchanged.
var trustedHTTPClient = &http.Client{
	Transport: func() *http.Transport {
		t := http.DefaultTransport.(*http.Transport).Clone()
		t.MaxIdleConns = 1000
		t.MaxIdleConnsPerHost = 100
		t.MaxConnsPerHost = 200
		return t
	}(),
	CheckRedirect: func(_ *http.Request, via []*http.Request) error {
		if len(via) >= maxSSRFRedirects {
			return errors.NewServiceError("stopped after %d redirects", maxSSRFRedirects)
		}

		return nil
	},
}

// DoTrustedHTTPRequestBodyReader is DoHTTPRequestBodyReader for an operator-configured
// URL (see trustedHTTPClient). Do NOT pass a URL that a peer had any hand in building.
func DoTrustedHTTPRequestBodyReader(ctx context.Context, url string, requestBody ...[]byte) (io.ReadCloser, error) {
	cancelFn := func() {
		// noop
	}

	if _, ok := ctx.Deadline(); !ok {
		ctx, cancelFn = context.WithTimeout(ctx, time.Duration(httpStreamingTimeout)*time.Millisecond)
	}

	bodyReaderCloser, cancelFn, err := executeHTTPRequestWith(trustedHTTPClient, ctx, cancelFn, url, requestBody...)
	if err != nil {
		cancelFn()
		return nil, err
	}

	return &readCloserWithCancel{
		ReadCloser: bodyReaderCloser,
		cancelFn:   cancelFn,
	}, nil
}

func doHTTPRequest(ctx context.Context, url string, requestBody ...[]byte) (io.ReadCloser, context.CancelFunc, error) {
	cancelFn := func() {
		// noop
	}

	if _, ok := ctx.Deadline(); !ok {
		ctx, cancelFn = context.WithTimeout(ctx, time.Duration(httpRequestTimeout)*time.Millisecond)
	}

	return executeHTTPRequest(ctx, cancelFn, url, requestBody...)
}

// doHTTPRequestForStreaming performs an HTTP request with a longer timeout suitable for streaming.
// Applies httpStreamingTimeout (default 5 minutes) when no deadline exists on the context.
func doHTTPRequestForStreaming(ctx context.Context, url string, requestBody ...[]byte) (io.ReadCloser, context.CancelFunc, error) {
	cancelFn := func() {
		// noop
	}

	if _, ok := ctx.Deadline(); !ok {
		ctx, cancelFn = context.WithTimeout(ctx, time.Duration(httpStreamingTimeout)*time.Millisecond)
	}

	return executeHTTPRequest(ctx, cancelFn, url, requestBody...)
}

// ssrfProtectionEnabled controls whether SSRF validation is active.
// Tests may call SetSSRFProtection(false) to allow requests to localhost test servers.
// It is an atomic.Bool because SetSSRFProtection can be toggled while requests are in
// flight (notably under `go test -race`), and the dial/validate paths read it concurrently.
var ssrfProtectionEnabled = func() *atomic.Bool {
	b := &atomic.Bool{}
	b.Store(true)
	return b
}()

// SetSSRFProtection enables or disables SSRF URL validation.
// This is intended for use in tests that make HTTP requests to localhost test servers.
func SetSSRFProtection(enabled bool) {
	ssrfProtectionEnabled.Store(enabled)
}

// SSRFProtectionEnabled reports whether SSRF URL validation is currently active.
// Tests that disable it should restore this value rather than assuming the
// default, so a nested or subsequent test cannot be silently left unprotected —
// or protected when its caller had deliberately turned it off.
func SSRFProtectionEnabled() bool {
	return ssrfProtectionEnabled.Load()
}

// ValidateURL checks that the given URL is safe to request, rejecting non-HTTP schemes
// and URLs containing link-local IP addresses to prevent SSRF attacks against cloud
// metadata endpoints (e.g. AWS 169.254.169.254).
// Private RFC1918 ranges (10.x, 172.16-31.x, 192.168.x) and loopback are intentionally
// allowed because teranode peers legitimately communicate over private networks.
// DNS resolution is not performed - only IP literals in the hostname are checked.
func ValidateURL(rawURL string) error {
	if !ssrfProtectionEnabled.Load() {
		return nil
	}

	parsed, err := url.Parse(rawURL)
	if err != nil {
		// url.Parse embeds the string it was given verbatim in its error, so
		// the reason is unwrapped from it rather than wrapped whole. No
		// credential reaches here today (callers pass peer base URLs, and the
		// userinfo check below rejects the rest), but this is the one message
		// in this file still shaped like the leak the file was swept for.
		//
		// The "%s" is dropped for the reason in the 503 message above:
		// errors.New* takes the trailing error as the wrapped error, leaving no
		// parameters, so fmt.Errorf never runs and the verb survives.
		return errors.NewInvalidArgumentError("invalid URL", urlutil.ParseErrorReason(err))
	}

	scheme := strings.ToLower(parsed.Scheme)

	// Only validate http/https URLs. Non-HTTP strings (e.g. "legacy" sentinel
	// values used internally as baseURL placeholders) are allowed through since
	// they will fail naturally at the HTTP client level if actually requested.
	if scheme != "http" && scheme != "https" {
		return nil
	}

	// Reject credentials embedded in the URL (e.g. http://user:pass@host/). Userinfo
	// has no legitimate use here and can be used to bypass auth or confuse logging.
	if parsed.User != nil {
		return errors.NewInvalidArgumentError("URL must not contain userinfo (credentials)")
	}

	hostname := parsed.Hostname()
	if hostname == "" {
		return errors.NewInvalidArgumentError("URL has no hostname")
	}

	// Check IP literals directly. DNS-resolved addresses are validated later by
	// ssrfDialContext at connection time.
	if ip := net.ParseIP(hostname); ip != nil {
		if isBlockedIP(ip) {
			return errors.NewInvalidArgumentError("URL contains blocked IP address %s", ip.String())
		}
	}

	return nil
}

// isBlockedIP returns true if the IP is in a link-local or unspecified range.
// These are blocked because link-local addresses (169.254.x.x) include cloud
// metadata endpoints (e.g. AWS 169.254.169.254) which are the primary SSRF target.
// Loopback and private RFC1918 ranges are allowed since peers communicate over
// private networks in real deployments.
func isBlockedIP(ip net.IP) bool {
	if ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsUnspecified() {
		return true
	}

	// Block IPv6 link-local equivalent
	linkLocal6 := []string{"fe80::/10"}
	for _, r := range linkLocal6 {
		_, cidr, err := net.ParseCIDR(r)
		if err != nil {
			continue
		}
		if cidr.Contains(ip) {
			return true
		}
	}

	return false
}

// executeHTTPRequest performs the actual HTTP request with the given context, through the
// SSRF-guarded client used for peer-supplied URLs.
func executeHTTPRequest(ctx context.Context, cancelFn context.CancelFunc, rawURL string, requestBody ...[]byte) (io.ReadCloser, context.CancelFunc, error) {
	return executeHTTPRequestWith(httpClient, ctx, cancelFn, rawURL, requestBody...)
}

// executeHTTPRequestWith is executeHTTPRequest with the client chosen by the caller: the
// peer-facing httpClient, or trustedHTTPClient for operator-configured addresses.
func executeHTTPRequestWith(client *http.Client, ctx context.Context, cancelFn context.CancelFunc, rawURL string, requestBody ...[]byte) (io.ReadCloser, context.CancelFunc, error) {
	if err := ValidateURL(rawURL); err != nil {
		return nil, cancelFn, err
	}

	return executeHTTPRequestWithClient(ctx, cancelFn, client, rawURL, nil, requestBody...)
}

// buildOutboundRequest constructs the http.Request shared by every path that talks to a
// peer over HTTP: a GET by default, or a POST with an octet-stream body when requestBody
// is supplied, signed by the configured request signer. Content-Type is
// application/octet-stream because every internal POST that goes through this helper
// sends raw bytes (e.g. /api/v1/subtree/{hash}/txs streams packed 32-byte tx hashes).
// Tagging it as application/json caused a WAF in front of asset (ModSecurity) to run the
// JSON body parser, fail on the binary payload, and reject the request with HTTP 400 —
// degrading peer catchup reputation across the network.
//
// Kept as one function so the retry path (doHTTPRequestWithRetryAfter) cannot
// drift from the plain path (executeHTTPRequestWithClient) on content-type or signing, the
// way it once did: the retry path used to build its own request and sent unsigned
// application/json bodies, undoing both the WAF fix and peer-request signing on every
// retried attempt.
//
// headers, when non-nil, are set after Content-Type (so a caller can override it) and
// before signing (so a signer that covers headers sees them).
func buildOutboundRequest(ctx context.Context, rawURL string, headers map[string]string, requestBody ...[]byte) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		// A URL that will not parse comes back as a *url.Error that quotes rawURL
		// whole, password included. DoLocalServiceHTTPRequestBodyReader reaches
		// here without ValidateURL in front of it, so this is the only place that
		// path can strip it. Any other failure (a nil ctx) quotes no URL.
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			return nil, errors.NewServiceError("failed to create http request", urlutil.ParseErrorReason(urlErr))
		}

		return nil, errors.NewServiceError("failed to create http request", err)
	}

	if len(requestBody) > 0 && requestBody[0] != nil {
		body := requestBody[0]
		req.Body = io.NopCloser(bytes.NewReader(body))
		// GetBody lets net/http resend the body on a fresh connection when an HTTP/2 stream is
		// refused or its connection goes away, or when a reused HTTP/1.1 connection fails before
		// anything was written - failures a caller would otherwise charge to the peer. It would
		// equally let net/http replay the body across a 307 or 308, which ssrfCheckRedirect refuses
		// for every request that is not a plain read, unconditionally; httpClient is the only client
		// that reaches here with a body. It is set here, where the body is built, and not by the
		// signer: signing must not change what the client does with the request.
		req.GetBody = func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(body)), nil
		}
		req.Method = http.MethodPost
		req.Header.Set("Content-Type", "application/octet-stream")
	}

	for k, v := range headers {
		req.Header.Set(k, v)
	}

	// Sign the request if a signer is configured (silently skip on error)
	if signer := loadHTTPRequestSigner(); signer != nil {
		_ = signer.SignRequest(req)
	}

	return req, nil
}

// waitOutRetrySecond blocks until the wall clock has moved past prevSecond, if it hasn't
// already. Ed25519 signing is deterministic and the signed timestamp (X-Peer-Timestamp)
// has one-second resolution, so retrying a signed request within the same Unix second it
// was last signed in produces a byte-identical signature. The receiver's replay cache
// rejects that as a replay and drops the peer to the unverified tier, on exactly the
// retries meant to recover from a transient rejection. prevSecond < 0 (no previous
// attempt yet) is a no-op. Only called for signed requests on the retry path; the plain
// (non-retry) path and unsigned requests are unaffected.
func waitOutRetrySecond(ctx context.Context, prevSecond int64) error {
	// Wait while the clock is not past the previous attempt's second: the same
	// second, or an earlier one after a small backwards step, could reproduce a
	// signature the receiver has already seen.
	if prevSecond < 0 || time.Now().Unix() > prevSecond {
		return nil
	}

	untilNextSecond := time.Until(time.Unix(prevSecond+1, 0))
	if untilNextSecond <= 0 {
		return nil
	}

	// A large backwards step lands in a second not signed recently, so there is
	// nothing to replay; don't sleep it out.
	if untilNextSecond > maxRetrySecondWait {
		return nil
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(untilNextSecond):
		return nil
	}
}

// maxRetrySecondWait bounds waitOutRetrySecond. A retry only needs to reach the
// next second; anything longer means the clock stepped back far enough that the
// signed timestamp can't collide with one sent in the replay window.
const maxRetrySecondWait = 2 * time.Second

// executeHTTPRequestWithClient performs the request through client, which decides what
// addresses may be reached.
func executeHTTPRequestWithClient(ctx context.Context, cancelFn context.CancelFunc, client *http.Client, rawURL string, headers map[string]string, requestBody ...[]byte) (io.ReadCloser, context.CancelFunc, error) {
	req, err := buildOutboundRequest(ctx, rawURL, headers, requestBody...)
	if err != nil {
		return nil, cancelFn, err
	}

	var resp *http.Response
	resp, err = client.Do(req)
	if err != nil {
		return nil, cancelFn, errors.NewServiceError("failed to do http request", err)
	}

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return nil, cancelFn, buildHTTPError(resp, rawURL)
	}

	ct := strings.ToLower(resp.Header.Get("content-type"))
	isHTML := strings.HasPrefix(ct, "text/html")
	if isHTML {
		// The body is never returned on this path, so it has to be closed here or the
		// connection leaks outright — which defeats the point of draining error bodies
		// a few lines up. A 2xx with an unexpected content type is worth draining for
		// reuse rather than tearing down, so the same bounded helper applies.
		drainAndCloseErrorBody(resp.Body)

		return nil, cancelFn, errors.NewServiceError("http request [%s] returned HTML - assume bad URL", urlutil.RedactString(rawURL))
	}

	return resp.Body, cancelFn, nil
}

// maxHTTPErrorBodyDrainBytes bounds how much of a non-2xx response body is drained,
// purely so the connection can go back into http.Transport's idle pool. None of it is
// retained: see buildHTTPError for why the body never reaches the error.
//
// The trade-off is deliberate. A body must be read to EOF for the connection to be
// reusable, so closing without reading turns every error response into a fresh
// TCP (+TLS) handshake — on the high-rate failure path, which is exactly when
// handshakes hurt most. An unbounded io.Copy(io.Discard, ...) would restore reuse but
// let a hostile peer answer with an error status and stream forever, defeating the
// cap on DoHTTPRequestBounded. So the drain is itself bounded. A body that fits is
// drained and its connection reused; anything larger is abandoned and Close tears the
// connection down, which is the correct outcome for a peer that streams unboundedly
// on an error status.
const maxHTTPErrorBodyDrainBytes = 64 * 1024

// maxHTTPErrorBodyDrainWait bounds how long the CALLER waits for the drain before
// abandoning it to the background.
//
// It exists because the drain's two requirements pull in opposite directions:
//
//   - Connection reuse needs the body read to EOF and CLOSED *before the caller
//     returns*. Every caller of buildHTTPError cancels its request context immediately
//     afterwards — DoHTTPRequest defers cancelFn, doHTTPRequestWithRetryAfter
//     calls it outright — and response-body reads honour that context. So a drain that
//     has not finished by then is killed and the connection is discarded: a purely
//     asynchronous drain delivers no reuse at all, which is the entire point of
//     draining.
//   - A peer that dribbles must not hold the caller. Body reads are otherwise bounded
//     only by the request context, up to the 5-minute streaming timeout, compounded by
//     up to six 503 retries.
//
// So the drain is synchronous up to this budget and abandoned past it. A peer whose
// body is already buffered — the common case for a verbose error page — drains in
// microseconds and its connection is reused; a dribbler costs the caller this much and
// no more.
//
// Across a retry ladder that budget multiplies: DoHTTPRequestBodyReaderWithRetry makes
// up to defaultRetryConfig.maxAttempts attempts, so its worst case is
// maxAttempts x this budget — 6 x 250ms = 1.5s — reached only against a peer that
// dribbles its error body on every one of the six attempts. Set that against the
// ~7.75s or more of exponential backoff the same ladder already spends between those
// attempts (250ms doubling, capped at 5s, jittered upwards), and the added share is bounded enough that the
// budget is deliberately not shortened: cutting it would trade away the connection
// reuse the synchronous drain exists to buy.
const maxHTTPErrorBodyDrainWait = 250 * time.Millisecond

// drainAndCloseErrorBody drains an error body and closes it so the connection can
// return to http.Transport's idle pool, while bounding what that costs the caller.
//
// Bounded three ways: in BYTES by maxHTTPErrorBodyDrainBytes, against a peer that
// streams forever; in the CALLER'S TIME by maxHTTPErrorBodyDrainWait; and, once
// abandoned, by the request context its caller is about to cancel anyway.
//
// The goroutine takes sole ownership of the body and closes it exactly once, whether it
// finished or was abandoned — callers must not touch the body afterwards.
func drainAndCloseErrorBody(body io.ReadCloser) {
	if body == nil {
		return
	}

	done := make(chan struct{})

	go func() {
		defer close(done)

		drainErrorBody(body)
	}()

	timer := time.NewTimer(maxHTTPErrorBodyDrainWait)
	defer timer.Stop()

	select {
	case <-done:
		// Drained and closed before the caller returns, so the connection is reusable.
	case <-timer.C:
		// Abandoned. The goroutine keeps sole ownership and closes the body when it
		// stops, at the byte cap or when the request context dies.
	}
}

// drainErrorBody is the byte-bounded drain-then-close that drainAndCloseErrorBody waits
// on. Split out so the byte bound and the close can be asserted directly, without a
// test having to race a goroutine.
func drainErrorBody(body io.ReadCloser) {
	_, _ = io.Copy(io.Discard, io.LimitReader(body, maxHTTPErrorBodyDrainBytes))
	_ = body.Close()
}

// buildHTTPError constructs an appropriate error from a non-OK HTTP response.
//
// The error type is chosen to let callers branch with errors.Is:
//   - 404 → ErrNotFound
//   - 429 → ErrServiceRateLimited (retryable; see DoHTTPRequestBodyReaderWithRetry)
//   - 503 → ErrServiceUnavailable (typically retryable; see DoHTTPRequestBodyReaderWithRetry)
//   - other → generic ServiceError
//
// 429 gets its own code rather than sharing ErrServiceUnavailable: that sentinel is
// in errors.IsTransientLocalError, which legacy block sync reads as "a fault in this
// node's own stack, so keep the delivering peer". A remote rate limit is neither a
// local fault nor a peer fault, and must not perturb those decisions.
//
// The error carries only the status code and the redacted URL, never any of the body.
// The URL is chosen by the peer, so the body is whatever answers there: with a redirect
// or a DataHub URL aimed at an internal service, that is a response from inside this
// node's network. The error is logged, stored in the peer registry as LastCatchupError
// and served by the Asset /peers endpoint, so an echoed body would hand that response
// to an unauthenticated caller (bitcoin-sv/teranode#4855). The status code is enough
// for every caller's decisions, which branch on the error type above.
//
// The body is drained and closed by drainAndCloseErrorBody, bounded in bytes and in
// how long it may hold this function, so the connection can be reused without a
// dribbling peer stalling the caller.
func buildHTTPError(resp *http.Response, rawURL string) error {
	errFn := errors.NewServiceError
	switch resp.StatusCode {
	case http.StatusNotFound:
		errFn = errors.NewNotFoundError
	case http.StatusServiceUnavailable:
		errFn = errors.NewServiceUnavailableError
	case http.StatusTooManyRequests:
		errFn = errors.NewServiceRateLimitedError
	}

	drainAndCloseErrorBody(resp.Body)

	return errFn("http request [%s] returned status code [%d]", urlutil.RedactString(rawURL), resp.StatusCode)
}

// parseRetryAfter parses an HTTP Retry-After header value into a duration.
// Per RFC 7231 the value is either delta-seconds (a non-negative integer) or an
// HTTP-date; we only accept the delta-seconds form (the asset server emits it that
// way) and treat HTTP-date as "no retry hint". Explicit integer parsing avoids
// time.ParseDuration's quirky acceptance of fractional/signed/unit-suffixed inputs
// like "-5s", "0.5s" or "1m".
// Returns 0 if the header is absent, non-numeric, or non-positive.
func parseRetryAfter(h string) time.Duration {
	if h == "" {
		return 0
	}
	secs, err := strconv.Atoi(h)
	if err != nil || secs <= 0 {
		return 0
	}
	return time.Duration(secs) * time.Second
}

// retryConfig parameterizes DoHTTPRequestBodyReaderWithRetry. Exposed at package level so
// tests can shrink delays without using the production constants.
type retryConfig struct {
	maxAttempts  int
	initialDelay time.Duration
	maxDelay     time.Duration
}

var defaultRetryConfig = retryConfig{
	maxAttempts:  6,
	initialDelay: 250 * time.Millisecond,
	maxDelay:     5 * time.Second,
}

// DoHTTPRequestBodyReaderWithRetry behaves like DoHTTPRequestBodyReader but retries on
// HTTP 503 (Service Unavailable) and HTTP 429 (Too Many Requests) with exponential
// backoff. Used for endpoints where the server signals admission-control rejection
// (e.g. asset /subtree_data, or the tiered rate limiter in front of the asset service)
// and the right behavior is to back off and retry rather than fail the caller.
//
// Behavior:
//   - Retries only on errors satisfying errors.Is(err, errors.ErrServiceUnavailable) or
//     errors.Is(err, errors.ErrServiceRateLimited).
//   - Other errors (404, 500, network errors) are returned immediately — they are not
//     transient admission rejections.
//   - Backoff is exponential starting at 250ms, doubling, capped at 5s. Up to 6 attempts,
//     so a server that never relents and never sends Retry-After costs ~7.75s of backoff,
//     plus jitter, before the final error.
//   - Honors the server's Retry-After header on each rejection, replacing that attempt's
//     ladder delay outright when the header value is <= maxDelay; a larger value is
//     ignored and the ladder delay is used instead. Retry-After is not a ceiling on top
//     of the ladder — a compliant peer sending Retry-After: 5 on every rejection costs
//     5 x 5s = 25s, well above the Retry-After-free worst case above.
//   - Every wait is jittered upwards by up to half, so requests rejected together do not
//     retry together. The worst cases above grow by up to that half.
//   - With a ctx deadline, the ladder spends at most half of the time left when it starts,
//     leaving the rest for the response that is finally served; past that it stops early
//     with the last rejection.
//   - ctx cancellation aborts the retry loop and returns the parent ctx error. A deadline
//     that runs out after a rejection returns that rejection instead, so the failure stays
//     a rejection rather than reading as a local context error.
//   - The final error keeps the classification of the last rejection, so a caller can
//     still tell a rate limit apart from an unavailable server after the ladder runs out.
//
// Each attempt is a new request built the same way as the plain path: a GET, or a POST
// with application/octet-stream when requestBody is passed, signed when a signer is
// installed. A POST body is re-sent on every attempt, so only use this for requests
// that are idempotent.
func DoHTTPRequestBodyReaderWithRetry(ctx context.Context, url string, requestBody ...[]byte) (io.ReadCloser, error) {
	return doHTTPRequestBodyReaderWithRetry(ctx, url, defaultRetryConfig, requestBody...)
}

func doHTTPRequestBodyReaderWithRetry(ctx context.Context, url string, cfg retryConfig, requestBody ...[]byte) (io.ReadCloser, error) {
	return doHTTPRequestWithRetry(ctx, url, cfg, httpStreamingTimeout, requestBody...)
}

// DoHTTPRequestBoundedWithRetry behaves like DoHTTPRequestBounded but retries HTTP 503 and
// HTTP 429 exactly as DoHTTPRequestBodyReaderWithRetry does: same backoff, same Retry-After
// handling, same request construction, and the final error keeps the class of the last
// rejection. Each attempt without a caller deadline gets the plain request timeout, as
// DoHTTPRequestBounded does. The body of the response that is finally served is capped at
// maxBytes; an over-cap body fails with ErrExternal and is not retried.
func DoHTTPRequestBoundedWithRetry(ctx context.Context, url string, maxBytes int64, requestBody ...[]byte) ([]byte, error) {
	return doHTTPRequestBoundedWithRetry(ctx, url, maxBytes, defaultRetryConfig, requestBody...)
}

func doHTTPRequestBoundedWithRetry(ctx context.Context, url string, maxBytes int64, cfg retryConfig, requestBody ...[]byte) ([]byte, error) {
	body, err := doHTTPRequestWithRetry(ctx, url, cfg, httpRequestTimeout, requestBody...)
	if err != nil {
		return nil, err
	}

	defer func() {
		_ = body.Close()
	}()

	return readBodyBounded(ctx, url, body, maxBytes)
}

// doHTTPRequestWithRetry runs the retry loop for the two peer-fetch retrying helpers. timeoutMs
// is the per-attempt timeout applied when ctx carries no deadline.
func doHTTPRequestWithRetry(ctx context.Context, url string, cfg retryConfig, timeoutMs int, requestBody ...[]byte) (io.ReadCloser, error) {
	return retryRejections(ctx, url, cfg, func(ctx context.Context) (io.ReadCloser, time.Duration, int, error) {
		return doHTTPRequestWithRetryAfter(ctx, timeoutMs, url, requestBody...)
	})
}

// retryAttempt performs one request of the retry loop and returns what
// doHTTPRequestWithRetryAfter returns: the body, the Retry-After hint, the response status (0
// when no response was received) and the error.
type retryAttempt func(ctx context.Context) (io.ReadCloser, time.Duration, int, error)

// retryRejections is the retry loop behind every retrying helper: it runs attempt until it
// succeeds, fails with something other than a 429 or 503, or the ladder in cfg runs out. url is
// only used to describe the final error.
func retryRejections(ctx context.Context, url string, cfg retryConfig, attempt retryAttempt) (io.ReadCloser, error) {
	delay := cfg.initialDelay
	var lastErr error
	lastAttemptSecond := int64(-1)

	// With a caller deadline, the ladder may spend at most half of what is left of it, so
	// a request that is finally served still has the other half to stream its body. Past
	// that point the loop stops and reports the last rejection rather than sleeping on.
	var budgetEnd time.Time
	if deadline, ok := ctx.Deadline(); ok {
		budgetEnd = time.Now().Add(time.Until(deadline) / 2)
	}

	// rejections counts the 429/503 responses actually received, which is what the final
	// error reports; an attempt cut short by the deadline is not one of them.
	rejections := 0

	for n := 1; n <= cfg.maxAttempts; n++ {
		if n > 1 && signerSignsRequests(loadHTTPRequestSigner()) {
			if err := waitOutRetrySecond(ctx, lastAttemptSecond); err != nil {
				return nil, rejectionOrContextError(ctx, url, rejections, lastErr, 0, err)
			}
		}

		body, retryAfter, status, err := attempt(ctx)
		// Read the clock after the attempt, not before it: the signer takes its
		// timestamp while building the request, so a second that rolls over
		// between a pre-attempt read and the signature would record S while the
		// request was signed with S+1, and the next retry could land in S+1 and
		// replay it. A post-attempt read is never earlier than the signed second.
		lastAttemptSecond = time.Now().Unix()
		if err == nil {
			return body, nil
		}
		if !errors.Is(err, errors.ErrServiceUnavailable) && !errors.Is(err, errors.ErrServiceRateLimited) {
			return nil, rejectionOrContextError(ctx, url, rejections, lastErr, status, err)
		}
		lastErr = err
		rejections++

		if n == cfg.maxAttempts {
			break
		}

		sleepFor := delay
		if retryAfter > 0 && retryAfter <= cfg.maxDelay {
			sleepFor = retryAfter
		}

		// Jitter upwards only, so a Retry-After is never undercut, and so a fan-out of
		// requests rejected together does not come back together and trip the limiter again.
		sleepFor += rand.N(sleepFor/2 + 1)

		if !budgetEnd.IsZero() && time.Now().Add(sleepFor).After(budgetEnd) {
			break
		}

		select {
		case <-ctx.Done():
			return nil, rejectionOrContextError(ctx, url, rejections, lastErr, 0, ctx.Err())
		case <-time.After(sleepFor):
		}

		delay *= 2
		if delay > cfg.maxDelay {
			delay = cfg.maxDelay
		}
	}

	return nil, rejectedError(url, rejections, lastErr)
}

// rejectedError is the error for a server that was still rejecting us when the ladder gave up,
// after attempts rejections.
// It preserves the classification of the last rejection: collapsing a 429 into
// ErrServiceUnavailable here would reintroduce exactly the local-vs-remote confusion the
// separate code exists to avoid.
func rejectedError(url string, attempts int, lastErr error) error {
	errFn := errors.NewServiceUnavailableError
	if errors.Is(lastErr, errors.ErrServiceRateLimited) {
		errFn = errors.NewServiceRateLimitedError
	}

	return errFn("http request [%s] still rejected after %d attempts", urlutil.RedactString(url), attempts, lastErr)
}

// rejectionOrContextError returns err, unless the caller's deadline ran out after the server
// had already rejected us and before it answered again. Then the server's rejection is what
// used up the time, so that is what is reported: a bare deadline reads as a local fault to
// catch-up, which would neither fail over nor attribute it. A cancellation is ours and is
// returned as is, and so is any error carrying a status the server did send (status != 0):
// a 404 or 500 must not be relabelled as a rate limit because the deadline also passed.
func rejectionOrContextError(ctx context.Context, url string, rejections int, lastErr error, status int, err error) error {
	if lastErr != nil && status == 0 && ctx.Err() == context.DeadlineExceeded {
		return rejectedError(url, rejections, lastErr)
	}

	return err
}

// doHTTPRequestWithRetryAfter performs one attempt of the retry loop, applying timeoutMs
// when ctx carries no deadline, and extracts the Retry-After header on non-OK responses.
// The extraction is status-agnostic, so it covers 429 as well as 503. It also returns the
// response status, or 0 when no response was received. On success returns
// (body, 0, status, nil).
func doHTTPRequestWithRetryAfter(ctx context.Context, timeoutMs int, rawURL string, requestBody ...[]byte) (io.ReadCloser, time.Duration, int, error) {
	if err := ValidateURL(rawURL); err != nil {
		return nil, 0, 0, err
	}

	return doRequestWithRetryAfter(ctx, timeoutMs, httpClient, rawURL, nil, requestBody...)
}

// doRequestWithRetryAfter is doHTTPRequestWithRetryAfter on the given client, with headers set
// on the request as-is, and without the URL check, which is the caller's job. Never pass it a
// peer-supplied URL with localServiceHTTPClient: that client has no SSRF dial guard.
func doRequestWithRetryAfter(ctx context.Context, timeoutMs int, client *http.Client, rawURL string, headers map[string]string, requestBody ...[]byte) (io.ReadCloser, time.Duration, int, error) {
	cancelFn := func() {}
	if _, ok := ctx.Deadline(); !ok {
		ctx, cancelFn = context.WithTimeout(ctx, time.Duration(timeoutMs)*time.Millisecond)
	}

	req, err := buildOutboundRequest(ctx, rawURL, headers, requestBody...)
	if err != nil {
		cancelFn()
		return nil, 0, 0, err
	}

	resp, err := client.Do(req)
	if err != nil {
		cancelFn()
		return nil, 0, 0, errors.NewServiceError("failed to do http request", err)
	}

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		retryAfter := parseRetryAfter(resp.Header.Get("Retry-After"))
		err := buildHTTPError(resp, rawURL)
		cancelFn()
		return nil, retryAfter, resp.StatusCode, err
	}

	ct := strings.ToLower(resp.Header.Get("content-type"))
	if strings.HasPrefix(ct, "text/html") {
		// The body is not handed to the caller on this path, so it must be closed here
		// or the connection leaks outright. Closed rather than drained: cancelFn below
		// cancels the request context, which makes the connection unusable anyway, so a
		// drain for reuse would be spending a goroutine on nothing.
		if resp.Body != nil {
			_ = resp.Body.Close()
		}

		cancelFn()

		return nil, 0, resp.StatusCode, errors.NewServiceError("http request [%s] returned HTML - assume bad URL", urlutil.RedactString(rawURL))
	}

	return &readCloserWithCancel{ReadCloser: resp.Body, cancelFn: cancelFn}, 0, resp.StatusCode, nil
}
