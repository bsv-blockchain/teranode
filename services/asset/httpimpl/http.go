// Package httpimpl provides HTTP REST API endpoints for blockchain data access.
//
//go:generate swagger generate spec -m -o swagger.json -w .
package httpimpl

import (
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/internal/banlist"
	"github.com/bsv-blockchain/teranode/pkg/urlutil"
	"github.com/bsv-blockchain/teranode/services/alert"
	"github.com/bsv-blockchain/teranode/services/asset/repository"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ui/dashboard"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/servicemanager"
	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/ordishs/gocore"
)

var AssetStat = gocore.NewStat("Asset")

// HTTP handles blockchain data API endpoints using the Echo framework.
// Provides RESTful access to blocks, transactions, subtrees, and UTXO data with
// support for JSON and binary formats, request signing, CORS, and health checking.
//
// Thread-safe: Echo framework and repository handle concurrent requests safely.
type HTTP struct {
	logger              ulogger.Logger
	settings            *settings.Settings
	repository          repository.Interface
	mainChainCache      *mainChainCache
	blockAssemblyClient blockassembly.ClientI
	alertClient         alert.ClientI
	e                   *echo.Echo
	startTime           time.Time
	privKey             crypto.PrivKey
	peerAuth            *peerAuthVerifier
	rateLimiters        []*tieredRateLimiter
}

// New creates and configures a new HTTP server instance with all routes and middleware.
//
// Parameters:
//   - logger: Logger instance for server operations
//   - repo: Repository instance for blockchain data access
//
// Returns:
//   - *HTTP: Configured HTTP server instance
//   - error: Any error encountered during setup
//
// API Endpoints:
//
//	Health and Status:
//	- GET /alive: Service liveness check
//	- GET /health: Service health check with dependency status
//
//	Transaction Related:
//	- GET /api/v1/tx/{hash}: Get transaction (binary/hex/json)
//	- POST /api/v1/txs: Batch transaction retrieval
//	- GET /api/v1/txmeta/{hash}/json: Get transaction metadata
//	- GET /api/v1/txmeta_raw/{hash}: Get raw transaction metadata
//
//	Block Related:
//	- GET /api/v1/block/{hash}: Get block by hash
//	- GET /api/v1/blocks: Get paginated block list
//	- GET /api/v1/block/{hash}/forks: Get block fork information
//	- GET /api/v1/bestblockheader: Get latest block header
//	- GET /api/v1/blockstats: Get blockchain statistics
//	- GET /api/v1/blockgraphdata/{period}: Get time-series block data
//
//	UTXO Related:
//	- GET /api/v1/utxo/{hash}: Get UTXO information
//	- GET /api/v1/utxos/{hash}/json: Get UTXOs by transaction
//	- GET /api/v1/balance: Get UTXO set balance
//
//	Search and Discovery:
//	- GET /api/v1/search: Search for blockchain entities
//
//	Legacy Compatibility:
//	- GET /rest/block/{hash}.bin: Get block in legacy format
//	- GET /api/v1/block_legacy/{hash}: Get block in legacy format
//
//	Network and P2P:
//	- GET /api/v1/catchup/status: Get blockchain catchup status
//	- GET /api/v1/peers: Get peer registry data
//	- GET /api/v1/alerts: Get stored alert-system alerts, newest first
//
// Configuration:
//   - ECHO_DEBUG: Enable debug logging
//   - asset_sign_http_responses: Enable response signing
//   - p2p_private_key: Private key for response signing
//   - securityLevelHTTP: 0 for HTTP, non-zero for HTTPS
//   - server_certFile: TLS certificate file (HTTPS only)
//   - server_keyFile: TLS key file (HTTPS only)
//
// Security Features:
//   - Optional HTTPS support
//   - Response signing capability
//   - CORS configuration
//   - Gzip compression
//
// Monitoring:
//   - Custom request logging in debug mode
//   - Prometheus metrics
//   - Statistical tracking with reset capability
func New(logger ulogger.Logger, tSettings *settings.Settings, repo *repository.Repository, banList banlist.Interface, blockAssemblyClient ...blockassembly.ClientI) (*HTTP, error) {
	initPrometheusMetrics()

	// TODO: change logger name
	// logger := gocore.Log("b_http")

	e := echo.New()
	// Check if the ECHO_DEBUG environment variable is set to "true"

	if tSettings.Asset.EchoDebug {
		e.Debug = true
	}

	e.HideBanner = true
	e.HidePort = true

	// Configure real IP and scheme extraction for reverse proxy deployments. When
	// asset_trustedProxyCIDRs is non-empty but no valid CIDRs are parsed,
	// fail loudly rather than silently falling back to "trust all private
	// ranges" — operator typos must not weaken the trust boundary.
	if tSettings.Asset.TrustedProxyCIDRs != "" {
		// echo.TrustIPRange is additive: link-local and private networks stay
		// trusted unless explicitly disabled, which would leave an explicit
		// allowlist trusting every RFC1918 source. Loopback stays trusted: a
		// loopback peer is same-host by definition and cannot be a remote
		// attacker forging X-Forwarded-For, and dropping it would collapse
		// RealIP to 127.0.0.1 for every request in a sidecar deployment.
		trustOpts := []echo.TrustOption{
			echo.TrustLinkLocal(false),
			echo.TrustPrivateNet(false),
		}

		var (
			parseErrors []string
			validCIDRs  int
		)
		for _, cidrStr := range strings.Split(tSettings.Asset.TrustedProxyCIDRs, "|") {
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
			return nil, errors.NewConfigurationError(
				"[Asset] asset_trustedProxyCIDRs is set but no valid CIDRs were parsed: %s",
				strings.Join(parseErrors, ", "),
			)
		}
		if len(parseErrors) > 0 {
			// Some valid, some invalid: still fail. Mixed input is almost
			// always a typo and silently using only the valid subset masks it.
			return nil, errors.NewConfigurationError(
				"[Asset] asset_trustedProxyCIDRs contains invalid entries: %s",
				strings.Join(parseErrors, ", "),
			)
		}
		e.IPExtractor = echo.ExtractIPFromXFFHeader(trustOpts...)
		// Since echo v4.16.0, Context.Scheme trusts X-Forwarded-Proto only from
		// peers its SchemeExtractor trusts, separately from IPExtractor. Give it
		// the same trust list, so a TLS-terminating proxy listed here still gets
		// wss:// from the dashboard's WebSocket config.
		e.SchemeExtractor = echo.ExtractSchemeFromHeaders(trustOpts...)
	} else {
		e.IPExtractor = echo.ExtractIPFromXFFHeader()
		e.SchemeExtractor = echo.ExtractSchemeFromHeaders()
	}

	e.HTTPErrorHandler = customHTTPErrorHandler(logger, tSettings)

	e.Use(middleware.Recover())

	// Security headers first, so a response rejected early by the ban list or answered by the CORS
	// middleware (a preflight) still carries them.
	e.Use(securityHeadersMiddleware())

	// Ban list middleware - reject requests from banned IPs early
	if banList != nil {
		e.Use(banlist.CreateEchoMiddleware(banList))
	}

	// One CORS middleware for the whole listener. Echo's CORS middleware
	// answers a preflight with 204 and never calls next, so a second
	// registration would be unreachable for OPTIONS; the single config
	// therefore carries the union of the headers, including the dashboard's
	// X-CSRF-Token.
	corsAllowedOrigins, err := parseCORSAllowedOrigins(tSettings.Asset.CORSAllowOrigins)
	if err != nil {
		return nil, err
	}
	if len(corsAllowedOrigins) == 0 {
		logger.Warnf("[Asset] asset_corsAllowOrigins is empty: every browser origin is reflected and credentialed cross-origin responses are refused; list the operator origins that need cookie or Authorization access")
	}

	e.Use(middleware.CORSWithConfig(assetCORSConfig(corsAllowedOrigins)))

	e.Use(middleware.GzipWithConfig(middleware.GzipConfig{
		Skipper: shouldSkipGzipForLargeBinaryAssetResponse,
	}))

	// Body size limit runs BEFORE peer-auth so the auth middleware (which reads
	// the body to verify the SHA-256 digest header) cannot be turned into a
	// DoS surface by an oversized body.
	if tSettings.Asset.HTTPBodyLimit != "" {
		e.Use(middleware.BodyLimit(tSettings.Asset.HTTPBodyLimit))
	}

	// Peer authentication — verifies Ed25519 signed requests and sets peer_tier in context.
	// The verifier owns the tier cache and the replay cache; both are started in
	// Start() when a context is available.
	//
	// Tier elevation requires explicit operator opt-in via asset_peerAuthAllowlist.
	// An empty allowlist (the default) means a signed request is rejected at
	// the allowlist membership check, before the replay claim, the signature
	// verification and the body digest; every authenticated peer stays
	// tierUnverified. See the asset_peerAuthAllowlist longdesc for detail.
	//
	// The signed-body cap tracks subtreevalidation's catchup batch size so a
	// large but legitimate POST /subtree/:hash/txs from an allowlisted peer
	// isn't rejected with 413 (see resolveMaxSignedBodyBytes).
	var peerAuth *peerAuthVerifier
	p2pClient := repo.GetP2PClient()
	allowlist := parsePeerAuthAllowlist(logger, tSettings.Asset.PeerAuthAllowlist)
	if p2pClient != nil {
		peerCache := newPeerTierCache(logger, p2pClient, tSettings.Asset.PeerMinerReputationThreshold)
		maxSignedBodyBytes := resolveMaxSignedBodyBytes(tSettings.SubtreeValidation.MissingTransactionsBatchSize)
		peerAuth = newPeerAuthVerifierWithBodyCap(logger, peerCache, allowlist, maxSignedBodyBytes)
		e.Use(peerAuth.Middleware())
	}

	// Announce which metering regime this node actually serves. Both gates must be
	// open for a caller to be elevated past the address-keyed rate: a non-empty
	// allowlist AND a wired P2P client. Until now neither fact was logged, so an
	// operator who allowlisted a peer and saw no change had the middleware source
	// or nothing to consult.
	switch {
	case len(allowlist) == 0:
		logger.Infof("[Asset HTTP] metering: every caller address-keyed - asset_peerAuthAllowlist is empty, peer multiplier and miner tier unreachable")
	case p2pClient == nil:
		logger.Warnf("[Asset HTTP] metering: every caller address-keyed - asset_peerAuthAllowlist lists %d peer(s) but no P2P client is wired, so no request can be elevated", len(allowlist))
	default:
		logger.Infof("[Asset HTTP] metering: tiered elevation active for %d allowlisted peer(s)", len(allowlist))
	}

	// Global tiered rate limiting. Unverified clients are IP-keyed (IPv6 to
	// /64) in a bounded LRU; authenticated peers are peer-ID-keyed.
	// Rate limiters are created here; cleanup goroutines are started in Start() with a context.
	var rateLimiters []*tieredRateLimiter
	if tSettings.Asset.HTTPRateLimit > 0 {
		globalRL := newTieredRateLimiter(
			tSettings.Asset.HTTPRateLimit,
			tSettings.Asset.HTTPPeerRateMultiplier,
			tSettings.Asset.HTTPMinerRateLimit,
			0, // burst == rate; the global rate is already far above any client fan-out
			"global",
		)
		e.Use(globalRL.Middleware())
		rateLimiters = append(rateLimiters, globalRL)
	}

	// Always-on access logging with Prometheus metrics. Registered *after* the
	// global limiter so a rejected request is counted once, by
	// http_rate_limited_total, instead of also minting request-histogram
	// children that are never evicted.
	e.Use(accessLogMiddleware(logger))

	// Heavy-endpoint rate limiters (applied per-route below). Only the five
	// routes peer catchup depends on (GET /subtree/:hash, GET
	// /subtree_data/:hash, POST catchupTxsRoute, GET /blocks/:hash and GET
	// /block/:hash — see catchupHeavyMW below) get the raised burst. Every
	// other heavy route keeps burst == rate, so a bulk caller on an unrelated
	// heavy route (e.g. POST /utxos, up to 1024-way Aerospike fan-out) can't
	// spend the floor a catching-up peer needs.
	//
	// The two limiters are independent per-IP buckets, not a shared budget:
	// one unverified IP can draw asset_httpHeavyRateLimit sustained on the
	// catchup routes AND the same rate again, separately, on the other heavy
	// routes - double the pre-split sustained budget for that IP across the
	// whole heavy surface. See asset_httpHeavyRateLimit's longdesc.
	var heavyRateLimiter, catchupRateLimiter echo.MiddlewareFunc
	if tSettings.Asset.HTTPHeavyRateLimit > 0 {
		heavyRL := newTieredRateLimiter(
			tSettings.Asset.HTTPHeavyRateLimit,
			tSettings.Asset.HTTPPeerRateMultiplier,
			tSettings.Asset.HTTPMinerRateLimit,
			0, // burst == rate; only the catchup routes get the raised floor
			"heavy",
		)
		heavyRateLimiter = heavyRL.Middleware()
		rateLimiters = append(rateLimiters, heavyRL)

		// A catching-up peer fans out many concurrent, typically tier-unverified,
		// requests at once, so the catchup-route burst floors at the larger of its
		// two catchup fan-outs (see catchupFanOut).
		heavyBurst, _ := catchupHeavyBurst(logger, tSettings)

		// heavy_catchup is a distinct metric label from heavy so the two
		// independent buckets are distinguishable on teranode_asset_http_rate_limited_total.
		catchupRL := newTieredRateLimiter(
			tSettings.Asset.HTTPHeavyRateLimit,
			tSettings.Asset.HTTPPeerRateMultiplier,
			tSettings.Asset.HTTPMinerRateLimit,
			heavyBurst,
			"heavy_catchup",
		)
		catchupRateLimiter = catchupRL.Middleware()
		rateLimiters = append(rateLimiters, catchupRL)

		logger.Infof("[Asset] heavy-endpoint rate limits: catchup routes %d req/s burst %d, other heavy routes %d req/s burst %d (independent per-IP buckets: an unverified IP's sustained budget across the whole heavy surface is up to %d req/s)",
			tSettings.Asset.HTTPHeavyRateLimit, heavyBurst,
			tSettings.Asset.HTTPHeavyRateLimit, tSettings.Asset.HTTPHeavyRateLimit,
			2*tSettings.Asset.HTTPHeavyRateLimit)
	}
	heavyMW := func() []echo.MiddlewareFunc {
		if heavyRateLimiter != nil {
			return []echo.MiddlewareFunc{heavyRateLimiter}
		}
		return nil
	}
	// catchupHeavyMW is heavyMW's counterpart for the five routes peer catchup
	// depends on. It shares the sustained rate but gets the burst floored at
	// the catchup fan-out (see resolveHeavyBurst).
	catchupHeavyMW := func() []echo.MiddlewareFunc {
		if catchupRateLimiter != nil {
			return []echo.MiddlewareFunc{catchupRateLimiter}
		}
		return nil
	}

	h := &HTTP{
		logger:       logger,
		settings:     tSettings,
		repository:   repo,
		e:            e,
		startTime:    time.Now(),
		peerAuth:     peerAuth,
		rateLimiters: rateLimiters,
	}

	if len(blockAssemblyClient) > 0 && blockAssemblyClient[0] != nil {
		h.blockAssemblyClient = blockAssemblyClient[0]
	}

	// The alert client dials lazily, so an alert service that is not up yet only fails /alerts requests.
	// SetAlertClient replaces it when the alert service runs in this process.
	// A client that cannot be built leaves /alerts answering 503 rather than stopping the asset service.
	if tSettings.Alert.GRPCAddress != "" {
		alertClient, err := alert.NewClient(context.Background(), logger, tSettings)
		if err != nil {
			logger.Warnf("[Asset] failed to create alert client, /alerts will report the alert service as not configured: %v", err)
		} else {
			h.alertClient = alertClient
		}
	}

	// In-process cache for main-chain membership lookups. Avoids a gRPC
	// round-trip on every /merkle_proof and /txmeta request: a window of the
	// last GlobalBlockHeightRetention main-chain block IDs is rebuilt on each
	// block notification and answers in-window lookups authoritatively; older
	// blocks use a lazily-filled fallback. Falls back to direct gRPC at the
	// call sites if the cache is nil (e.g. tests that construct HTTP without
	// a blockchain client).
	if repo != nil && repo.BlockchainClient != nil {
		h.mainChainCache = newMainChainCache(repo.BlockchainClient, logger, tSettings.GlobalBlockHeightRetention)
	}

	// add the private key for signing responses
	if tSettings.Asset.SignHTTPResponses {
		privateKey := tSettings.P2P.PrivateKey
		if privateKey != "" {
			privKeyBytes, err := hex.DecodeString(privateKey)
			if err != nil {
				logger.Errorf("failed to decode private key: %s", err.Error())
			} else {
				privKey, err := crypto.UnmarshalEd25519PrivateKey(privKeyBytes)
				if err != nil {
					logger.Errorf("failed to unmarshal private key: %s", err.Error())
				} else {
					h.privKey = privKey
				}
			}
		}
	}

	e.GET("/alive", func(c echo.Context) error {
		return c.String(http.StatusOK, fmt.Sprintf("Asset service is alive. Uptime: %s\n", time.Since(h.startTime)))
	})

	e.GET("/health", func(c echo.Context) error {
		logger.Debugf("[Asset_http] Health check")

		readiness, details, err := repo.Health(c.Request().Context(), false)
		if err != nil {
			// The check itself failed, which is not dependency degradation, so
			// this keeps its 500 regardless of the strict-status switch.
			logger.Errorf("[Asset_http] Health check failed: %v", err)

			_, body := healthResponse(tSettings, http.StatusInternalServerError, details)

			return c.String(http.StatusInternalServerError, body)
		}

		status, body := healthResponse(tSettings, readiness, details)

		return c.String(status, body)
	})

	apiRestGroup := e.Group("/rest")
	apiRestGroup.GET("/block/:hash.bin", h.GetRestLegacyBlock(), heavyMW()...) // BINARY_STREAM

	apiPrefix := tSettings.Asset.APIPrefix
	apiGroup := e.Group(apiPrefix)

	apiGroup.GET("/tx/:hash", h.GetTransaction(BINARY_STREAM))
	apiGroup.GET("/tx/:hash/hex", h.GetTransaction(HEX))
	apiGroup.GET("/tx/:hash/json", h.GetTransaction(JSON))

	if tSettings.Asset.PropagationProxyEnabled && tSettings.Asset.PropagationProxyAddress != "" {
		proxyTarget, err := url.Parse(tSettings.Asset.PropagationProxyAddress)
		if err != nil {
			// url.Parse embeds the value it was given in its error, and even its
			// bare reason can quote part of a password, so log a fixed reason
			// and never the configured address itself.
			logger.Errorf("[Asset] failed to parse asset_propagation_proxy_address: %v", urlutil.ParseErrorReason(err))
		} else {
			apiGroup.POST("/tx", h.ProxyPropagationTx(proxyTarget, "/tx"))
			apiGroup.POST("/txs", h.ProxyPropagationTx(proxyTarget, "/txs"))
		}
	}

	apiGroup.GET("/txmeta/:hash/json", h.GetTransactionMeta(JSON))

	apiGroup.GET("/txmeta_raw/:hash", h.GetTxMetaByTxID(BINARY_STREAM))
	apiGroup.GET("/txmeta_raw/:hash/hex", h.GetTxMetaByTxID(HEX))
	apiGroup.GET("/txmeta_raw/:hash/json", h.GetTxMetaByTxID(JSON))

	apiGroup.GET("/subtree/:hash", h.GetSubtree(BINARY_STREAM), catchupHeavyMW()...)
	apiGroup.GET("/subtree/:hash/hex", h.GetSubtree(HEX), heavyMW()...)
	apiGroup.GET("/subtree/:hash/json", h.GetSubtree(JSON), heavyMW()...)
	apiGroup.GET("/subtree_data/:hash", h.GetSubtreeData(), catchupHeavyMW()...)
	apiGroup.POST(catchupTxsRoute, h.GetTransactions(), catchupHeavyMW()...) // BINARY_STREAM only

	apiGroup.GET("/subtree/:hash/txs/json", h.GetSubtreeTxs(JSON), heavyMW()...)

	apiGroup.GET("/headers/:hash", h.GetBlockHeaders(BINARY_STREAM))
	apiGroup.GET("/headers/:hash/hex", h.GetBlockHeaders(HEX))
	apiGroup.GET("/headers/:hash/json", h.GetBlockHeaders(JSON))

	// Heavy: each request resolves a common ancestor and can return up to 10,000 headers.
	// Per-request cost is bounded for main-chain targets; a fork or stale target still
	// recurses over its whole ancestry in the store, so price these like the block and
	// subtree routes below.
	//
	// this needs to be removed in the future, after all clients have migrated to the new endpoint
	apiGroup.GET("/headers_to_common_ancestor/:hash", h.GetBlockHeadersToCommonAncestor(BINARY_STREAM), heavyMW()...)
	apiGroup.GET("/headers_to_common_ancestor/:hash/hex", h.GetBlockHeadersToCommonAncestor(HEX), heavyMW()...)
	apiGroup.GET("/headers_to_common_ancestor/:hash/json", h.GetBlockHeadersToCommonAncestor(JSON), heavyMW()...)

	// Deliberately NOT heavy: peer catch-up calls this route every iteration, and the
	// heavy bucket is shared with the /blocks and /subtree fetches that follow in the
	// same round, so charging it here starves them and fails catch-up against healthy
	// peers. This route has always resolved its ancestor with an indexed lookup.
	apiGroup.GET("/headers_from_common_ancestor/:hash", h.GetBlockHeadersFromCommonAncestor(BINARY_STREAM))
	apiGroup.GET("/headers_from_common_ancestor/:hash/hex", h.GetBlockHeadersFromCommonAncestor(HEX))
	apiGroup.GET("/headers_from_common_ancestor/:hash/json", h.GetBlockHeadersFromCommonAncestor(JSON))

	apiGroup.GET("/header/:hash", h.GetBlockHeader(BINARY_STREAM))
	apiGroup.GET("/header/:hash/hex", h.GetBlockHeader(HEX))
	apiGroup.GET("/header/:hash/json", h.GetBlockHeader(JSON))

	apiGroup.GET("/blocks", h.GetBlocks)
	apiGroup.GET("/block_locator", h.GetBlockLocator)

	apiGroup.GET("/blocks/:hash", h.GetNBlocks(BINARY_STREAM), catchupHeavyMW()...)
	apiGroup.GET("/blocks/:hash/hex", h.GetNBlocks(HEX), heavyMW()...)
	apiGroup.GET("/blocks/:hash/json", h.GetNBlocks(JSON), heavyMW()...)

	apiGroup.GET("/block_legacy/:hash", h.GetLegacyBlock(), heavyMW()...) // BINARY_STREAM (also supports ?type=miningcandidate)

	apiGroup.GET("/block/:hash", h.GetBlockByHash(BINARY_STREAM), catchupHeavyMW()...)
	apiGroup.GET("/block/:hash/hex", h.GetBlockByHash(HEX), heavyMW()...)
	apiGroup.GET("/block/:hash/json", h.GetBlockByHash(JSON), heavyMW()...)
	apiGroup.GET("/block/:hash/forks", h.GetBlockForks)
	apiGroup.GET("/block/:hash/nearestforks", h.GetNearestForkHeights)

	apiGroup.GET("/block/height/:height", h.GetBlockByHeight(BINARY_STREAM), heavyMW()...)
	apiGroup.GET("/block/height/:height/hex", h.GetBlockByHeight(HEX), heavyMW()...)
	apiGroup.GET("/block/height/:height/json", h.GetBlockByHeight(JSON), heavyMW()...)

	apiGroup.GET("/block/:hash/subtrees/json", h.GetBlockSubtrees(JSON))

	apiGroup.GET("/search", h.Search)
	apiGroup.GET("/blockstats", h.GetBlockStats)
	apiGroup.GET("/blockgraphdata/:period", h.GetBlockGraphData, heavyMW()...)
	apiGroup.GET("/chainparams", h.GetChainParams)

	// ARC-compatible policy endpoint (https://bitcoin-sv.github.io/arc/api.html)
	e.GET("/v1/policy", h.GetPolicy)

	apiGroup.GET("/lastblocks", h.GetLastNBlocks)

	apiGroup.GET("/utxo/:hash", h.GetUTXO(BINARY_STREAM))
	apiGroup.GET("/utxo/:hash/hex", h.GetUTXO(HEX))
	apiGroup.GET("/utxo/:hash/json", h.GetUTXO(JSON))

	apiGroup.GET("/utxos/:hash/json", h.GetUTXOsByTxID(JSON), heavyMW()...)

	// Bulk UTXO spend-status lookup. All three modes accept the same 36-byte
	// binary request body; only the response format differs. Routed through
	// heavyMW() so a single request (up to 1024-way Aerospike fan-out) is
	// gated by the same tiered rate limiter that protects /subtree/:hash/txs
	// and other heavy endpoints. Body size is capped by the global
	// asset_httpBodyLimit middleware.
	apiGroup.POST("/utxos", h.GetUTXOs(BINARY_STREAM), heavyMW()...)
	apiGroup.POST("/utxos/hex", h.GetUTXOs(HEX), heavyMW()...)
	apiGroup.POST("/utxos/json", h.GetUTXOs(JSON), heavyMW()...)

	apiGroup.GET("/bestblockheader", h.GetBestBlockHeader(BINARY_STREAM))
	apiGroup.GET("/bestblockheader/hex", h.GetBestBlockHeader(HEX))
	apiGroup.GET("/bestblockheader/json", h.GetBestBlockHeader(JSON))

	apiGroup.GET("/merkle_proof/:hash", h.GetMerkleProof(BINARY_STREAM), heavyMW()...)
	apiGroup.GET("/merkle_proof/:hash/hex", h.GetMerkleProof(HEX), heavyMW()...)
	apiGroup.GET("/merkle_proof/:hash/json", h.GetMerkleProof(JSON), heavyMW()...)

	// Create auth handler for protecting admin endpoints (used regardless of dashboard state)
	authHandler := dashboard.NewAuthHandler(h.logger, h.settings)

	// The CORS allowlist also names the origins, besides the node's own, whose
	// pages may send cookie-authenticated state-changing requests.
	authHandler.SetTrustedOrigins(corsAllowedOrigins)

	// POST credential enforcement for the API group. This used to be an
	// apiGroup.Use inside the dashboard branch, which Echo snapshots at route
	// registration time, so it never applied to any of the POST routes above.
	// Registering on the root instance applies it regardless of registration
	// order, and gating on asset_enforcePostAuth decouples it from
	// dashboard_enabled: turning the dashboard on must not silently start
	// rejecting protocol traffic.
	if tSettings.Asset.EnforcePostAuth {
		if apiPrefix == "" {
			return nil, errors.NewConfigurationError("[Asset] asset_enforcePostAuth requires a non-empty asset_apiPrefix to scope the check to")
		}

		e.Use(postAuthMiddleware(apiPrefix, authHandler.PostAuthMiddleware))
	}

	if h.settings.Dashboard.Enabled {
		// Initialize dashboard with settings
		dashboard.InitDashboard(h.settings, corsAllowedOrigins)

		// Register dashboard-compatible API routes that need auth protection
		// The dashboard's SvelteKit +server.ts endpoints don't work in production (adapter-static)
		// so we need to provide the same endpoints directly in the Go backend
		apiP2PGroup := e.Group("/api/p2p")
		apiP2PGroup.Use(authHandler.PostAuthMiddleware) // Protect POST endpoints
		apiP2PGroup.GET("/peers", h.GetPeers)
		apiP2PGroup.POST("/reset-reputation", h.ResetReputation)

		apiCatchupGroup := e.Group("/api/catchup")
		apiCatchupGroup.GET("/status", h.GetCatchupStatus)

		// Register handlers for all HTTP methods to support API endpoints
		e.GET("*", dashboard.AppHandler)
		e.POST("*", dashboard.AppHandler)
		e.PUT("*", dashboard.AppHandler)
		e.DELETE("*", dashboard.AppHandler)
		e.OPTIONS("*", dashboard.AppHandler) // Important for CORS preflight requests
	} else {
		e.GET("*", func(c echo.Context) error {
			return echo.NewHTTPError(http.StatusNotFound, "Not Found")
		})
	}

	fsmHandler := NewFSMHandler(repo.BlockchainClient, logger)

	const (
		pathFsmState  = "/fsm/state"
		pathFsmEvents = "/fsm/events"
		pathFsmStates = "/fsm/states"
	)

	// Register FSM read-only endpoints (no auth required)
	apiGroup.GET(pathFsmState, fsmHandler.GetFSMState)
	apiGroup.GET(pathFsmEvents, fsmHandler.GetFSMEvents)
	apiGroup.GET(pathFsmStates, fsmHandler.GetFSMStates)

	// Register FSM write endpoint with auth (requires authentication regardless of dashboard state)
	apiAdminGroup := e.Group(apiPrefix)
	apiAdminGroup.Use(authHandler.RequireAuthMiddleware)
	apiAdminGroup.POST(pathFsmState, fsmHandler.SendFSMEvent)

	// Add OPTIONS handlers for CORS preflight requests
	apiGroup.OPTIONS(pathFsmState, func(c echo.Context) error {
		return c.NoContent(http.StatusOK)
	})
	apiGroup.OPTIONS(pathFsmEvents, func(c echo.Context) error {
		return c.NoContent(http.StatusOK)
	})
	apiGroup.OPTIONS(pathFsmStates, func(c echo.Context) error {
		return c.NoContent(http.StatusOK)
	})

	// Create and register block handler for block operations
	blockHandler := NewBlockHandler(repo.BlockchainClient, repo.BlockvalidationClient, logger)

	// Register block invalidation/revalidation endpoints under authenticated group
	// These are admin operations that could disrupt the blockchain state
	apiBlockAdminGroup := e.Group(apiPrefix + "/block")
	apiBlockAdminGroup.Use(authHandler.RequireAuthMiddleware)
	apiBlockAdminGroup.POST("/invalidate", blockHandler.InvalidateBlock)
	apiBlockAdminGroup.POST("/revalidate", blockHandler.RevalidateBlock)

	// Read-only endpoint for invalid blocks doesn't require auth
	apiGroup.GET("/blocks/invalid", blockHandler.GetLastNInvalidBlocks)

	// Register catchup status endpoint
	apiGroup.GET("/catchup/status", h.GetCatchupStatus)

	// Register service heights endpoint
	apiGroup.GET("/service/heights", h.GetServiceHeights)

	// Register peers endpoint
	apiGroup.GET("/peers", h.GetPeers)

	// Register alerts endpoint
	apiGroup.GET("/alerts", h.GetAlerts)

	// Register settings handler for settings portal. It requires authentication when rpc_user and
	// rpc_pass are set; CheckAuth allows every request when either is empty.
	settingsHandler := NewSettingsHandler(tSettings, logger)
	apiSettingsGroup := e.Group(apiPrefix + "/settings")
	apiSettingsGroup.Use(authHandler.RequireAuthMiddleware)
	apiSettingsGroup.GET("", settingsHandler.GetSettings)
	apiSettingsGroup.GET("/categories", settingsHandler.GetSettingsCategories)

	// Add OPTIONS handlers for block operations (CORS preflight doesn't require auth)
	apiBlockAdminGroup.OPTIONS("/invalidate", func(c echo.Context) error {
		return c.NoContent(http.StatusOK)
	})
	apiBlockAdminGroup.OPTIONS("/revalidate", func(c echo.Context) error {
		return c.NoContent(http.StatusOK)
	})
	apiGroup.OPTIONS("/blocks/invalid", func(c echo.Context) error {
		return c.NoContent(http.StatusOK)
	})

	return h, nil
}

// SetAlertClient makes /alerts read from client instead of the alert_grpcAddress client.
// The daemon passes an in-process client when the alert service runs in the same process,
// so a node never reads another node's alerts through a port it failed to bind.
func (h *HTTP) SetAlertClient(client alert.ClientI) {
	if closer, ok := h.alertClient.(io.Closer); ok {
		_ = closer.Close()
	}

	h.alertClient = client
}

func shouldSkipGzipForLargeBinaryAssetResponse(c echo.Context) bool {
	path := c.Path()
	if path == "" && c.Request() != nil && c.Request().URL != nil {
		path = c.Request().URL.Path
	}

	parts := strings.Split(strings.Trim(path, "/"), "/")
	for i, part := range parts {
		switch part {
		case "subtree_data":
			return true
		case "subtree":
			tail := parts[i+1:]
			if len(tail) == 1 {
				return true
			}
			if len(tail) == 2 && tail[1] == "txs" {
				return true
			}
		}
	}

	return false
}

func AdaptStdHandler(handler func(w http.ResponseWriter, r *http.Request)) echo.HandlerFunc {
	return func(c echo.Context) error {
		handler(c.Response().Writer, c.Request())
		return nil
	}
}

func (h *HTTP) Init(_ context.Context) error {
	return nil
}

// warnOnInsecureAdminAuth logs the transport risks around the authenticated admin
// routes. Neither default is flipped here: TLS-by-default and the Secure cookie
// attribute would both break existing plaintext deployments on upgrade, so they stay
// opt-in and this only names the exposure and the setting that closes it.
func (h *HTTP) warnOnInsecureAdminAuth(mode string) {
	if mode == "HTTP" {
		h.logger.Warnf("[Asset] SECURITY: admin routes are served over plaintext HTTP, so Basic credentials and the auth cookie cross the network in cleartext - terminate TLS in front of the listener, or set securityLevelHTTP to a non-zero value")
	}

	if h.settings.Dashboard.Enabled && !h.settings.Asset.SecureCookies {
		h.logger.Warnf("[Asset] SECURITY: the dashboard auth cookie is set without the Secure attribute - set asset_secureCookies=true once the dashboard is reached over HTTPS")
	}
}

func (h *HTTP) Start(ctx context.Context, addr string) error {
	// Start background goroutines (all stop when ctx is cancelled).
	if h.peerAuth != nil {
		h.peerAuth.Start(ctx)
	}
	for _, rl := range h.rateLimiters {
		rl.StartCleanup(ctx)
	}
	if h.mainChainCache != nil {
		if err := h.mainChainCache.Start(ctx); err != nil {
			// Non-fatal: nil the cache so call sites fall back to direct gRPC.
			// Leaving it non-nil would serve stale data forever — consume() never
			// started, so no invalidation will ever fire.
			h.logger.Warnf("[Asset] failed to start main-chain cache, falling back to direct gRPC: %v", err)
			h.mainChainCache = nil
		}
	}

	mode := "HTTPS"
	if level := h.settings.SecurityLevelHTTP; level == 0 {
		mode = "HTTP"
	}

	h.warnOnInsecureAdminAuth(mode)

	// Get listener using util.GetListener
	listener, address, _, err := util.GetListener(h.settings.Context, "asset", "http://", addr)
	if err != nil {
		return errors.NewServiceError("[Asset] failed to get listener", err)
	}

	defer util.RemoveListener(h.settings.Context, "asset", "http://")

	go func() {
		<-ctx.Done()

		h.logger.Infof("[Asset] %s (impl) service shutting down", mode)

		err := h.e.Shutdown(context.Background())
		if err != nil {
			h.logger.Errorf("[Asset] %s (impl) service shutdown error: %s", mode, err)
		}
	}()

	// Set the listener on the Echo server
	h.e.Listener = listener

	// Defense-in-depth timeouts (reverse proxy also enforces limits)
	h.e.Server.ReadTimeout = 30 * time.Second
	h.e.Server.WriteTimeout = 120 * time.Second // generous for large block responses
	h.e.Server.IdleTimeout = 120 * time.Second
	h.e.Server.ReadHeaderTimeout = 10 * time.Second

	if mode == "HTTP" {
		servicemanager.AddListenerInfo(fmt.Sprintf("Asset HTTP listening on %s", address))
		err = h.e.Start(address)
	} else {
		certFile := h.settings.ServerCertFile
		if certFile == "" {
			return errors.NewConfigurationError("server_certFile is required for HTTPS")
		}

		keyFile := h.settings.ServerKeyFile
		if keyFile == "" {
			return errors.NewConfigurationError("server_keyFile is required for HTTPS")
		}

		servicemanager.AddListenerInfo(fmt.Sprintf("Asset HTTPS listening on %s", address))
		err = h.e.StartTLS(address, certFile, keyFile)
	}

	if !errors.Is(err, http.ErrServerClosed) {
		return err
	}

	return nil
}

func (h *HTTP) Stop(ctx context.Context) error {
	return h.e.Shutdown(ctx)
}

func (h *HTTP) AddHTTPHandler(pattern string, handler http.Handler) error {
	h.e.GET(pattern, echo.WrapHandler(handler))
	return nil
}

// ClientIP returns r's client IP using the same extraction echo.Context.RealIP uses:
// h.e.IPExtractor when set (honouring asset_trustedProxyCIDRs), falling back to
// X-Forwarded-For, then X-Real-IP, then RemoteAddr. Handlers mounted via
// AddHTTPHandler receive a raw http.Handler with no echo.Context, so they call this
// instead of c.RealIP() to derive the same client IP.
func (h *HTTP) ClientIP(r *http.Request) string {
	if h.e != nil && h.e.IPExtractor != nil {
		return h.e.IPExtractor(r)
	}

	if ip := r.Header.Get(echo.HeaderXForwardedFor); ip != "" {
		if i := strings.IndexAny(ip, ","); i > 0 {
			return strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(ip[:i]), "["), "]")
		}

		return ip
	}

	if ip := r.Header.Get(echo.HeaderXRealIP); ip != "" {
		return strings.TrimSuffix(strings.TrimPrefix(ip, "["), "]")
	}

	host, _, _ := net.SplitHostPort(r.RemoteAddr)

	return host
}

// signatureScopeResourceIdentifier is the value of the X-Signature-Scope
// header. It states exactly what X-Signature covers so no client mistakes it
// for response-body integrity.
const signatureScopeResourceIdentifier = "resource-identifier"

// Sign signs the supplied resource identifier (a transaction, subtree, block
// or proof hash) with the node's Ed25519 key and sets X-Signature.
//
// Scope: the signature covers the identifier bytes and nothing else. The HTTP
// status, content type, pagination metadata and serialized body are NOT
// covered, and the same signature accompanies the JSON, hex and binary
// representations of one resource. Callers therefore sign before the first
// body write, because Echo commits headers at that point; authenticating the
// body would require buffering the whole response or emitting a trailer.
// X-Signature-Scope states this on the wire.
func (h *HTTP) Sign(resp *echo.Response, hash []byte) error {
	// sign the resource identifier
	if h.privKey != nil {
		signature, err := h.privKey.Sign(hash)
		if err != nil {
			return err
		}

		// add the signature and its scope to the response
		resp.Header().Set("X-Signature", hex.EncodeToString(signature))
		resp.Header().Set("X-Signature-Scope", signatureScopeResourceIdentifier)
	}

	return nil
}

// parseCORSAllowedOrigins splits the pipe-separated asset_corsAllowOrigins
// list, using the same convention as asset_centrifugeAllowOrigins. Each entry
// is normalised (see normalizeCORSOrigin) and validated; a malformed entry
// fails loudly at startup rather than being silently accepted or dropped.
func parseCORSAllowedOrigins(raw string) ([]string, error) {
	var (
		origins     []string
		invalidErrs []string
	)

	for _, origin := range strings.Split(raw, "|") {
		if origin = strings.TrimSpace(origin); origin == "" {
			continue
		}

		normalized, err := normalizeCORSOrigin(origin)
		if err != nil {
			invalidErrs = append(invalidErrs, fmt.Sprintf("%q (%v)", origin, err))
			continue
		}

		origins = append(origins, normalized)
	}

	if len(invalidErrs) > 0 {
		return nil, errors.NewConfigurationError(
			"[Asset] asset_corsAllowOrigins has invalid entries: %s",
			strings.Join(invalidErrs, ", "),
		)
	}

	return origins, nil
}

// normalizeCORSOrigin lower-cases the scheme and host and trims a trailing
// slash, so an operator typo like "HTTPS://Ops.Example.com/" still matches
// the canonical "https://ops.example.com" a browser sends. It rejects the
// literal "null" origin (never a legitimate operator origin) and any entry
// carrying a path, query or fragment: an origin is scheme+host[+port] only.
func normalizeCORSOrigin(origin string) (string, error) {
	if strings.EqualFold(origin, "null") {
		return "", errors.NewConfigurationError("the null origin can never be a legitimate operator origin")
	}

	u, err := url.Parse(origin)
	if err != nil {
		return "", err
	}

	if u.Scheme == "" || u.Host == "" {
		return "", errors.NewConfigurationError("must be an absolute origin (scheme://host[:port])")
	}

	if (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return "", errors.NewConfigurationError("must not include a path, query or fragment")
	}

	if u.User != nil {
		return "", errors.NewConfigurationError("must not include userinfo")
	}

	// Matching is exact, so a wildcard host could only match itself literally,
	// which no browser sends: refuse it rather than accept an entry that
	// silently matches nothing.
	if strings.Contains(u.Host, "*") {
		return "", errors.NewConfigurationError("must not contain a wildcard; list each origin exactly")
	}

	scheme := strings.ToLower(u.Scheme)
	host := strings.ToLower(u.Hostname())
	port := u.Port()

	// Browsers omit the scheme's default port from the Origin header, so keep it
	// out of the canonical form or the entry could never match.
	if (scheme == "https" && port == "443") || (scheme == "http" && port == "80") {
		port = ""
	}

	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}

	if port != "" {
		host += ":" + port
	}

	return scheme + "://" + host, nil
}

// assetCORSConfig builds the single CORS policy for the Asset listener.
//
// With an explicit allowlist, only those origins are matched and credentialed
// cross-origin responses are permitted. With an empty allowlist the legacy
// reflect-any behaviour is kept, but without credentials.
//
// This is not CSRF protection. Dropping credentials on the reflect-any path
// stops a hostile origin from reading a credentialed response via the
// browser's CORS fetch API, but a credentialed simple request (e.g. a
// no-cors POST with no custom headers from a hostile origin on the same
// site, which the SameSite=Strict cookie does not stop) still reaches the
// handler and still carries the operator's ambient cookie; the browser only
// withholds the response body from the attacker's script, not the request
// from the server. dashboard.AuthHandler.CheckAuth closes that by refusing a
// cookie-authenticated state-changing request from any origin other than the
// node's own or an allowlisted one.
func assetCORSConfig(allowedOrigins []string) middleware.CORSConfig {
	cfg := middleware.CORSConfig{
		AllowMethods: []string{http.MethodGet, http.MethodHead, http.MethodPut, http.MethodPatch, http.MethodPost, http.MethodDelete, http.MethodOptions},
		// X-CSRF-Token is the dashboard's header. It is listed here rather
		// than in a second, dashboard-only middleware because Echo's CORS
		// middleware terminates every preflight itself, so only the first
		// registered config is ever consulted for OPTIONS.
		AllowHeaders: []string{
			echo.HeaderOrigin, echo.HeaderContentType, echo.HeaderAccept,
			echo.HeaderAuthorization, echo.HeaderXRequestedWith, "X-CSRF-Token",
		},
		ExposeHeaders: []string{echo.HeaderContentLength, echo.HeaderContentType},
		MaxAge:        86400,
	}

	if len(allowedOrigins) == 0 {
		cfg.AllowOriginFunc = func(origin string) (bool, error) { return true, nil }
		return cfg
	}

	// Echo's AllowOrigins matching honours "*"/"?" globs, subdomain matching
	// and the literal "null", and grants Access-Control-Allow-Credentials to
	// anything it matches. An operator-supplied allowlist entry must only
	// ever match itself, so this is an exact set lookup instead.
	allowed := make(map[string]struct{}, len(allowedOrigins))
	for _, origin := range allowedOrigins {
		allowed[origin] = struct{}{}
	}

	cfg.AllowOriginFunc = func(origin string) (bool, error) {
		_, ok := allowed[origin]
		return ok, nil
	}
	cfg.AllowCredentials = true

	return cfg
}

// catchupTxsRoute is the peer-catchup POST that subtree validation uses to
// fetch a subtree's transactions. It is machine-to-machine protocol traffic:
// the catchup client never attaches dashboard credentials, so requiring them
// here would 401 every peer catching up from this node. It is governed by peer
// auth and the heavy rate limiter instead, and is exempt unconditionally.
const catchupTxsRoute = "/subtree/:hash/txs"

// postAuthMiddleware applies the dashboard POST credential check to POST routes
// under the API prefix, minus the peer-catchup route.
//
// It is installed on the root Echo instance rather than on the API group:
// echo.Group.Use copies the group's middleware into each route at registration
// time, so a Use call placed after the POST routes protects nothing.
func postAuthMiddleware(apiPrefix string, check echo.MiddlewareFunc) echo.MiddlewareFunc {
	catchupPath := apiPrefix + catchupTxsRoute

	return func(next echo.HandlerFunc) echo.HandlerFunc {
		guarded := check(next)

		return func(c echo.Context) error {
			path := c.Path()
			if c.Request().Method != http.MethodPost || !strings.HasPrefix(path, apiPrefix) || path == catchupPath {
				return next(c)
			}

			return guarded(c)
		}
	}
}

// customHTTPErrorHandler creates a custom error handler that logs all errors before returning them to the client
func customHTTPErrorHandler(logger ulogger.Logger, tSettings *settings.Settings) echo.HTTPErrorHandler {
	return func(err error, c echo.Context) {
		var (
			message = ""
			code    = http.StatusInternalServerError
		)

		// Extract error details if it's an Echo HTTP error
		var he *echo.HTTPError
		if errors.As(err, &he) {
			code = he.Code
			if msg, ok := he.Message.(string); ok {
				message = msg
			} else {
				message = fmt.Sprintf("%v", he.Message)
			}
		}

		// Handlers build this message from err.Error(), which splices in the
		// whole wrapped backend chain. Project it onto what a caller may see;
		// the full error still reaches the log line below, keyed by the same
		// correlation id the caller is handed.
		correlationID := ""
		if !tSettings.Asset.PublicErrorDetail {
			message, correlationID = publicErrorMessage(code, message)
		}

		// Log the error with the route pattern (c.Path()) rather than the
		// raw RequestURI. Error paths are precisely where query-string values
		// (tokens, search terms, etc.) should not leak into logs.
		logger.Errorf("[Asset HTTP] Error handling request [%s %s]: status=%d, correlation_id=%s, error=%v", c.Request().Method, c.Path(), code, correlationID, err)

		// Send JSON response if not already sent
		if !c.Response().Committed {
			if c.Request().Method == http.MethodHead {
				err = c.NoContent(code)
			} else {
				body := map[string]interface{}{
					"message": message,
				}
				if correlationID != "" {
					body["correlation_id"] = correlationID
				}

				err = c.JSON(code, body)
			}
			if err != nil {
				logger.Errorf("[Asset HTTP] Failed to send error response: %v", err)
			}
		}
	}
}

// otherHTTPMethod is the bucket for any method token outside knownHTTPMethods.
const otherHTTPMethod = "other"

// knownHTTPMethods bounds the Prometheus "method" label. net/http accepts any
// RFC 7230 token as a request method and histogram children are never evicted,
// so a raw method label is permanent, attacker-driven memory growth.
var knownHTTPMethods = map[string]struct{}{
	http.MethodGet:     {},
	http.MethodHead:    {},
	http.MethodPost:    {},
	http.MethodPut:     {},
	http.MethodPatch:   {},
	http.MethodDelete:  {},
	http.MethodConnect: {},
	http.MethodOptions: {},
	http.MethodTrace:   {},
}

// normalizeHTTPMethod maps a request method onto the bounded label domain.
func normalizeHTTPMethod(method string) string {
	if _, ok := knownHTTPMethods[method]; ok {
		return method
	}

	return otherHTTPMethod
}

// accessLogMiddleware logs every HTTP request with real client IP, duration, status,
// response size, and peer tier. It also records Prometheus histogram metrics.
func accessLogMiddleware(logger ulogger.Logger) echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			prometheusAssetHTTPInFlight.Inc()
			defer prometheusAssetHTTPInFlight.Dec()

			start := time.Now()

			err := next(c)
			if err != nil {
				// Invoke the error handler so the response status/size are finalized
				// before we read them for metrics and logging. Return nil afterward
				// to prevent Echo from invoking the error handler a second time.
				c.Error(err)
			}

			duration := time.Since(start)
			status := c.Response().Status
			size := c.Response().Size
			method := normalizeHTTPMethod(c.Request().Method) // bounded label domain, see normalizeHTTPMethod
			path := c.Path()                                  // route pattern, not full URI — keeps Prometheus cardinality bounded
			ip := c.RealIP()
			statusStr := strconv.Itoa(status)

			tier, _ := c.Get("peer_tier").(peerTier)

			prometheusAssetHTTPRequestDuration.WithLabelValues(method, path, statusStr).Observe(duration.Seconds())
			prometheusAssetHTTPResponseSize.WithLabelValues(method, path, statusStr).Observe(float64(size))

			// Log only the route pattern (already bounded for Prometheus). The raw
			// RequestURI is intentionally omitted to keep query-string values out
			// of the access log; any future endpoint adding sensitive query
			// parameters won't accidentally leak them here.
			//
			// Level is chosen by status so healthy traffic (2xx/3xx, including the
			// high-frequency /health probes) stays at DEBUG and does not flood the
			// logs; only client (4xx) and server (5xx) errors surface by default.
			const logFmt = "[Asset_http] %s %s client_ip=%s status=%d duration=%v size=%d tier=%s"
			switch {
			case status >= 500:
				logger.Errorf(logFmt, method, path, ip, status, duration, size, tier)
			case status >= 400:
				logger.Warnf(logFmt, method, path, ip, status, duration, size, tier)
			default:
				logger.Debugf(logFmt, method, path, ip, status, duration, size, tier)
			}

			return nil
		}
	}
}

// contentSecurityPolicy is the policy served with every asset-service response, including the
// built dashboard this binary serves (bitcoin-sv/teranode#4844). It is DEFENCE IN DEPTH, not a
// strict policy, and it must not be described as one:
//
//   - 'unsafe-inline' stays in script-src because the built dashboard carries three inline
//     <script> blocks (the pre-paint theme setter, font loading, and SvelteKit's bootstrap);
//     without it the dashboard breaks on first paint. That also means an inline `onerror=`
//     handler STILL FIRES.
//   - connect-src keeps https: and wss: because the dashboard is used to drive REMOTE teranode
//     instances. That also means a same-origin fetch() can still post data to an attacker origin.
//
// What it does buy: remote <script src> and import('https://...') are blocked, so the
// amplification step of a coinbase-borne payload is stopped and an attacker is confined to what
// fits in a coinbase; <object>/<embed>, <base> hijacking, remote form submission and framing are
// blocked too.
//
// Escaping at the dashboard's HTML sink is the actual fix for markup in peer-controlled fields;
// this is the second line.
//
// The request Host is deliberately NOT interpolated - that would put attacker-influenced input into
// a response header. That leaves the dashboard's own WebSocket, which it opens over ws:// when the
// dashboard itself is served over plain http (ui/dashboard/src/routes/api/config/websocket, which
// picks the scheme from the page's own protocol). Whether 'self' covers a same-origin ws:// URL is a
// CSP3 refinement rather than something the directive plainly says, so the scheme is named here
// instead of relied upon. Listing ws: costs nothing that connect-src has not already given away -
// https: and wss: are each equally unbounded, deliberately, because the dashboard is used to drive
// remote teranode instances.
//
// Keep this string in sync with ui/dashboard/src/hooks.server.ts, which carries the development
// copy, and with ui/dashboard/tests/csp.spec.ts, which asserts its behaviour in a real browser.
const contentSecurityPolicy = "default-src 'self'; " +
	"script-src 'self' 'unsafe-inline'; " +
	"style-src 'self' 'unsafe-inline'; " +
	"img-src 'self' data:; " +
	"font-src 'self' data:; " +
	"object-src 'none'; " +
	"base-uri 'self'; " +
	"form-action 'self'; " +
	"frame-ancestors 'none'; " +
	"connect-src 'self' https: wss: ws:"

// securityHeadersMiddleware adds security headers to all HTTP responses.
func securityHeadersMiddleware() echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			c.Response().Header().Set("X-Content-Type-Options", "nosniff")
			c.Response().Header().Set("X-Frame-Options", "DENY")
			c.Response().Header().Set("Strict-Transport-Security", "max-age=31536000; includeSubDomains")
			c.Response().Header().Set("Referrer-Policy", "strict-origin-when-cross-origin")
			// Emitted on /api/** and binary responses too, where it is inert. A skipper would be
			// more code, and more chances to get the predicate wrong, than the thing it avoids.
			// frame-ancestors duplicates X-Frame-Options above; both are kept, the latter for
			// older clients.
			c.Response().Header().Set("Content-Security-Policy", contentSecurityPolicy)

			return next(c)
		}
	}
}

// healthStatusOK and healthStatusUnavailable are the bodies /health returns
// when the dependency inventory is withheld.
const (
	healthStatusOK          = "OK"
	healthStatusUnavailable = "UNAVAILABLE"
)

// healthResponse projects the repository readiness result onto what the public
// /health route returns.
//
// The detail switch controls the body: the full inventory names every backing
// store and, when one is degraded, quotes its raw error, which hands an
// anonymous caller a map of the deployment exactly when it is weakest. The
// strict switch controls the status code: /health has always answered 200 and
// existing monitoring reads only that, so propagating the computed 503 is
// opt-in.
func healthResponse(tSettings *settings.Settings, readiness int, details string) (int, string) {
	status := http.StatusOK
	if tSettings.Asset.HealthStrictStatus {
		status = readiness
	}

	if tSettings.Asset.PublicHealthDetail {
		return status, details
	}

	if readiness == http.StatusOK {
		return status, healthStatusOK
	}

	return status, healthStatusUnavailable
}
