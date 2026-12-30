package p2p

// Package p2p provides peer-to-peer networking functionality for the Teranode system.
// It implements a robust distributed network for blockchain data propagation using libp2p.
//
// Key features include:
// - Decentralized peer discovery and management
// - Topic-based publish/subscribe for blocks, transactions, and control messages
// - Configurable ban management for misbehaving peers
// - Integration with blockchain and block validation services
// - Support for both public and private DHT networks
// - Websocket API for external connectivity
//
// The p2p service serves as a communication backbone for Teranode, connecting
// multiple nodes in a resilient network topology and facilitating efficient
// propagation of blockchain data across the network.

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	p2pMessageBus "github.com/bsv-blockchain/go-p2p-message-bus"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockchain/blockchain_api"
	"github.com/bsv-blockchain/teranode/services/p2p/p2p_api"
	"github.com/bsv-blockchain/teranode/services/p2p/peerregistry"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/clientip"
	"github.com/bsv-blockchain/teranode/util/expiringmap"
	"github.com/bsv-blockchain/teranode/util/health"
	"github.com/bsv-blockchain/teranode/util/kafka"
	kafkamessage "github.com/bsv-blockchain/teranode/util/kafka/kafka_message"
	"github.com/bsv-blockchain/teranode/util/rejectedtx"
	"github.com/bsv-blockchain/teranode/util/servicemanager"
	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

const logProcessingNotification = "[processBlockchainNotification] Processing %s notification: %s"

const (
	banActionAdd = "add" // Action constant for adding a ban

	// banSweepInterval is the periodic re-check of connected peers against the
	// IP ban list. Each new IP ban also queues an event-driven scan. Without a
	// libp2p connection gater, banned peers can redial between scans.
	banSweepInterval = 1 * time.Minute

	// Default values for peer map cleanup (reduced to prevent memory exhaustion)
	defaultPeerMapMaxSize         = 10000            // Maximum entries in peer maps (reduced from 100k)
	defaultPeerMapTTL             = 10 * time.Minute // Time-to-live for peer map entries (reduced from 30min)
	defaultPeerMapCleanupInterval = 1 * time.Minute  // Cleanup interval (reduced from 5min)
	protocolIDVersion             = "1.0.0"          // Protocol version identifier

	// defaultGossipHandlerConcurrency is the per-topic worker pool size used
	// when p2p_gossip_handler_concurrency is unset.
	defaultGossipHandlerConcurrency = 4

	// gossipKafkaPublishBuffer sizes the block/subtree producers' publish
	// channels. The gossip handlers use TryPublish, so a full channel is a
	// DROPPED announcement rather than backpressure — the buffer must absorb
	// ordinary producer latency (broker leader election, linger flush), not
	// just smooth a burst. Sized alongside the TryPublish switch on purpose:
	// the old 10-slot buffer was tuned for a blocking send that could only
	// delay, never lose.
	gossipKafkaPublishBuffer = 1000

	// syncCoordinatorStopTimeout is the sync coordinator's drain sub-budget
	// inside Server.Stop. Coordinator RPCs are bounded at defaultRPCTimeout
	// (5s), so a healthy drain completes well within it; the cap only bites
	// when a goroutine is wedged in a non-context-aware call, and it must be
	// well under the service manager's per-service stop budget so the Kafka
	// producer flushes later in Server.Stop still get usable time.
	syncCoordinatorStopTimeout = 10 * time.Second

	// maxGossipMessageSize is the ceiling every per-topic cap below must stay
	// at or under (guarded by TestTopicKindCaps_WithinGossipCeiling). Teranode
	// gossip payloads are small JSON announcements, realistically ~1KB, so
	// nothing legitimate comes near 10KB.
	//
	// The per-topic caps below are enforced before relay by the bus's topic
	// validators (gossipTopicValidators), and again in the topic handlers. The
	// pubsub wire limit is deliberately left at libp2p's 1MiB default: it
	// bounds whole RPC frames, and a frame over it resets the sending peer's
	// stream, so lowering it would drop traffic from peers on the default.
	maxGossipMessageSize = 10 * 1024 // 10KB

	// Per-topic size limits. Each topic's payload is well-bounded, so these are
	// kept tight to drop obvious abuse (e.g. multi-MB blobs) before JSON parsing
	// and to give us a clear ceiling per message type.
	//
	// Block / subtree messages carry: hash (64 chars), height, DataHub URL,
	// peer ID, 80B block header, client name. Realistic size is < 1KB. The
	// optional Coinbase field has never been populated by any Teranode version
	// and nothing consumes it, so block gets no extra headroom for it.
	maxBlockMessageSize   = maxGossipMessageSize
	maxSubtreeMessageSize = 8 * 1024 // 8KB
	// node_status messages are NodeStatusMessage JSON, realistically ~1KB. The
	// per-field bounds cap the raw string bytes at ~5KB, but json.Marshal
	// HTML-escapes some printable characters to six bytes each, so the
	// marshalled form of a pathological-yet-valid message can exceed the raw
	// sum; publishToNetwork therefore enforces these caps on every outbound
	// payload (topicKindCaps), so a local config that would be dropped by
	// peers fails loudly here instead.
	maxNodeStatusMessageSize = maxGossipMessageSize
	// rejected_tx messages carry: tx hash, reason string, peer ID. Our egress
	// truncates the reason to maxGossipReasonLen, but un-upgraded peers publish
	// the untruncated validator error chain, so keep headroom for those during
	// mixed-version operation.
	maxRejectedTxMessageSize = 8 * 1024 // 8KB

	// preAnnouncedBlockHashTTL bounds how long an entry survives in
	// preAnnouncedBlockHashes. It only needs to outlast the gap between
	// AddBlock and the SetBlockSubtreesSet call that follows it (block
	// assembly's mined-block path, and quick-validate/catchup's commitBlock) —
	// two back-to-back synchronous calls, normally well under a second. Kept
	// generous over that to tolerate load rather than tuned tight: an entry
	// living past its consuming BlockSubtreesSet notification only wastes a
	// slot until it expires, since the Block notification already announced
	// that hash correctly.
	preAnnouncedBlockHashTTL = 10 * time.Minute

	// preAnnouncedBlockHashMaxSize bounds preAnnouncedBlockHashes so a burst of
	// locally-mined or quick-validated blocks whose SetBlockSubtreesSet call is
	// slow to arrive cannot grow it without limit.
	preAnnouncedBlockHashMaxSize = 1024
)

// peerMapEntry stores peer information with timestamp for TTL tracking
type peerMapEntry struct {
	peerID    string
	timestamp time.Time
}

// Server represents the P2P server instance and implements the P2P service functionality.
// It is the main entry point for the p2p service and coordinates all peer-to-peer communication.
// The Server manages topics, subscriptions, message propagation, and peer lifecycle management.
//
// Server integrates with multiple Teranode components, including the blockchain service
// for retrieving block data and the block validation service for verifying incoming blocks.
// It implements both HTTP and gRPC interfaces for external communication and control.
//
// Concurrency notes:
// - The Server uses multiple goroutines for handling different topics and events
// - Network I/O operations are performed asynchronously
// - Ban management is thread-safe across connections
type Server struct {
	p2p_api.UnimplementedPeerServiceServer
	P2PClient                         p2pMessageBus.P2PClient   // The P2P network client
	logger                            ulogger.Logger            // Logger instance for the server
	settings                          *settings.Settings        // Configuration settings
	bitcoinProtocolVersion            string                    // Bitcoin protocol identifier
	blockchainClient                  blockchain.ClientI        // Client for blockchain interactions
	blockAssemblyClient               blockassembly.ClientI     // Client for block assembly operations
	AssetHTTPAddressURL               string                    // HTTP address URL for assets
	PropagationURL                    string                    // URL for peers to use for propagating txs (defaults to AssetHTTPAddressURL)
	e                                 *echo.Echo                // Echo server instance
	httpServeErr                      atomic.Pointer[error]     // Unexpected exit error of the HTTP serve goroutine; surfaced via Health
	notificationCh                    chan *notificationMsg     // Channel for notifications
	rejectedTxKafkaConsumerClient     kafka.KafkaConsumerGroupI // Kafka consumer for rejected transactions
	invalidBlocksKafkaConsumerClient  kafka.KafkaConsumerGroupI // Kafka consumer for invalid blocks
	invalidSubtreeKafkaConsumerClient kafka.KafkaConsumerGroupI // Kafka consumer for invalid subtrees
	subtreeKafkaProducerClient        kafka.KafkaAsyncProducerI // Kafka producer for subtrees
	blocksKafkaProducerClient         kafka.KafkaAsyncProducerI // Kafka producer for blocks
	banList                           BanListI                  // List of banned peers
	banChan                           chan BanEvent             // Channel for ban events
	gCtx                              context.Context
	blockTopicName                    string
	subtreeTopicName                  string
	rejectedTxTopicName               string
	invalidSubtreeTopicName           string                         // Kafka topic for invalid subtrees
	nodeStatusTopicName               string                         // pubsub topic for node status messages
	topicPrefix                       string                         // Chain identifier prefix for topic validation
	blockPeerMap                      cappedPeerMap                  // Which peer sent each block (canonical hash -> peerMapEntry); insert-capped, issue 1409
	subtreePeerMap                    cappedPeerMap                  // Which peer ANNOUNCED each subtree via gossip, not necessarily who served its bytes (canonical hash -> peerMapEntry); insert-capped, issue 1409
	reportedInvalidBlocks             cappedPeerMap                  // Invalid blocks already scored (canonical hash -> scoring record); dedupes at-least-once Kafka redelivery so one invalid block is scored once per TTL, not once per delivery
	blockSeenHashes                   seenHashCache                  // Block hashes already announced within the TTL; suppresses replayed announcements before the Kafka publish
	subtreeSeenHashes                 seenHashCache                  // Subtree hashes already announced within the TTL; suppresses replayed announcements before the Kafka publish
	rejectedTxEgress                  rejectedTxEgressGate           // Rate limit + per-txid dedup on the re-broadcast of internally rejected transactions
	lastAnnouncedBlockHash            atomic.Pointer[chainhash.Hash] // Most recently gossiped tip; suppresses the consecutive re-announcements a blockchain-subscription reconnect replays
	lastAnnouncedSubtreeHash          atomic.Pointer[chainhash.Hash] // Most recently gossiped subtree, same consecutive-duplicate guard as lastAnnouncedBlockHash
	// preAnnouncedBlockHashes records hashes announceBlock already announced
	// via NotificationType_Block because their subtrees were already set at add
	// time; handleBlockSubtreesSetNotification consumes an entry to skip the
	// second, BlockSubtreesSet-triggered announcement of the same hash instead
	// of gossiping it twice. See announceBlock's comments for why this cannot
	// affect the lastAnnouncedBlockHash reorg-away-and-back case. Entries expire
	// on their own (preAnnouncedBlockHashTTL) as a memory bound for the case
	// SetBlockSubtreesSet's notification never arrives; correctness does not
	// depend on the TTL length, only the map's memory bound does.
	preAnnouncedBlockHashes *expiringmap.ExpiringMap[chainhash.Hash, struct{}]
	connectedPeersProbe     atomic.Pointer[peersProbe]     // Briefly cached "any peer connected" answer for the sender guards; GetPeers walks every connection and subtrees announce constantly
	startTime               time.Time                      // Server start time for uptime calculation
	peerRegistry            blockchain.PeerRegistryClientI // gRPC client for the centralized peer registry hosted by the blockchain service
	peerSelector            *PeerSelector                  // Stateless peer selection logic
	syncCoordinator         *SyncCoordinator               // Orchestrates sync operations
	syncConnectionTimes     sync.Map                       // Map to track when we first connected to each sync peer (peerID -> timestamp)

	// Cleanup configuration
	peerMapCleanupTicker *time.Ticker  // Ticker for periodic cleanup of peer maps
	peerMapTTL           time.Duration // Time-to-live for peer map entries; the size cap lives in cappedPeerMap.maxSize

	// liveConnCache caches, per peer ID, whether the peer had an open libp2p
	// connection when last checked (liveConnCacheEntry, expires after
	// reputationCacheTTL). Written by isPeerIPBanned's existing GetPeers walk
	// and by hasLiveConnection on a miss; updatePeerLastMessageTime consults
	// it so gossip-relayed publishers are never marked IsConnected while a
	// freshly connected neighbour is flagged on its first message.
	// reconcileInFlight keeps ticker-driven reconcile passes from piling up
	// when the registry is slow.
	liveConnCache     sync.Map
	reconcileInFlight atomic.Bool

	invalidPolicyWarnOnce sync.Once // Emits the invalid-fee-policy warning at most once per process to avoid log spam

	wsTimeouts *wsTimeouts // Test-only override of the /p2p-ws keepalive parameters (nil = defaults)

	// staticURLCheckOnce evaluates the once-assigned outbound URL config
	// (AssetHTTPAddressURL, PropagationURL) against the gossip bounds and SSRF
	// rules a single time, caching the verdicts below. The publishers run every
	// ~10s (node_status) and per announcement (block/subtree), so re-validating
	// — and re-logging — a value that cannot change without a restart would
	// spam the logs on the committed defaults (localhost asset_httpAddress)
	// and bury real signals; same rationale as invalidPolicyWarnOnce.
	staticURLCheckOnce sync.Once
	assetURLErr        error // non-nil: AssetHTTPAddressURL breaches gossip bounds or receivers' SSRF checks
	propagationURLErr  error // non-nil: PropagationURL breaches gossip bounds

	// latestNodeStatus caches the most recent node status computed by
	// getNodeStatusMessage (refreshed every publish tick and on best-block
	// changes) so new websocket clients can be served without a blockchain
	// gRPC round-trip on the shared notification-processor goroutine.
	// The stored message is marshaled concurrently by multiple goroutines:
	// a notificationMsg must never be mutated after being stored or published.
	latestNodeStatus atomic.Pointer[notificationMsg]

	// ipBanCache is a short-lived cache of "is this peer's IP banned" lookups
	// used by shouldSkipBannedPeer, avoiding a GetPeers scan per gossip message.
	ipBanCache sync.Map // peerID string -> ipBanCacheEntry
	// reputationCache is a short-lived cache of peer reputation scores used by
	// shouldSkipUnhealthyPeer to avoid a gRPC round-trip per pubsub message.
	// Entries expire after reputationCacheTTL; misses fall back to the registry.
	reputationCache sync.Map // peerID string -> reputationCacheEntry
	// banStatusCache is a short-lived cache of registry IsPeerBanned lookups
	// used by shouldSkipBannedPeer, avoiding a gRPC round-trip per gossip
	// message. Entries expire after reputationCacheTTL; local ban transitions
	// (onPeerBanned) overwrite the entry immediately.
	banStatusCache sync.Map // peerID string -> banStatusCacheEntry
	// registryBatcher coalesces the per-message peer-registry writes from the
	// gossip handlers into one batch of RPCs per peer per flush interval. Nil
	// in tests that construct Server directly; helpers then fall back to
	// synchronous registry calls.
	registryBatcher *peerRegistryBatcher
	// localHeightCache is a short-lived cache of the local best height used by
	// getLocalHeight, avoiding a blockchain gRPC round-trip per gossip message.
	localHeightCache atomic.Pointer[localHeightCacheEntry]
	// catchupMaliciousLastCharge throttles the ban-score charge applied by
	// RecordCatchupMalicious to one per peer per catchupMaliciousChargeWindow.
	// A single misbehaving block is reported through several catchup paths in
	// the same cycle; without the throttle one offense would accumulate points
	// from each path and cross the ban threshold on its own. Guarded by
	// catchupMaliciousChargeMu; lazily initialized so tests that construct
	// Server directly work.
	catchupMaliciousChargeMu   sync.Mutex
	catchupMaliciousLastCharge map[string]time.Time
}

// privateIPColocationWhitelist returns local-network ranges for exemption from the
// GossipSub IP-colocation penalty. Deployments that deliberately allow private IPs
// (local/test clusters) run many nodes behind one IP; without the exemption the
// peers above the colocation threshold on that IP would be permanently
// mesh-ineligible.
func privateIPColocationWhitelist() []*net.IPNet {
	// Loopback, RFC1918, RFC6598 shared space, IPv4 link-local, IPv6 ULA and
	// IPv6 link-local: the ranges a local/test cluster can legitimately share.
	cidrs := []string{
		"127.0.0.0/8", "10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16",
		"100.64.0.0/10", "169.254.0.0/16",
		"::1/128", "fc00::/7", "fe80::/10",
	}

	nets := make([]*net.IPNet, 0, len(cidrs))
	for _, cidr := range cidrs {
		_, n, err := net.ParseCIDR(cidr)
		if err != nil {
			// The list is constant: a parse failure is a programming error, and
			// silently skipping it would reintroduce the penalty this exists to prevent.
			panic(fmt.Sprintf("privateIPColocationWhitelist: bad constant CIDR %q: %v", cidr, err))
		}
		nets = append(nets, n)
	}

	return nets
}

// bsvaBootstrapDomain is the BSVA-managed DNS zone behind the committed
// p2p_bootstrap_peers default (/dnsaddr/${network}.bootstrap.teranode.bsvb.tech).
const bsvaBootstrapDomain = "bootstrap.teranode.bsvb.tech"

// isRegtest reports whether the node runs on regtest, a local chain with no
// public network to join.
func isRegtest(tSettings *settings.Settings) bool {
	return tSettings.ChainCfgParams != nil && tSettings.ChainCfgParams.Name == chaincfg.RegressionNetParams.Name
}

// isBSVABootstrapPeer reports whether addr is a /dnsaddr/ entry in the
// BSVA-managed bootstrap zone. Unparseable entries are not matched: the message
// bus logs and skips them itself.
func isBSVABootstrapPeer(addr string) bool {
	maddr, err := ma.NewMultiaddr(addr)
	if err != nil {
		return false
	}

	host, err := maddr.ValueForProtocol(ma.P_DNSADDR)
	if err != nil {
		return false
	}

	host = strings.TrimSuffix(strings.ToLower(host), ".")

	return host == bsvaBootstrapDomain || strings.HasSuffix(host, "."+bsvaBootstrapDomain)
}

// bootstrapPeersForNetwork returns the configured bootstrap peers, minus any
// BSVA-managed bootstrap entries on regtest. The committed default is templated
// from ${network}, so a regtest node would otherwise try to resolve
// regtest.bootstrap.teranode.bsvb.tech: BSVA publishes no such record.
// Operator-supplied peers are kept so private multi-node regtest clusters can
// still bootstrap.
func bootstrapPeersForNetwork(logger ulogger.Logger, tSettings *settings.Settings) []string {
	peers := tSettings.P2P.BootstrapPeers
	if !isRegtest(tSettings) {
		return peers
	}

	kept := make([]string, 0, len(peers))
	for _, p := range peers {
		if isBSVABootstrapPeer(p) {
			logger.Infof("[p2p] skipping BSVA bootstrap peer %s on regtest", p)
			continue
		}

		kept = append(kept, p)
	}

	return kept
}

// buildP2PMessageBusConfig maps Teranode P2P settings onto the message bus config.
//
// GossipSub mesh protection: peer scoring penalizes IP-colocated Sybil swarms and
// protocol misbehaviour (GRAFT flooding, broken IWANT promises). Static and bootstrap
// peers are exempt: the bus registers them as GossipSub direct peers. Peer exchange is
// inverted here because the settings key is expressed as an enable flag while the bus
// config expresses it as a disable flag. PX enabled without scoring is the
// spec-violating state this wiring exists to eliminate, so it is a configuration error.
//
// AllowedPublisherIDs, when set, is passed straight through to the bus, which filters
// pubsub message authorship against it. This is global across every subscribed topic
// (block, subtree, node status, rejected tx), not just block and subtree: a
// non-allowlisted peer's messages on all four are silently dropped before delivery.
// Because node status is included, a filtered peer stops being registered or
// refreshed by incoming messages. That only removes it from the peer registry and
// the /p2p-ws monitoring feed immediately if it was never registered before the
// allowlist took effect: a pre-existing entry stays, and reconcileConnectionStates
// keeps it flagged connected off live libp2p connectivity regardless of pubsub
// filtering, until p2p_peer_registry_ttl (default 24h) evicts it. That consequence
// is accepted, not worked around here - see the field's settings doc.
func buildP2PMessageBusConfig(logger ulogger.Logger, tSettings *settings.Settings, privKey crypto.PrivKey, protocolVersion, dhtMode string, advertiseAddresses []string) (p2pMessageBus.Config, error) {
	if tSettings.P2P.EnablePeerExchange && !tSettings.P2P.EnablePeerScoring {
		return p2pMessageBus.Config{}, errors.NewConfigurationError("p2p_enable_peer_exchange requires p2p_enable_peer_scoring (gossipsub v1.1 pairs PX with scoring); disable peer exchange or enable scoring")
	}

	conf := p2pMessageBus.Config{
		PrivateKey:          privKey,
		Name:                tSettings.ClientName,
		Logger:              logger,
		PeerCacheFile:       p2pCacheFilePath(tSettings.P2P.PeerCacheDir),
		BootstrapPeers:      bootstrapPeersForNetwork(logger, tSettings),
		StaticPeers:         tSettings.P2P.StaticPeers,
		AllowedPublisherIDs: tSettings.P2P.AllowedPublisherIDs,
		ProtocolVersion:     protocolVersion,
		DHTMode:             dhtMode,
		DHTCleanupInterval:  tSettings.P2P.DHTCleanupInterval,
		EnableNAT:           tSettings.P2P.EnableNAT,
		EnableMDNS:          tSettings.P2P.EnableMDNS,
		AllowPrivateIPs:     tSettings.P2P.AllowPrivateIPs,
		EnablePeerScoring:   tSettings.P2P.EnablePeerScoring,
		DisablePeerExchange: !tSettings.P2P.EnablePeerExchange,
	}

	// An empty bootstrap list otherwise falls back to the public IPFS bootstrap
	// peers; regtest must never dial, relay through or join the DHT of those.
	conf.DisableDefaultBootstrapPeers = isRegtest(tSettings)

	if err := applyConnectionLimits(&conf, tSettings.P2P); err != nil {
		return p2pMessageBus.Config{}, err
	}

	if tSettings.P2P.EnablePeerScoring {
		params := p2pMessageBus.DefaultPeerScoreParams()
		if t := tSettings.P2P.PeerScoreIPColocationThreshold; t > 0 {
			params.IPColocationFactorThreshold = t
		}
		// When private IPs are deliberately allowed, exempt local-network ranges from
		// the IP-colocation penalty so multi-node local/test clusters behind one IP
		// stay mesh-eligible.
		if tSettings.P2P.AllowPrivateIPs {
			params.IPColocationFactorWhitelist = privateIPColocationWhitelist()
		}

		thresholds := p2pMessageBus.DefaultPeerScoreThresholds()
		// Penalty-only params cap every score at 0, so a positive threshold means
		// "never accept PX". Until per-topic delivery scoring can lift honest peers
		// above 0, refuse attacker-supplied peer records outright: pxConnect dials
		// mark those peers outbound, which bypasses gossipsub's Dhi graft refusal
		// and satisfies the Dout quota - the strongest half of the Sybil attack.
		thresholds.AcceptPXThreshold = 1

		conf.PeerScoreParams = params
		conf.PeerScoreThresholds = thresholds

		// Observability: scoring failure modes are silent (a peer below 0 is never
		// grafted; below the graylist threshold its gossip is ignored), so log any
		// negatively-scored peers with the worst offender for attribution. Warn only
		// on transition or material change - a persistent graylisted swarm must not
		// produce a warn line on every inspection tick.
		graylistThreshold := thresholds.GraylistThreshold
		var inspectMu sync.Mutex
		var lastGraylisted int
		var lastWorstPeer peer.ID
		conf.PeerScoreInspect = func(snapshots map[peer.ID]*pubsub.PeerScoreSnapshot) {
			var negative, graylisted int
			var worst float64
			var worstPeer peer.ID
			for pid, snap := range snapshots {
				if snap == nil || snap.Score >= 0 {
					continue
				}
				negative++
				if snap.Score <= worst {
					worst = snap.Score
					worstPeer = pid
				}
				if snap.Score < graylistThreshold {
					graylisted++
				}
			}

			inspectMu.Lock()
			changed := graylisted != lastGraylisted || worstPeer != lastWorstPeer
			lastGraylisted, lastWorstPeer = graylisted, worstPeer
			inspectMu.Unlock()

			if graylisted > 0 && changed {
				logger.Warnf("[p2p] gossipsub peer scores: %d negative, %d graylisted, worst %s score %.0f", negative, graylisted, worstPeer, worst)
			} else if negative > 0 {
				logger.Debugf("[p2p] gossipsub peer scores: %d negative, %d graylisted, worst %s score %.0f", negative, graylisted, worstPeer, worst)
			}
		}

		logger.Infof("[p2p] gossipsub peer scoring enabled: ip-colocation weight %.0f threshold %d (whitelisted ranges %d), graylist %.0f, acceptPX %.0f, peer exchange %v",
			params.IPColocationFactorWeight, params.IPColocationFactorThreshold,
			len(params.IPColocationFactorWhitelist), thresholds.GraylistThreshold,
			thresholds.AcceptPXThreshold, tSettings.P2P.EnablePeerExchange)
	} else {
		logger.Warnf("[p2p] gossipsub peer scoring DISABLED (p2p_enable_peer_scoring=false), peer exchange %v", tSettings.P2P.EnablePeerExchange)
	}

	// The listen port is independent of what the node announces. Leaving Port
	// zero makes the bus bind a random ephemeral port that changes on every
	// restart, so every firewall rule and port mapping written for p2p_port
	// points at nothing.
	conf.Port = tSettings.P2P.Port

	if len(advertiseAddresses) > 0 {
		conf.AnnounceAddrs = advertiseAddresses
	}

	return conf, nil
}

// resolveAdvertiseAddresses decides which addresses, if any, the node announces
// to peers. An empty result leaves announcement to libp2p, which advertises the
// interface addresses it actually bound (private ones included) and whatever
// public address peers observe via Identify.
//
// The listen addresses are deliberately never announced: the bus only supports
// wildcard binds, and a wildcard is not a dialable address. That also means
// SharePrivateAddresses currently has no effect on what is announced; the bus
// offers no address filter short of a full AnnounceAddrs override.
func resolveAdvertiseAddresses(logger ulogger.Logger, tSettings *settings.Settings) []string {
	switch {
	case tSettings.P2P.ListenMode == settings.ListenModeSilent:
		// Silent mode: no explicit announce addresses. Discoverability is
		// removed by disabling the DHT (see NewServer), not by this branch.
		if len(tSettings.P2P.AdvertiseAddresses) > 0 {
			logger.Infof("[silent mode] p2p_advertise_addresses %v suppressed - nothing is announced in silent mode", tSettings.P2P.AdvertiseAddresses) // urlsafe: libp2p multiaddrs, which have no userinfo
		} else {
			logger.Infof("[silent mode] no advertise addresses announced")
		}
		return nil
	case len(tSettings.P2P.AdvertiseAddresses) > 0:
		logger.Infof("Using configured advertise addresses: %v", tSettings.P2P.AdvertiseAddresses) // urlsafe: libp2p multiaddrs, which have no userinfo
		return tSettings.P2P.AdvertiseAddresses
	default:
		logger.Infof("No advertise addresses configured - libp2p will advertise every bound interface address (private ones included) and the public address observed by peers; p2p_share_private_addresses=%v has no effect on this", tSettings.P2P.SharePrivateAddresses) // urlsafe: a bool
		return nil
	}
}

// NewServer creates a new P2P server instance with the provided configuration and dependencies.
// It initializes the core components of the P2P service including the network node, topic subscriptions,
// ban management, and integration with external services.
//
// Parameters:
// - ctx: The parent context for lifecycle management
// - logger: Logging interface for all P2P operations
// - tSettings: Configuration settings containing network topology and behavior parameters
// - blockchainClient: Client for retrieving and querying blockchain data
// - rejectedTxKafkaConsumerClient: Kafka consumer client for receiving rejected transaction notifications
// - invalidBlocksKafkaConsumerClient: Kafka consumer client for receiving invalid block notifications
// - invalidSubtreeKafkaConsumerClient: Kafka consumer client for receiving invalid subtree notifications
// - subtreeKafkaProducerClient: Kafka producer client for publishing subtree data
// - blocksKafkaProducerClient: Kafka producer client for publishing block data
//
// Returns a configured Server instance ready to be initialized and started, or an error if configuration
// validation fails or any dependencies cannot be properly initialized.

// p2pCacheFilePath returns the path for the libp2p peer-cache file. This is
// separate from the Teranode peer registry (now owned by the blockchain
// service); the libp2p library uses this file for its own peer-address cache
// to speed up reconnects after restarts.
func p2pCacheFilePath(configuredDir string) string {
	dir := configuredDir
	if dir == "" {
		dir = "."
	}
	return filepath.Join(dir, "p2p_peers.json")
}

func NewServer(
	ctx context.Context,
	logger ulogger.Logger,
	tSettings *settings.Settings,
	blockchainClient blockchain.ClientI,
	peerRegistryClient blockchain.PeerRegistryClientI,
	blockAssemblyClient blockassembly.ClientI,
	rejectedTxKafkaConsumerClient kafka.KafkaConsumerGroupI,
	invalidBlocksKafkaConsumerClient kafka.KafkaConsumerGroupI,
	invalidSubtreeKafkaConsumerClient kafka.KafkaConsumerGroupI,
	subtreeKafkaProducerClient kafka.KafkaAsyncProducerI,
	blocksKafkaProducerClient kafka.KafkaAsyncProducerI,
) (*Server, error) {
	logger.Debugf("Creating P2P service")

	initPrometheusMetrics()

	p2pPort := tSettings.P2P.Port
	if p2pPort == 0 {
		return nil, errors.NewConfigurationError("p2p_port not set in config")
	}

	// go-p2p-message-bus always binds 0.0.0.0 and :: on p2pPort. Reject any
	// listen address that asks for something else rather than ignoring it: an
	// operator who narrowed the bind to one interface must not be left believing
	// it took effect.
	if err := settings.ValidateP2PListenAddresses(tSettings.P2P.ListenAddresses, p2pPort); err != nil {
		return nil, err
	}

	if tSettings.ChainCfgParams.TopicPrefix == "" {
		return nil, errors.NewConfigurationError("missing config ChainCfgParams.TopicPrefix")
	}
	topicPrefix := tSettings.ChainCfgParams.TopicPrefix

	blockTopic := tSettings.P2P.BlockTopic
	if blockTopic == "" {
		return nil, errors.NewConfigurationError("p2p_block_topic not set in config")
	}

	subtreeTopic := tSettings.P2P.SubtreeTopic
	if subtreeTopic == "" {
		return nil, errors.NewConfigurationError("p2p_subtree_topic not set in config")
	}

	rejectedTxTopic := tSettings.P2P.RejectedTxTopic
	if rejectedTxTopic == "" {
		return nil, errors.NewConfigurationError("p2p_rejected_tx_topic not set in config")
	}

	nodeStatusTopic := tSettings.P2P.NodeStatusTopic
	if nodeStatusTopic == "" {
		nodeStatusTopic = "node_status" // Default value for backward compatibility
	}

	topicNames := map[topicKind]string{
		topicKindBlock:      fmt.Sprintf("%s-%s", topicPrefix, blockTopic),
		topicKindSubtree:    fmt.Sprintf("%s-%s", topicPrefix, subtreeTopic),
		topicKindRejectedTx: fmt.Sprintf("%s-%s", topicPrefix, rejectedTxTopic),
		topicKindNodeStatus: fmt.Sprintf("%s-%s", topicPrefix, nodeStatusTopic),
	}

	listenMode := tSettings.P2P.ListenMode
	if listenMode != settings.ListenModeFull && listenMode != settings.ListenModeListenOnly && listenMode != settings.ListenModeSilent {
		return nil, errors.NewConfigurationError("listen_mode must be one of '%s', '%s', or '%s' (got '%s')", settings.ListenModeFull, settings.ListenModeListenOnly, settings.ListenModeSilent, listenMode)
	}

	// Surface blacklist entries with no parseable host: they can only ever
	// match an announcement byte-for-byte, so the operator almost certainly
	// misconfigured them. Warn loudly instead of leaving the entry silently inert.
	for blocked := range tSettings.SubtreeValidation.BlacklistedBaseURLs {
		if blacklistEntryHost(blocked) == "" {
			logger.Warnf("[P2P] blacklisted base URL %q has no parseable host and will only match announcements exactly equal to it", blocked)
		}
	}

	banlist, banChan, err := GetBanList(ctx, logger, tSettings)
	if err != nil {
		return nil, errors.NewServiceError("error getting banlist", err)
	}

	privateKey := tSettings.P2P.PrivateKey

	// Attempt to get the private key if not provided in settings
	// The private key can come from:
	// 1. tSettings.P2P.PrivateKey (already loaded from config/environment)
	// 2. Read from p2p.key file
	// 3. Generate new key and save to p2p.key file
	if privateKey == "" {
		// Derive the key file path from the same directory as the p2p cache.
		keyFilePath := filepath.Join(filepath.Dir(p2pCacheFilePath(tSettings.P2P.PeerCacheDir)), "p2p.key")

		if keyData, err := os.ReadFile(keyFilePath); err == nil {
			// File exists, use its content
			privateKey = strings.TrimSpace(string(keyData))
			logger.Infof("[P2P] Loaded private key from file: %s", keyFilePath)
		} else if os.IsNotExist(err) {
			// File doesn't exist, generate new key and save it
			logger.Infof("[P2P] Private key not found, generating new key...")

			// Generate a new Ed25519 private key for libp2p
			privKey, _, err := crypto.GenerateKeyPair(crypto.Ed25519, -1)
			if err != nil {
				return nil, errors.NewServiceError("failed to generate P2P private key", err)
			}

			// Get raw bytes for the hex format (private + public)
			rawPriv, err := privKey.Raw()
			if err != nil {
				return nil, errors.NewServiceError("failed to get raw private key bytes", err)
			}

			pubKey := privKey.GetPublic()
			rawPub, err := pubKey.Raw()
			if err != nil {
				return nil, errors.NewServiceError("failed to get raw public key bytes", err)
			}

			// Combine private (32 bytes) + public (32 bytes) = 64 bytes total
			ed25519Key := append(rawPriv, rawPub...)
			privateKey = hex.EncodeToString(ed25519Key)

			// Ensure the directory exists before attempting to write the key file
			if err := os.MkdirAll(filepath.Dir(keyFilePath), 0o755); err != nil {
				logger.Errorf("[P2P] Failed to create directory for private key %s: %v", keyFilePath, err)
				return nil, errors.NewServiceError(fmt.Sprintf("failed to create directory for private key %s", keyFilePath), err)
			}
			if err := os.WriteFile(keyFilePath, []byte(privateKey), 0600); err != nil {
				logger.Errorf("[P2P] Failed to save private key to file %s: %v", keyFilePath, err)
				return nil, errors.NewServiceError(fmt.Sprintf("failed to save private key to file %s", keyFilePath), err)
			}

			logger.Infof("[P2P] Generated and saved new P2P private key to file: %s", keyFilePath)
		} else {
			// Some other error reading the file
			return nil, errors.NewServiceError(fmt.Sprintf("error reading private key file %s", keyFilePath), err)
		}
	}

	advertiseAddresses := resolveAdvertiseAddresses(logger, tSettings)

	// Construct the full Bitcoin protocol ID with version and network topic prefix
	// This ensures we only connect to peers on the same network (e.g. mainnet/testnet)
	// The format results in "teranode/bitcoin/<network>/<protocolIDVersion>"
	bitcoinProtocolVersion := fmt.Sprintf("/teranode/bitcoin/%s/%s", tSettings.ChainCfgParams.Name, protocolIDVersion)

	// Decode the hex-encoded private key into standard crypto library privkey
	privDecoded, err := hex.DecodeString(privateKey)
	if err != nil {
		return nil, errors.NewServiceError("failed to decode key", err)
	}
	privKey, err := crypto.UnmarshalEd25519PrivateKey(privDecoded)
	if err != nil {
		return nil, errors.NewServiceError("failed to unmarshal key", err)
	}

	// Set the HTTP request signer so all outgoing peer HTTP requests (block/subtree fetches)
	// include authentication headers for rate limit exemption on the receiving asset service.
	util.SetHTTPRequestSigner(util.NewEd25519RequestSigner(privKey))

	// In silent mode, DHT is disabled entirely so the node is not discoverable via DHT.
	dhtMode := tSettings.P2P.DHTMode
	if listenMode == settings.ListenModeSilent {
		dhtMode = "off"
		logger.Infof("[silent mode] DHT disabled - node will not participate in peer discovery")
	}

	conf, err := buildP2PMessageBusConfig(logger, tSettings, privKey, bitcoinProtocolVersion, dhtMode, advertiseAddresses)
	if err != nil {
		return nil, err
	}

	conf.TopicValidators = gossipTopicValidators(topicNames)

	p2pClient, err := p2pMessageBus.NewClient(conf)
	if err != nil {
		return nil, errors.NewServiceError("failed to create p2p client", err)
	}
	// The bus logs the addresses libp2p actually bound ("Listening on: ...")
	// through our logger. The node learns its external address via libp2p's
	// Identify protocol when peers connect and tell us what address they see us from.
	logger.Infof("P2P node created successfully on port %d", conf.Port)

	p2pServer := &Server{
		P2PClient:              p2pClient,
		logger:                 logger,
		settings:               tSettings,
		bitcoinProtocolVersion: bitcoinProtocolVersion,
		notificationCh:         make(chan *notificationMsg, 1_000),
		blockchainClient:       blockchainClient,
		blockAssemblyClient:    blockAssemblyClient,

		banChan: banChan,
		banList: banlist,

		rejectedTxKafkaConsumerClient:     rejectedTxKafkaConsumerClient,
		invalidBlocksKafkaConsumerClient:  invalidBlocksKafkaConsumerClient,
		invalidSubtreeKafkaConsumerClient: invalidSubtreeKafkaConsumerClient,
		subtreeKafkaProducerClient:        subtreeKafkaProducerClient,
		blocksKafkaProducerClient:         blocksKafkaProducerClient,
		gCtx:                              ctx,
		blockTopicName:                    topicNames[topicKindBlock],
		subtreeTopicName:                  topicNames[topicKindSubtree],
		rejectedTxTopicName:               topicNames[topicKindRejectedTx],
		invalidSubtreeTopicName:           tSettings.Kafka.InvalidSubtrees,
		nodeStatusTopicName:               topicNames[topicKindNodeStatus],
		topicPrefix:                       topicPrefix,
		startTime:                         time.Now(),
		preAnnouncedBlockHashes:           expiringmap.New[chainhash.Hash, struct{}](preAnnouncedBlockHashTTL).WithMaxSize(preAnnouncedBlockHashMaxSize),
	}

	initPrometheusMetrics()

	p2pServer.applyPeerMapLimits(tSettings)

	// Use the centralized peer registry hosted by the blockchain service.
	// Loading, persistence, ban scoring, and TTL/LRU eviction all live there now.
	p2pServer.peerRegistry = peerRegistryClient
	if peerRegistryClient != nil {
		// Clamp to the default: <= 0 would select the batcher's synchronous
		// test mode, which serializes every gossip handler on one mutex.
		batchInterval := tSettings.P2P.PeerRegistryBatchInterval
		if batchInterval <= 0 {
			batchInterval = defaultRegistryBatchInterval
		}
		p2pServer.registryBatcher = newPeerRegistryBatcher(ctx, logger, peerRegistryClient, batchInterval)
	}
	p2pServer.peerSelector = NewPeerSelector(logger, tSettings)

	p2pServer.syncCoordinator = NewSyncCoordinator(
		ctx,
		logger,
		tSettings,
		p2pServer.peerRegistry,
		p2pServer.peerSelector,
		blockchainClient,
		p2pServer.blocksKafkaProducerClient,
	)

	// Set local height callback for sync coordinator
	p2pServer.syncCoordinator.SetGetLocalHeightCallback(p2pServer.getLocalHeight)

	return p2pServer, nil
}

// Health performs health checks on the P2P server and its dependencies.
// This method implements the standard Teranode health check interface used by the service manager
// and monitoring systems to verify that the P2P service is operational.
//
// When checkLiveness is true, it only verifies that the service process is responsive.
// When checkLiveness is false, it performs deeper checks including dependency status.
//
// Returns:
// - HTTP status code (200 for healthy, 503 for unhealthy)
// - Status message describing the health state
// - Error details if any issues were encountered during the health check
func (s *Server) Health(ctx context.Context, checkLiveness bool) (int, string, error) {
	if checkLiveness {
		// Add liveness checks here. Don't include dependency checks.
		// If the service is stuck return http.StatusServiceUnavailable
		// to indicate a restart is needed
		//
		// A dead HTTP serve goroutine is deliberately a liveness failure, not
		// just a readiness one: once Serve/ServeTLS returns, the goroutine is
		// gone and the listener may be closed, so the HTTP/websocket surface
		// cannot recover in-process. Restarting the whole P2P process (and
		// dropping healthy libp2p/gRPC state with it) is the only way to get
		// the endpoint back; readiness-only would leave the node running
		// permanently without it.
		if err := s.httpServeError(); err != nil {
			return http.StatusServiceUnavailable, "HTTP server not serving", err
		}

		return http.StatusOK, "OK", nil
	}

	var brokersURL []string
	if s.rejectedTxKafkaConsumerClient != nil { // tests may not set this
		brokersURL = s.rejectedTxKafkaConsumerClient.BrokersURL()
	}

	// Add readiness checks here. Include dependency checks.
	// If any dependency is not ready, return http.StatusServiceUnavailable
	// If all dependencies are ready, return http.StatusOK
	// A failed dependency check does not imply the service needs restarting
	checks := make([]health.Check, 0, 4)
	checks = append(checks, health.Check{Name: "HTTPServer", Check: func(_ context.Context, _ bool) (int, string, error) {
		if err := s.httpServeError(); err != nil {
			return http.StatusServiceUnavailable, "HTTP server not serving", err
		}

		return http.StatusOK, "OK", nil
	}})
	checks = append(checks, health.Check{Name: "Kafka", Check: kafka.HealthChecker(ctx, brokersURL)})

	if s.blockchainClient != nil {
		checks = append(checks, health.Check{Name: "BlockchainClient", Check: s.blockchainClient.Health})
		checks = append(checks, health.Check{Name: "FSM", Check: blockchain.CheckFSM(s.blockchainClient)})
	}

	return health.CheckAll(ctx, checkLiveness, checks)
}

// applyPeerMapLimits resolves the attribution maps' size cap and TTL, taking
// the configured values when set and the service defaults otherwise, and
// applies the cap to both maps. The maps are bounded at insert (issue 1409);
// the cap they enforce is the authoritative one, which is why it is not also
// mirrored on Server. This lives apart from NewServer so that the wiring can
// be tested against a bare Server literal, needing a logger but none of the
// service's other dependencies — it announces what it resolved, so the logger
// is load-bearing rather than incidental.
//
// Neither value depends on this call having happened: an unconfigured cap
// falls back to defaultPeerMapMaxSize inside cappedPeerMap, and an
// unconfigured TTL falls back to defaultPeerMapTTL in peerMapTTLOrDefault.
// Forgetting the call therefore costs configurability, not the bound and not
// attribution.
func (s *Server) applyPeerMapLimits(tSettings *settings.Settings) {
	maxSize := defaultPeerMapMaxSize
	s.peerMapTTL = defaultPeerMapTTL

	if tSettings.P2P.PeerMapMaxSize > 0 {
		maxSize = tSettings.P2P.PeerMapMaxSize
	}

	if tSettings.P2P.PeerMapTTL > 0 {
		s.peerMapTTL = tSettings.P2P.PeerMapTTL
	}

	s.announcePeerMapLimits(tSettings, maxSize)

	s.blockPeerMap.setMaxSize(maxSize)
	s.subtreePeerMap.setMaxSize(maxSize)
	s.reportedInvalidBlocks.setMaxSize(maxSize)

	// The seen-hash dedup caches take their limits from the same call: their
	// zero values fall back to the package defaults, so this too costs only
	// configurability when skipped.
	s.blockSeenHashes.setLimits(tSettings.P2P.SeenHashMaxSize, tSettings.P2P.SeenHashMaxPublishers, tSettings.P2P.SeenHashTTL)
	s.subtreeSeenHashes.setLimits(tSettings.P2P.SeenHashMaxSize, tSettings.P2P.SeenHashMaxPublishers, tSettings.P2P.SeenHashTTL)

	// The rejected-tx egress gate shares the seen-hash bounds for its dedup and
	// takes its own rate and burst.
	s.rejectedTxEgress.setLimits(tSettings.P2P.RejectedTxPublishRate, tSettings.P2P.RejectedTxPublishBurst, tSettings.P2P.SeenHashMaxSize, tSettings.P2P.SeenHashTTL)
}

// announcePeerMapLimits logs the two ways a configured value differs from what
// the node ran before these keys were wired.
//
// Until this change the three p2p_peer_map_* keys carried struct tags but were
// never read, so every deployment ran the constants no matter what its config
// said. An operator who followed the reference docs — which advertised
// 100000/30m/5m — has had dead lines that now take effect on the next restart,
// at a higher per-entry cost than the sync.Map this replaced. A silent 10x
// growth in the attribution maps on a change whose purpose is bounding them is
// the kind of thing that gets diagnosed as a leak three weeks later, so say it
// at startup instead.
//
// The other direction is a value coerced upwards: there is no unbounded mode
// here, but the adjacent p2p_peer_registry_max_size documents 0 as "disable
// enforcement", so an operator can reasonably set 0 expecting that and get a
// bound they did not ask for. A silently-coerced value looks exactly like a
// value that was never read, which is the bug this change just finished fixing.
// The same holds for the seen-hash TTL raised to the publish window and for a
// non-positive rejected-tx egress rate or burst, so those are announced too.
func (s *Server) announcePeerMapLimits(tSettings *settings.Settings, maxSize int) {
	if tSettings.P2P.PeerMapMaxSize <= 0 {
		s.logger.Infof("[applyPeerMapLimits] p2p_peer_map_max_size=%d is not a usable cap; using the %d default — there is no unbounded mode",
			tSettings.P2P.PeerMapMaxSize, defaultPeerMapMaxSize)
	} else if maxSize > defaultPeerMapMaxSize {
		s.logger.Warnf("[applyPeerMapLimits] p2p_peer_map_max_size=%d exceeds the %d default; this key was inert before and is now read, so check the value is intended — it also lengthens the cleanup sweep's locked walk",
			maxSize, defaultPeerMapMaxSize)
	}

	if s.peerMapTTL > defaultPeerMapTTL {
		s.logger.Warnf("[applyPeerMapLimits] p2p_peer_map_ttl=%s exceeds the %s default; this key was inert before and is now read, so check the value is intended",
			s.peerMapTTL, defaultPeerMapTTL)
	}

	if tSettings.P2P.PeerMapCleanupInterval > defaultPeerMapCleanupInterval {
		s.logger.Warnf("[applyPeerMapLimits] p2p_peer_map_cleanup_interval=%s exceeds the %s default; this key was inert before and is now read, so check the value is intended",
			tSettings.P2P.PeerMapCleanupInterval, defaultPeerMapCleanupInterval)
	}

	// seenHashCache.ttlLocked raises a TTL below the publish window to the
	// window, for the block, subtree and rejected-tx dedup alike. Say so, or
	// the configured value looks like it was never read.
	if ttl := tSettings.P2P.SeenHashTTL; ttl > 0 && ttl < seenHashPublishWindow {
		s.logger.Warnf("[applyPeerMapLimits] p2p_seen_hash_ttl=%s is below the %s publish window; using %s for the block, subtree and rejected-tx dedup — a shorter TTL would expire entries before the window is consulted and switch the dedup off",
			ttl, seenHashPublishWindow, seenHashPublishWindow)
	}

	if tSettings.P2P.RejectedTxPublishRate <= 0 {
		s.logger.Infof("[applyPeerMapLimits] p2p_rejected_tx_publish_rate=%d is not a usable rate; using the %d default — there is no unlimited mode",
			tSettings.P2P.RejectedTxPublishRate, defaultRejectedTxPublishRate)
	}

	if tSettings.P2P.RejectedTxPublishBurst <= 0 {
		s.logger.Infof("[applyPeerMapLimits] p2p_rejected_tx_publish_burst=%d is not a usable burst; using the %d default — there is no unlimited mode",
			tSettings.P2P.RejectedTxPublishBurst, defaultRejectedTxPublishBurst)
	}
}

// peerMapTTLOrDefault returns the attribution TTL, falling back to
// defaultPeerMapTTL when it was never configured. A zero TTL is not "expire
// nothing" but "expire everything": the sweep's cutoff would land on now, so
// every announcement would be gone before the block it names finishes
// validating, and the invalid-block ban path would find nobody to blame.
func (s *Server) peerMapTTLOrDefault() time.Duration {
	if s.peerMapTTL <= 0 {
		return defaultPeerMapTTL
	}

	return s.peerMapTTL
}

// httpServeError returns the error the HTTP serve goroutine exited with, or nil
// if the HTTP server is (still) serving or was shut down gracefully.
func (s *Server) httpServeError() error {
	if errPtr := s.httpServeErr.Load(); errPtr != nil {
		return *errPtr
	}

	return nil
}

// Init initializes the P2P server and its components.
// This method prepares the server for operation but does not yet start network services or connect to peers.
// It performs initial setup of HTTP endpoints and sets configuration variables used during the main Start phase.
//
// The initialization process configures the service's public-facing HTTP address for asset discovery
// and prepares internal data structures and channels.
//
// Returns an error if any component initialization fails, or nil if successful.
func (s *Server) Init(ctx context.Context) (err error) {
	s.logger.Infof("[Init] P2P service initialising")

	AssetHTTPAddressURLString := s.settings.Asset.HTTPPublicAddress
	if AssetHTTPAddressURLString == "" {
		AssetHTTPAddressURLString = s.settings.Asset.HTTPAddress
	}

	// Trim surrounding whitespace: a trailing newline picked up from a .env
	// file, ConfigMap value, or shell substitution would otherwise make every
	// patched peer score our announcements as a protocol violation
	// (checkGossipString rejects non-printable runes).
	s.AssetHTTPAddressURL = strings.TrimSpace(AssetHTTPAddressURLString)

	// Set propagation URL - defaults to AssetHTTPAddressURL if not configured
	propagationURL := strings.TrimSpace(s.settings.Asset.PropagationPublicURL)
	if propagationURL == "" {
		propagationURL = s.AssetHTTPAddressURL
	}
	s.PropagationURL = propagationURL

	return nil
}

// Start begins the P2P server operations and starts listening for connections.
// This method is the main entry point for activating the P2P network functionality.
// It performs several key operations:
// - Waits for the blockchain FSM to transition from idle state
// - Sets up topic handlers for blocks, and subtrees
// - Initializes the P2P node and starts listening on configured addresses
// - Starts Kafka consumers for rejected transactions
// - Launches the HTTP server for external API access
// - Begins periodic peer height synchronization
// - Establishes connections to static peers if configured
//
// The method signals service readiness by closing the provided readyCh channel when
// all components have started successfully.
//
// Returns an error if any component fails to start, or nil on successful startup.

// HTTP server timeouts for the p2p HTTP surface. They bound every phase of a
// plain HTTP exchange (e.g. /health) plus the request/header/idle phases of a
// /p2p-ws connection that never completes its upgrade. They do NOT bound an
// established /p2p-ws stream: net/http clears the connection deadlines on
// Hijack (and gorilla/websocket clears them again on upgrade), so post-upgrade
// liveness (read deadlines, ping/pong, connection caps) is separate websocket
// hardening work.
const (
	httpReadHeaderTimeout = 10 * time.Second
	httpReadTimeout       = 30 * time.Second
	httpWriteTimeout      = 30 * time.Second
	httpIdleTimeout       = 120 * time.Second
)

func (s *Server) setupHTTPServer() (*echo.Echo, error) {
	e := echo.New()
	e.HideBanner = true
	e.HidePort = true

	if s.settings != nil {
		if err := clientip.Configure(e, s.settings.HTTPTrustedProxies, "http_trustedProxies"); err != nil {
			return nil, errors.NewConfigurationError("[P2P] invalid trusted proxy configuration", err)
		}
	}

	e.Server.ReadHeaderTimeout = httpReadHeaderTimeout
	e.Server.ReadTimeout = httpReadTimeout
	e.Server.WriteTimeout = httpWriteTimeout
	e.Server.IdleTimeout = httpIdleTimeout

	e.Use(middleware.Recover())

	// Restrict CORS to the configured websocket origins; an empty list keeps
	// the historical allow-all behaviour. AllowOriginFunc reuses the same
	// matcher as the websocket upgrade's CheckOrigin so both surfaces share
	// one strict semantic (exact, case-insensitive; bare "*" wildcard) rather
	// than echo's looser glob/subdomain matching.
	var allowedOrigins []string
	if s.settings != nil {
		allowedOrigins = s.settings.P2P.WebSocketAllowedOrigins
	}

	e.Use(middleware.CORSWithConfig(middleware.CORSConfig{
		AllowOriginFunc: func(origin string) (bool, error) {
			return originAllowed(origin, allowedOrigins), nil
		},
		AllowMethods: []string{echo.GET},
	}))

	httpRateLimit := 0
	if s.settings != nil {
		httpRateLimit = s.settings.P2P.HTTPRateLimit
	}

	e.Use(newIPRateLimiter(httpRateLimit).Middleware())

	e.GET("/health", func(c echo.Context) error {
		return c.String(http.StatusOK, "OK")
	})

	e.GET("/p2p-ws", s.HandleWebSocket(s.notificationCh))

	return e, nil
}

func (s *Server) Start(ctx context.Context, readyCh chan<- struct{}) error {
	var closeOnce sync.Once
	defer closeOnce.Do(func() { close(readyCh) })

	var err error

	// Blocks until the FSM transitions from the IDLE state
	err = s.blockchainClient.WaitUntilFSMTransitionFromIdleState(ctx)
	if err != nil {
		if errors.IsContextError(err) {
			s.logger.Infof("[P2P Service] Shutting down during FSM wait")
			return err
		}
		s.logger.Errorf("[P2P Service] Failed to wait for FSM transition from IDLE state: %s", err)
		return err
	}

	s.logger.Infof("[Start] P2P service starting")

	// For TxMeta, we are using autocommit, as we want to consume every message as fast as possible, and it is okay if some of the messages are not properly processed.
	// We don't need manual kafka commit and error handling here, as it is not necessary to retry the message, we have the message in stores.
	// Therefore, autocommit is set to true.
	s.rejectedTxKafkaConsumerClient.Start(ctx, s.rejectedTxHandler(ctx), kafka.WithLogErrorAndMoveOn())

	// Handler for invalid blocks Kafka messages
	s.startInvalidBlocksConsumer(ctx)

	// Handler for invalid subtrees Kafka messages
	if s.invalidSubtreeKafkaConsumerClient != nil {
		s.logger.Infof("[Start] Starting invalid subtrees Kafka consumer on topic: %s", s.invalidSubtreeTopicName)
		s.invalidSubtreeKafkaConsumerClient.Start(ctx, s.invalidSubtreeHandler(ctx), kafka.WithLogErrorAndMoveOn())
	}

	s.subtreeKafkaProducerClient.Start(ctx, make(chan *kafka.Message, gossipKafkaPublishBuffer))
	s.blocksKafkaProducerClient.Start(ctx, make(chan *kafka.Message, gossipKafkaPublishBuffer))

	// Warm the node-status cache before the HTTP surface (and its /p2p-ws
	// route) comes up, so websocket clients are always served the cached status
	// synchronously on the notification-processor goroutine. This keeps the
	// guarantee that the first node_status a client receives is our own node's:
	// the asset service (centrifuge) and the dashboard pin the current node's
	// identity to the first node_status they see.
	warmCtx, warmCancel := context.WithTimeout(ctx, initialNodeStatusTimeout)
	warmStatus := s.getNodeStatusMessage(warmCtx)
	warmCancel()
	s.logger.Infof("[Start] node status cache warmed (height=%d, fsm_state=%s, storage=%q)", warmStatus.BestHeight, warmStatus.FSMState, warmStatus.Storage)

	e, err := s.setupHTTPServer()
	if err != nil {
		return err
	}

	s.e = e

	// StartHTTP binds the listener synchronously (serving happens in its own
	// goroutine), so bind and TLS configuration errors fail startup here rather
	// than leaving the node ready with its HTTP surface down.
	if err := s.StartHTTP(ctx); err != nil {
		return errors.NewServiceError("failed to start http server", err)
	}

	// Start a goroutine to periodically log observed addresses (for debugging NAT traversal)
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if s.P2PClient != nil {
					// Get current peer addresses from the P2P node
					peers := s.P2PClient.GetPeers()
					s.logger.Debugf("P2P node currently connected to %d peers", len(peers))

					// Log our advertised addresses (these should include observed addresses)
					// The go-p2p library should be handling this via libp2p's Identify protocol
					if len(peers) > 0 {
						s.logger.Debugf("Node is reachable - peers can connect to us")
					} else if time.Since(s.startTime) > 2*time.Minute {
						s.logger.Warnf("No peers connected after %v - check NAT/firewall configuration", time.Since(s.startTime))
					}
				}
			}
		}
	}()

	// Keep the connected-peers gauge current on its own ticker, independent of
	// the NAT-diagnostics logging goroutine above (see startConnectedPeersMonitor).
	s.startConnectedPeersMonitor(ctx, connectedPeersPollInterval)

	// Start the peer-registry batcher before the topic subscriptions that feed it
	if s.registryBatcher != nil {
		s.registryBatcher.start()
	}

	// Start the peer-map sweep before the topic subscriptions that feed it, for
	// the same reason. The gossip handlers below insert into the attribution
	// maps and the reputation and IP-ban caches, and subscribeToTopic
	// deliberately drains its channel without watching ctx.Done, so its workers
	// outlive a failed Start. Starting the sweep afterwards would leave any
	// early return between here and there — the blockchain Subscribe below —
	// with those maps being fed and nothing expiring them or reading the
	// at-capacity diagnostic. The attribution maps are bounded at insert either
	// way (issue 1409), but the caches that share this sweep are TTL-only.
	s.startPeerMapCleanup(ctx)

	// Subscribe to all topics
	s.subscribeToTopic(ctx, s.blockTopicName, s.handleBlockTopic)
	s.subscribeToTopic(ctx, s.subtreeTopicName, s.handleSubtreeTopic)
	s.subscribeToTopic(ctx, s.nodeStatusTopicName, s.handleNodeStatusTopic)
	s.subscribeToTopic(ctx, s.rejectedTxTopicName, s.handleRejectedTxTopic)

	// Start blockchain subscription before marking service as ready
	// This ensures we don't miss any block notifications
	blockchainSubscription, err := s.blockchainClient.Subscribe(ctx, blockchain.SubscriberP2P)
	if err != nil {
		return errors.NewServiceError("error subscribing to blockchain service", err)
	}

	// Now start the listener goroutine with the established subscription
	go s.blockchainSubscriptionListener(ctx, blockchainSubscription)

	go s.listenForBanEvents(ctx)

	// disconnect any pre-existing banned peers at startup
	go s.disconnectPreExistingBannedPeers(ctx)

	// Peer registry cache save and TTL/LRU eviction now live in the centralized
	// blockchain peer registry service. The periodic cleanup driver itself is a
	// follow-up; in PR1 we just stop running it here.

	// Start sync coordinator (it handles all sync logic internally)
	if s.syncCoordinator != nil {
		s.syncCoordinator.Start(ctx)
	}

	// Start node status publisher
	go s.publishNodeStatus(ctx)

	authOptions, err := s.grpcAuthOptions()
	if err != nil {
		return err
	}

	// this will block
	if err = util.StartGRPCServer(ctx, s.logger, s.settings, "p2p", s.settings.P2P.GRPCListenAddress, func(server *grpc.Server) {
		p2p_api.RegisterPeerServiceServer(server, s)
		closeOnce.Do(func() { close(readyCh) })
	}, authOptions); err != nil {
		return errors.WrapGRPC(errors.NewServiceNotStartedError("[P2P] can't start GRPC server", err))
	}

	<-ctx.Done()

	return nil
}

func (s *Server) subscribeToTopic(ctx context.Context, topicName string, handler func(context.Context, []byte, string)) {
	topicChannel := s.P2PClient.Subscribe(topicName)

	workers := defaultGossipHandlerConcurrency
	if s.settings != nil && s.settings.P2P.GossipHandlerConcurrency > 0 {
		workers = s.settings.P2P.GossipHandlerConcurrency
	}

	// A bounded pool of workers drains the topic so one slow message (or a
	// slow downstream dependency) cannot stall every other message on the
	// topic. Messages within a topic may be processed out of order.
	// DO NOT check ctx.Done() here - context cancellation during operations like Kafka consumer recovery
	// should not stop P2P message processing. The subscription ends when the topic channel closes.
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for msg := range topicChannel {
				s.handleTopicMessage(ctx, topicName, handler, msg.Data, msg.FromID)
			}
		}()
	}
	go func() {
		wg.Wait()
		s.logger.Warnf("%s topic channel closed", topicName)
	}()
}

// handleTopicMessage invokes a gossip handler with a per-message recover.
// Handlers parse untrusted network input; without this, a single message that
// drives a handler into a panic would crash the whole node.
func (s *Server) handleTopicMessage(ctx context.Context, topicName string, handler func(context.Context, []byte, string), data []byte, fromID string) {
	defer func() {
		if r := recover(); r != nil {
			s.logger.Errorf("[%s] gossip handler panic recovered (peer %s): %v", topicName, fromID, r)
		}
	}()
	handler(ctx, data, fromID)
}

func (s *Server) invalidSubtreeHandler(ctx context.Context) func(msg *kafka.KafkaMessage) error {
	return func(msg *kafka.KafkaMessage) error {
		var (
			syncing bool
			err     error
		)

		if syncing, err = s.isBlockchainSyncingOrCatchingUp(ctx); err != nil {
			return err
		}

		if syncing {
			return nil
		}

		var m kafkamessage.KafkaInvalidSubtreeTopicMessage
		if err = proto.Unmarshal(msg.Value, &m); err != nil {
			s.logger.Errorf("[invalidSubtreeHandler] error unmarshalling invalidSubtreeMessage: %v", err)
			return err
		}

		s.logger.Infof("[invalidSubtreeHandler] Received invalid subtree notification via Kafka: hash=%s, peerUrl=%s, peerId=%s, reason=%s", m.SubtreeHash, m.PeerUrl, m.PeerId, m.Reason)

		// Use the existing ReportInvalidSubtree method to handle the invalid subtree
		err = s.ReportInvalidSubtree(ctx, m.SubtreeHash, m.PeerUrl, m.PeerId, m.Reason)
		if err != nil {
			// Don't return error here, as we want to continue processing messages
			s.logger.Errorf("[invalidSubtreeHandler] Failed to report invalid subtree from Kafka: %v", err)
		}

		return nil
	}
}

func (s *Server) rejectedTxHandler(ctx context.Context) func(msg *kafka.KafkaMessage) error {
	return func(msg *kafka.KafkaMessage) error {
		if s.settings.P2P.ListenMode == settings.ListenModeListenOnly || s.settings.P2P.ListenMode == settings.ListenModeSilent {
			return nil
		}

		if !s.canSendToNetwork(ctx, topicKindRejectedTx) {
			return nil
		}

		var m kafkamessage.KafkaRejectedTxTopicMessage
		if err := proto.Unmarshal(msg.Value, &m); err != nil {
			s.logger.Errorf("[rejectedTxHandler] error unmarshalling rejectedTxMessage: %v", err)
			return err
		}

		hash, err := chainhash.NewHashFromStr(m.TxHash)
		if err != nil {
			s.logger.Errorf("[rejectedTxHandler] error getting chainhash from string %s: %v", m.TxHash, err)
			return err
		}

		// Check if this is an internal rejection (empty peer_id) or external (non-empty peer_id)
		if m.PeerId != "" {
			// External rejection from another peer - already broadcast by that peer
			s.logger.Debugf("[rejectedTxHandler] Received external rejected tx notification for %s from peer %s: %s (not re-broadcasting)",
				hash.String(), m.PeerId, m.Reason)
			return nil
		}

		// Internal rejection from our Validator - broadcast to p2p network
		s.logger.Debugf("[rejectedTxHandler] Received internal rejected tx notification for %s: %s (broadcasting to p2p network)",
			hash.String(), m.Reason)

		txID := hash.String()
		selfID := s.P2PClient.GetID()

		// Every internal rejection is attacker-triggerable for the price of one
		// invalid transaction, and each re-broadcast is fanned out to the whole
		// mesh, so the egress is deduplicated per txid and rate limited before
		// any publish work. Suppression is counted in a metric and logged per
		// message only at debug level.
		grant, why := s.rejectedTxEgress.allow(txID, selfID)
		if grant == nil {
			rejectedTxPublishSuppressed(why)
			s.logger.Debugf("[rejectedTxHandler] not re-broadcasting rejected tx %s: %s", txID, why)

			return nil
		}

		// The reason is held to the closed grammar in util/rejectedtx at this
		// chokepoint, not only at the validator that produced it: during a
		// rolling upgrade a pre-upgrade validator still publishes err.Error()
		// on the in-cluster topic, and that free text must not leave the node.
		reason := rejectedtx.Normalize(m.Reason)
		if reason != m.Reason {
			s.logger.Debugf("[rejectedTxHandler] rejected tx %s reason does not fit the reason grammar, sending %s", txID, reason)
		}

		rejectedTxMessage := RejectedTxMessage{
			TxID:   txID,
			Reason: reason,
			PeerID: selfID,
		}

		// Self-check against the bounds we enforce on ingress, so the message
		// always passes remote validation.
		rejectedTxMessage.sanitizeFields()

		if err := rejectedTxMessage.validateFields(); err != nil {
			grant.publishFailed()
			s.logger.Errorf("[rejectedTxHandler] rejectedTxMessage failed gossip field validation, not publishing: %v", err)
			return nil
		}

		msgBytes, err := json.Marshal(rejectedTxMessage)
		if err != nil {
			grant.publishFailed()
			s.logger.Errorf("[rejectedTxHandler] json marshal error: %v", err)

			return err
		}

		// The topic size cap on the marshalled bytes is enforced centrally in
		// publishToNetwork.
		s.logger.Debugf("[rejectedTxHandler] publishing rejectedTxMessage to p2p network")

		// A re-broadcast that did not reach the network must not leave the txid
		// marked as announced. A publish error keeps its rate token, so a mesh
		// outage cannot switch the gate off and this error line stays bounded
		// by the egress rate; a policy drop did no publish work and returns it.
		sent, err := s.publishToNetwork(ctx, s.rejectedTxTopicName, msgBytes)

		switch {
		case err != nil:
			grant.publishErrored()
			s.logger.Errorf("[rejectedTxHandler] publish error: %v", err)
		case !sent:
			grant.publishFailed()
		}

		return nil
	}
}

func (s *Server) disconnectPreExistingBannedPeers(ctx context.Context) {
	// Stored bans are IPs/subnets with no PeerID, so match them against the
	// addresses of currently connected peers instead of replaying per-entry
	// events. Peers that connect later are caught by the periodic sweep in
	// listenForBanEvents.
	s.disconnectPeersOnBanList(ctx, "banned before startup")
}

// grpcAuthOptions builds the auth configuration for the PeerService listener.
// Placeholder handling lives in util.ValidateAdminAPIKey, shared with the legacy
// service: a placeholder is ignored so the random-key path below applies.
//
// Two policies are layered on top of that shared behaviour, because on this
// service the key does more than guard admin RPCs - it also gates the ten
// data-plane reporters that block and subtree validation call, and those set the
// validated-work and delivery signals sync-peer selection runs on:
//
//   - A weak-but-real key is fatal on a network-reachable listener. The shared
//     helper only warns, but a short key is accepted as genuine, so guessing it
//     yields exactly the capability this authentication exists to deny.
//   - No usable key at all is logged at Error, not Warn. It is fail-closed and
//     therefore safe, but it silently strands sync-peer selection, so it must not
//     look like routine startup noise.
func (s *Server) grpcAuthOptions() (*util.AuthOptions, error) {
	listenAddress := s.settings.P2P.GRPCListenAddress

	apiKey := s.settings.GRPCAdminAPIKey
	if err := s.rejectWeakAdminAPIKey(listenAddress, apiKey); err != nil {
		return nil, err
	}

	if util.ValidateAdminAPIKey(s.logger, "P2P", apiKey, listenAddress, s.settings.SecurityLevelGRPC) {
		// Configured key is a well-known placeholder; ignore it and fall back to
		// the random-key path below rather than trusting a world-readable value.
		apiKey = ""
	}

	s.warnIfUnreachableBind(listenAddress, s.settings.P2P.GRPCAddress)

	if apiKey == "" {
		var err error

		apiKey, err = generateRandomKey()
		if err != nil {
			return nil, errors.NewServiceError("error generating random API key", err)
		}

		s.logger.Errorf("[P2P] grpc_admin_api_key is not set or is a placeholder, so a random key was generated and every state-mutating PeerService RPC will reject callers: block and subtree validation cannot report validated chain progress or block delivery, so no peer ever becomes a proven sync candidate and catchup stays in the budget-gated probe tier - set a strong key (%d+ chars) on every service in this deployment", util.MinAdminAPIKeyLength())
	}

	return &util.AuthOptions{
		APIKey:           apiKey,
		ProtectedMethods: authProtectedMethods(),
	}, nil
}

// rejectWeakAdminAPIKey refuses to start when a real but short key guards a
// listener something other than this host can reach without verified transport
// security. A placeholder is handled elsewhere (ignored, so it fails closed); a
// short key is worse, because it is accepted as the real key, so brute-forcing it
// grants the ability to forge validated chain progress for a Sybil peer and flag
// honest peers malicious.
//
// regtest is exempt so local, CI and docker development stacks keep working.
func (s *Server) rejectWeakAdminAPIKey(listenAddress, apiKey string) error {
	if !util.IsWeakAdminAPIKey(apiKey) || addressIsLoopbackOnly(listenAddress) {
		return nil
	}

	// Only regtest is exempt, and only when the network is positively identified:
	// an unset ChainCfgParams is an unknown network, and a security guard that
	// treats "unknown" as "development" fails open. Verified TLS would keep the
	// key off the wire, but it would still be guessable, so it earns no exemption
	// either.
	network := "unknown network (chain parameters unset)"
	if s.settings.ChainCfgParams != nil {
		if s.settings.ChainCfgParams.Name == chaincfg.RegressionNetParams.Name {
			s.logger.Warnf("[P2P] grpc_admin_api_key is shorter than %d characters on a non-loopback listener (%s); this is tolerated on regtest only", util.MinAdminAPIKeyLength(), listenAddress)

			return nil
		}

		network = s.settings.ChainCfgParams.Name
	}

	return errors.NewConfigurationError("[P2P] refusing to start on %s: grpc_admin_api_key is shorter than %d characters while the gRPC listener (%s) is reachable beyond loopback, so it can be brute-forced to forge peer reputation and validated chain progress - use a strong random secret (32+ chars), or bind p2p_grpcListenAddress to loopback", network, util.MinAdminAPIKeyLength(), listenAddress)
}

// warnIfUnreachableBind flags the mirror-image misconfiguration: other services
// are told to dial a routable address while the listener only accepts loopback,
// so every call fails with connection-refused. That matters because the failure
// is otherwise silent - selectBestPeersForCatchup and the reporters only warn,
// and no health check covers the p2p client, so the node simply stops finding
// catchup peers while its port healthcheck stays green.
//
// This one warns rather than refusing to start: a sidecar-mesh topology can
// legitimately present a routable service address while the app itself listens
// on loopback, so a hard failure here could break a valid deployment.
func (s *Server) warnIfUnreachableBind(listenAddress, clientAddress string) {
	if clientAddress == "" || !addressIsLoopbackOnly(listenAddress) || addressIsLoopbackOnly(clientAddress) {
		return
	}

	s.logger.Errorf("[P2P] p2p_grpcAddress (%s) is routable but p2p_grpcListenAddress (%s) only accepts loopback, so block and subtree validation cannot reach this service: widen the bind, or point the client address at loopback", clientAddress, listenAddress)
}

// addressIsLoopbackOnly reports whether an address can only be reached from the
// local host. Anything it cannot parse as host:port is treated as routable, so
// the check never fires on an address shape it does not understand.
func addressIsLoopbackOnly(address string) bool {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return false
	}

	if host == "localhost" {
		return true
	}

	ip := net.ParseIP(host)

	return ip != nil && ip.IsLoopback()
}

// authProtectedMethods returns the full gRPC method paths of every
// state-mutating RPC on the PeerService; the auth interceptor requires the API
// key for these. Only read-only queries stay unauthenticated.
//
// The data-plane reporters are in here too, not just the operator-facing admin
// RPCs. They mutate peer reputation and validated-chain-progress state from a
// caller-supplied peer ID, and a peer ID is cheap to mint offline, so leaving
// them open let anyone who could reach the gRPC port forge chain progress for a
// Sybil and flag every honest peer malicious - which decides sync-peer
// selection. They are called by block/subtree validation inside the deployment,
// which already presents grpc_admin_api_key via p2p.NewClient, so protecting
// them costs those callers nothing.
//
// Any new mutating RPC must be added here; the classification is enforced by
// TestAuthProtectedMethodsCoverAllRPCs and TestPublicRPCsDoNotMutateRegistry.
func authProtectedMethods() map[string]bool {
	return map[string]bool{
		// Operator-facing admin RPCs.
		"/p2p_api.PeerService/BanPeer":         true,
		"/p2p_api.PeerService/UnbanPeer":       true,
		"/p2p_api.PeerService/ClearBanned":     true,
		"/p2p_api.PeerService/AddBanScore":     true,
		"/p2p_api.PeerService/ResetReputation": true,
		"/p2p_api.PeerService/ConnectPeer":     true,
		"/p2p_api.PeerService/DisconnectPeer":  true,

		// Internal data-plane reporters (block/subtree validation).
		"/p2p_api.PeerService/RecordCatchupAttempt":         true,
		"/p2p_api.PeerService/RecordCatchupSuccess":         true,
		"/p2p_api.PeerService/RecordCatchupFailure":         true,
		"/p2p_api.PeerService/RecordCatchupMalicious":       true,
		"/p2p_api.PeerService/UpdateCatchupError":           true,
		"/p2p_api.PeerService/ReportValidSubtree":           true,
		"/p2p_api.PeerService/ReportValidBlock":             true,
		"/p2p_api.PeerService/ReportValidBlockHeaders":      true,
		"/p2p_api.PeerService/ReportValidatedChainProgress": true,
		"/p2p_api.PeerService/RecordBytesDownloaded":        true,
	}
}

func generateRandomKey() (string, error) {
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		return "", errors.WrapGRPC(errors.NewServiceNotStartedError("[P2P] failed to generate API key", err))
	}

	apiKey := hex.EncodeToString(key)

	return apiKey, nil
}

// updatePeerLastMessageTime updates the last message time for both the sender and originator.
// It handles the common pattern of updating message timestamps when receiving P2P messages.
// Parameters:
//   - from: the immediate sender's peer ID string
//   - originatorPeerID: the original message creator's peer ID string (may be same as from)
func (s *Server) updatePeerLastMessageTime(from string, originatorPeerID string) {
	if s.peerRegistry == nil {
		return
	}

	// Note: We don't have the sender's client name here, only the originator's
	senderID, err := peer.Decode(from)
	if err != nil {
		s.logger.Errorf("failed to decode sender peer ID %s: %v", from, err)
		return
	}

	// Only mark the sender connected when it has a live libp2p connection.
	// FromID is the pubsub author, not the immediate hop, so gossip-relayed
	// messages arrive "from" peers we never dialled; flagging those connected
	// would exempt them from registry cleanup and let a flood of self-signed
	// messages under fresh peer IDs grow the registry without bound.
	if s.hasLiveConnection(from) {
		s.addConnectedPeer(senderID, "", peerHeightClaim{}, nil, "")
	} else {
		s.addPeer(senderID, "", peerHeightClaim{}, nil, "")
	}
	s.touchLastMessageTime(senderID)

	// Also update for the originator if different (gossiped message)
	// The originator is not directly connected to us
	if originatorPeerID != "" {
		if peerID, err := peer.Decode(originatorPeerID); err == nil && peerID != senderID {
			// Don't add ourselves as a peer (prevent self-gossip in single-node environments)
			if originatorPeerID == s.P2PClient.GetID() {
				return
			}
			// Add as gossiped peer (not connected) before updating last message time
			s.addPeer(peerID, "", peerHeightClaim{}, nil, "")
			s.touchLastMessageTime(peerID)
		}
	}
}

// touchLastMessageTime records that a wire message was received from the peer,
// via the batcher when present or synchronously otherwise.
func (s *Server) touchLastMessageTime(peerID peer.ID) {
	if s.registryBatcher != nil {
		s.registryBatcher.enqueueLastMessage(peerID.String())
		return
	}
	if err := s.peerRegistry.UpdateLastMessageTime(s.gCtx, peerID.String()); err != nil {
		s.logger.Warnf("[updatePeerLastMessageTime] %s: %v", peerID, err)
	}
}

// updateBytesReceived increments the bytes received counter for a peer
// It updates both the direct sender and the originator (if different) for gossiped messages
func (s *Server) updateBytesReceived(from string, originatorPeerID string, messageSize uint64) {
	if s.peerRegistry == nil {
		return
	}

	// Update bytes for the sender (peer we're directly connected to)
	senderID, err := peer.Decode(from)
	if err != nil {
		s.logger.Errorf("failed to decode sender peer ID %s: %v", from, err)
		return
	}
	s.recordBytesReceived(senderID, messageSize)

	// Also update for the originator if different (gossiped message)
	if originatorPeerID != "" {
		if peerID, err := peer.Decode(originatorPeerID); err == nil && peerID != senderID {
			s.recordBytesReceived(peerID, messageSize)
		}
	}
}

// recordBytesReceived accumulates a received-bytes delta for the peer, via the
// batcher when present or synchronously otherwise.
func (s *Server) recordBytesReceived(peerID peer.ID, n uint64) {
	if s.registryBatcher != nil {
		s.registryBatcher.enqueueBytesReceived(peerID.String(), n)
		return
	}
	// Atomic delta increment via UpdatePeerMetrics — fixes the read-modify-write
	// race the previous code had under concurrent gossip ingestion.
	if err := s.peerRegistry.UpdatePeerMetrics(s.gCtx, peerID.String(), 0, 0, n, false, false, false, 0); err != nil {
		s.logger.Warnf("[updateBytesReceived] %s: %v", peerID, err)
	}
}

func (s *Server) handleNodeStatusTopic(ctx context.Context, m []byte, peerID string) {
	// Check message size before parsing to prevent memory exhaustion
	if len(m) > maxNodeStatusMessageSize {
		s.logger.Errorf("[handleNodeStatusTopic] message size %d exceeds max %d from peer %s", len(m), maxNodeStatusMessageSize, peerID)
		return
	}

	// Check if this is our own message
	isSelf := peerID == s.P2PClient.GetID()

	// Drop messages from banned peers before decoding, so a banned peer
	// cannot keep triggering uncached AddBanScore RPCs with malformed
	// payloads, and before any registration, WebSocket forwarding, or further
	// processing.
	if !isSelf && s.shouldSkipBannedPeer(peerID, "handleNodeStatusTopic") {
		return
	}

	var nodeStatusMessage NodeStatusMessage

	if err := json.Unmarshal(m, &nodeStatusMessage); err != nil {
		s.handleGossipDecodeError("handleNodeStatusTopic", m, peerID, isSelf, err)
		return
	}

	// Bound every peer-controlled string field before any side effect (logging
	// — including the spoof log below — registry write, WebSocket fan-out).
	// Display strings are sanitized in place; a malformed protocol-format
	// field (peer ID, URL) is a protocol violation, same as a spoofed peer ID
	// — except for our own loopback message, which is dropped without
	// self-penalising.
	sanitizeNodeStatusMessage(&nodeStatusMessage)

	if err := nodeStatusMessage.validateFields(); err != nil {
		s.logger.Errorf("[handleNodeStatusTopic] invalid node_status field from peer %s: %v", peerID, err)
		if !isSelf {
			_ = s.applyBanScore(peerID, ReasonProtocolViolation)
		}
		return
	}

	notificationBestHeight := nodeStatusMessage.BestHeight
	// sanitizeAdvertisedTip below replaces this with a parsed hash, but only
	// when BestHeight > 0; otherwise this raw string is what reaches WebSocket
	// clients. It is bounded here rather than in sanitizeNodeStatusMessage so
	// that sanitizeAdvertisedTip still sees the value the peer actually sent.
	notificationBestBlockHash := sanitizePeerHexString(nodeStatusMessage.BestBlockHash, maxPeerHexStringLen)
	// sanitizedHeights is only ever produced by sanitizeAdvertisedTip: addPeer
	// below is gated on sanitizedTipOK, so its zero value never reaches the
	// registry.
	var sanitizedHeights peerHeightClaim
	var sanitizedBestBlockHash *chainhash.Hash
	sanitizedTipOK := false

	// Check that sender ID matches the claimed peer ID
	if peerID != nodeStatusMessage.PeerID {
		s.logger.Errorf("[handleNodeStatusTopic] peer ID spoofing detected: from=%s claimed=%s", peerID, nodeStatusMessage.PeerID)
		_ = s.applyBanScore(peerID, ReasonProtocolViolation)
		return
	}

	if nodeStatusMessage.BaseURL != "" {
		// Validate BaseURL to prevent SSRF attacks
		if err := s.validateDataHubURL(nodeStatusMessage.BaseURL); err != nil {
			s.logger.Errorf("[handleNodeStatusTopic] invalid BaseURL from peer %s: %v", peerID, err)
			_ = s.applyBanScore(peerID, ReasonProtocolViolation)
			return
		}

		// A blacklisted BaseURL must not reach the peer registry, but
		// node_status is telemetry: keep the message with the URL removed
		// instead of hiding the peer from monitoring. This only stops fresh
		// registrations; a URL stored before its host was blacklisted stays in
		// the registry and is filtered at the point of use instead
		// (GetPeersForCatchup and PeerSelector.isEligible).
		if s.isBlacklistedBaseURL(nodeStatusMessage.BaseURL) {
			s.logger.Warnf("[handleNodeStatusTopic] removed blacklisted BaseURL %s from node_status of peer %s", nodeStatusMessage.BaseURL, peerID)
			nodeStatusMessage.BaseURL = ""
		}
	}

	if !isSelf && nodeStatusMessage.BestHeight > 0 && nodeStatusMessage.PeerID != "" {
		var ok bool
		sanitizedHeights, sanitizedBestBlockHash, ok = s.sanitizeAdvertisedTip(nodeStatusMessage.PeerID, nodeStatusMessage.BestHeight, nodeStatusMessage.BestBlockHash, s.getLocalHeight(ctx))
		if ok {
			sanitizedTipOK = true
			// Only the registry copy below is capped. notificationBestHeight
			// keeps the height the peer actually advertised: the cap is a
			// bound on what an unvalidated claim may influence, not a
			// statement about the peer, and a node still catching up would
			// otherwise report every peer at localHeight+maxLead — a number
			// no peer ever sent, shown next to that peer's real tip hash.
			notificationBestBlockHash = sanitizedBestBlockHash.String()
		} else {
			notificationBestHeight = 0
			notificationBestBlockHash = ""
		}
	}

	// Skip further processing for our own messages (peer height updates, etc.)
	// but still forward to WebSocket
	if !isSelf {
		s.logger.Debugf("[handleNodeStatusTopic] Processing node_status from remote peer %s (peer_id: %s)", peerID, nodeStatusMessage.PeerID)

		// Update last message time for the sender and originator with client name
		s.updatePeerLastMessageTime(peerID, nodeStatusMessage.PeerID)

		// Track bytes received from this message
		s.updateBytesReceived(peerID, nodeStatusMessage.PeerID, uint64(len(m)))

		// Skip processing peerID unhealthy peers (but still forward to WebSocket for monitoring)
		if s.shouldSkipUnhealthyPeer(peerID, "handleNodeStatusTopic") {
			s.logger.Debugf("[handleNodeStatusTopic] Skipping peer data processing peerID unhealthy peer %s, but forwarding to WebSocket", peerID)
			// Set isSelf to true to skip peer data updates below while still forwarding to WebSocket
			isSelf = true
		}
	} else {
		s.logger.Debugf("[handleNodeStatusTopic] forwarding our own node status (peer_id: %s) with is_self=true", nodeStatusMessage.PeerID)
	}

	// Send to notification channel for WebSocket clients
	select {
	case s.notificationCh <- &notificationMsg{
		Timestamp:                 time.Now().UTC().Format(isoFormat),
		Type:                      "node_status",
		BaseURL:                   nodeStatusMessage.BaseURL,
		PeerID:                    nodeStatusMessage.PeerID,
		Version:                   nodeStatusMessage.Version,
		CommitHash:                nodeStatusMessage.CommitHash,
		BestBlockHash:             notificationBestBlockHash,
		BestHeight:                notificationBestHeight,
		TxCount:                   nodeStatusMessage.TxCount,
		SubtreeCount:              nodeStatusMessage.SubtreeCount,
		FSMState:                  nodeStatusMessage.FSMState,
		StartTime:                 nodeStatusMessage.StartTime,
		Uptime:                    nodeStatusMessage.Uptime,
		ClientName:                nodeStatusMessage.ClientName,
		MinerName:                 nodeStatusMessage.MinerName,
		ListenMode:                nodeStatusMessage.ListenMode,
		ChainWork:                 nodeStatusMessage.ChainWork,
		SyncPeerID:                nodeStatusMessage.SyncPeerID,
		SyncPeerHeight:            nodeStatusMessage.SyncPeerHeight,
		SyncPeerBlockHash:         nodeStatusMessage.SyncPeerBlockHash,
		SyncConnectedAt:           nodeStatusMessage.SyncConnectedAt,
		MinMiningTxFee:            nodeStatusMessage.MinMiningTxFee,
		FeePolicy:                 nodeStatusMessage.FeePolicy,
		ConnectedPeersCount:       nodeStatusMessage.ConnectedPeersCount,
		LegacyConnectedPeersCount: nodeStatusMessage.LegacyConnectedPeersCount,
		Storage:                   nodeStatusMessage.Storage,
	}:
	default:
		notificationDropped("node_status")
		s.logger.Warnf("[handleNodeStatusTopic] notification channel full, dropped node_status notification for %s", nodeStatusMessage.PeerID)
	}

	// Update peer height if provided (but not for our own messages). An
	// unverifiable tip (missing, short or malformed hash) skips the addPeer
	// below, which leaves the stored height, hash, client name and DataHub
	// URL unchanged.
	if !isSelf && nodeStatusMessage.BestHeight > 0 && nodeStatusMessage.PeerID != "" {
		peerID, err := peer.Decode(nodeStatusMessage.PeerID)
		if err != nil {
			s.logger.Errorf("[handleNodeStatusTopic] failed to decode peer ID %s: %v", nodeStatusMessage.PeerID, err)
			return
		}

		if sanitizedTipOK {
			s.addPeer(peerID, nodeStatusMessage.ClientName, sanitizedHeights, sanitizedBestBlockHash, nodeStatusMessage.BaseURL)
			s.logger.Debugf("[handleNodeStatusTopic] Updated block hash %s for peer %s", notificationBestBlockHash, peerID)
		}

		// Update storage mode if provided
		// Store whether the peer is a full node or pruned node
		if nodeStatusMessage.Storage != "" {
			s.updateStorage(peerID, nodeStatusMessage.Storage)
			s.logger.Debugf("[handleNodeStatusTopic] Updated storage mode to %s for peer %s", nodeStatusMessage.Storage, peerID)
		}
	}

	// Also ensure the sender is in the registry
	if !isSelf && peerID != "" {
		if senderID, err := peer.Decode(peerID); err == nil {
			s.addPeer(senderID, "", peerHeightClaim{}, nil, "")
		}
	}
}

// connectedPeersProbeTTL bounds how often the sender-side duplicate guards may
// walk the connection list: GetPeers does per-peer work (connection lookup and
// multiaddr formatting) and handleSubtreeNotification runs once per subtree.
// The staleness cost is one guard decision made on a peer set up to this old —
// at worst a briefly missed suppression or a marker armed moments before the
// last peer left, both self-healing on the next probe.
const connectedPeersProbeTTL = 2 * time.Second

// peersProbe is one cached "any peer connected" answer.
type peersProbe struct {
	nonEmpty  bool
	checkedAt time.Time
}

// hasConnectedPeers reports whether any peer is currently connected, cached
// for connectedPeersProbeTTL.
func (s *Server) hasConnectedPeers() bool {
	if v := s.connectedPeersProbe.Load(); v != nil && time.Since(v.checkedAt) < connectedPeersProbeTTL {
		return v.nonEmpty
	}

	nonEmpty := false
	if s.P2PClient != nil {
		for _, p := range s.P2PClient.GetPeers() {
			if len(p.Addrs) > 0 {
				nonEmpty = true
				break
			}
		}
	}
	s.connectedPeersProbe.Store(&peersProbe{nonEmpty: nonEmpty, checkedAt: time.Now()})

	return nonEmpty
}

// handleBlockNotification announces a block on NotificationType_Block. It only
// publishes once the block's subtrees are validated (meta.SubtreesSet): in
// optimistic-mining mode for peer blocks, AddBlock runs before block.Valid's
// block-level checks (header contextual rules, old-block-ID / double-spend
// checks) finish in a background goroutine — the block's subtrees are already
// fully validated and their files already stored by the time AddBlock runs, in
// both optimistic and normal validation, so this is not about a peer being
// unable to fetch the subtrees we announce. It is about not relaying a block
// to the rest of the network before this node's own background integrity
// check on it has finished, even though optimistic mining's actual benefit
// (mining on top of the block sooner) is purely local and does not need the
// announcement to happen early. The block is announced instead once
// NotificationType_BlockSubtreesSet fires for it, via
// handleBlockSubtreesSetNotification below.
func (s *Server) handleBlockNotification(ctx context.Context, hash *chainhash.Hash) error {
	return s.announceBlock(ctx, hash, false)
}

// handleBlockSubtreesSetNotification announces a block on
// NotificationType_BlockSubtreesSet, sent once SetBlockSubtreesSet runs for
// it (services/blockchain/Server.go). This is what makes optimistic-mode peer
// blocks — whose earlier Block notification arrived before block.Valid
// finished in the background and so was not announced by
// handleBlockNotification — get announced at all, and it is when the normal
// (non-optimistic) validation path first announces a peer block too, since it
// also defers AddBlock's SubtreesSet option to after validation completes.
//
// There is deliberately no check that the block is still the tip or on the
// main chain. Before this gate existed every added block was announced on
// AddBlock, side-chain blocks included, so that is unchanged. What differs is
// timing: a block whose flag the periodic sweep sets late is announced late,
// possibly after the tip has moved on.
func (s *Server) handleBlockSubtreesSetNotification(ctx context.Context, hash *chainhash.Hash) error {
	return s.announceBlock(ctx, hash, true)
}

// announceBlock is the shared implementation behind handleBlockNotification
// and handleBlockSubtreesSetNotification. viaSubtreesSetNotification tells it
// which of the two notifications is being processed, which matters only for
// the preAnnouncedBlockHashes duplicate check below — everything else
// (dedup against the current tip, the invalid check, message construction,
// field validation, publish, and the node_status refresh) is identical
// either way.
func (s *Server) announceBlock(ctx context.Context, hash *chainhash.Hash, viaSubtreesSetNotification bool) error {
	if s.settings.P2P.ListenMode == settings.ListenModeListenOnly || s.settings.P2P.ListenMode == settings.ListenModeSilent {
		return nil
	}

	ctxLogger := s.logger.WithTraceContext(ctx)

	// A blockchain-subscription reconnect replays the current tip notification
	// (sendInitialNotification / the client's lastBlockNotification replay), so
	// a flapping blockchain stream would re-gossip the same hash with a fresh
	// seqno — a replay to peers that suppress and spam-score repeats. Suppress
	// consecutive duplicates only: a reorg away and back changes the announced
	// hash in between and still gets through. This guard is symmetric across
	// both notification types: whichever of the two most recently announced a
	// hash arms it, and either can trip it next.
	if last := s.lastAnnouncedBlockHash.Load(); last != nil && last.IsEqual(hash) {
		ctxLogger.Debugf("[announceBlock] suppressing repeat announcement of current tip %s", hash.String())
		return nil
	}

	// A block whose subtrees were already set when it was added (block
	// assembly's locally-mined path, and the quick-validate/catchup path) gets
	// announced here by the Block notification below, before this function
	// ever sees a BlockSubtreesSet notification for it. Both of those paths
	// still call SetBlockSubtreesSet afterwards for unrelated reasons (the
	// former so blockvalidation's setMined listener runs, the latter as part
	// of updateSubtreesDAH), which fires a second, BlockSubtreesSet,
	// notification for the SAME hash — announcing again here would gossip the
	// block twice. preAnnouncedBlockHashes is written only by the
	// viaSubtreesSetNotification=false (Block) branch below and consumed only
	// here, so it never affects a same-type re-announcement: the
	// lastAnnouncedBlockHash guard above, and the reorg-away-and-back case its
	// comment describes, stay a Block-notification-only concern that this
	// check cannot see (that case is exercised purely through repeated Block
	// notifications, e.g. TestHandleBlockNotification_SuppressesConsecutiveDuplicateTip,
	// so it never reaches this branch at all).
	// Nil-checked because tests build a Server literal directly rather than
	// through NewServer; a nil map here just disables this specific dedup
	// (the lastAnnouncedBlockHash guard above still applies), matching the
	// other pointer-shaped optional fields on Server (e.g. registryBatcher).
	if viaSubtreesSetNotification && s.preAnnouncedBlockHashes != nil {
		if _, ok := s.preAnnouncedBlockHashes.Get(*hash); ok {
			s.preAnnouncedBlockHashes.Delete(*hash)
			ctxLogger.Debugf("[announceBlock] block %s already announced when its subtrees were set at add time, skipping duplicate BlockSubtreesSet announcement", hash.String())

			return nil
		}
	}

	var msgBytes []byte

	h, meta, err := s.blockchainClient.GetBlockHeader(ctx, hash)
	if err != nil {
		return errors.NewError("error getting block header and meta for BlockMessage", err)
	}

	if meta.Invalid {
		// do not announce invalid blocks
		ctxLogger.Infof("[announceBlock] Not announcing invalid block %s", hash.String())
		return nil
	}

	// subtrees_set is not just about subtree data: on the validation paths,
	// updateSubtreesDAH sets it only after block.Valid succeeds (both the
	// optimistic and normal paths defer it to there), not merely once the
	// subtrees are servable (those are already valid and stored before AddBlock
	// runs, in either path). It is not a guarantee that the check passed,
	// though. The periodic processSubtreesNotSet sweep also calls
	// updateSubtreesDAH, on every block whose flag is still false, and that
	// includes an optimistic block whose background check exited without
	// success and is waiting for revalidation (a failed header-ID lookup, a
	// non-invalid block.Valid error, or a failed attempt to record the block as
	// invalid). If the sweep reaches such a block before its revalidation
	// finishes, the block is announced. That is no worse than before this gate
	// existed, when every block was announced on AddBlock. The sweep cannot
	// simply skip these blocks: a successful reValidateBlock never calls
	// updateSubtreesDAH, so after a transient failure the sweep is the only
	// thing that sets the flag, and setMined depends on it. The BlockSubtreesSet
	// notification announces the block once the flag is set. Defensively
	// applied to both notification types, though a BlockSubtreesSet
	// notification should never observe this false: the store update and cache
	// invalidation in SetBlockSubtreesSet happen before it sends the
	// notification.
	if !meta.SubtreesSet {
		ctxLogger.Debugf("[announceBlock] not yet announcing block %s, subtrees not set", hash.String())
		return nil
	}

	blockMessage := BlockMessage{
		Hash:       hash.String(),
		Height:     meta.Height,
		DataHubURL: s.AssetHTTPAddressURL,
		PeerID:     s.P2PClient.GetID(),
		Header:     hex.EncodeToString(h.Bytes()),
		ClientName: s.settings.ClientName,
	}

	// Self-check against the bounds we enforce on ingress, so a local
	// misconfiguration surfaces here as a loud error instead of getting this
	// node scored and banned by every peer. Unlike node_status, a violation
	// hard-fails rather than degrading: every field here is structurally
	// required — hash and header are machine-generated, and receivers score an
	// empty DataHubURL just like a malformed one — so there is no safe reduced
	// form of a block announcement to publish.
	blockMessage.sanitizeFields()

	if err := blockMessage.validateFields(); err != nil {
		return errors.NewError("blockMessage failed gossip field validation, not publishing", err)
	}

	// An empty or unroutable DataHubURL is scored as a protocol violation by
	// every receiver (checkDataHubURL); the once-per-process check below warns
	// loudly but keeps publishing, since suppressing would also silence dev
	// setups that legitimately advertise private addresses to peers configured
	// to accept them.
	s.checkStaticGossipURLs()

	// The topic size cap on the marshalled bytes is enforced centrally in
	// publishToNetwork.
	msgBytes, err = json.Marshal(blockMessage)
	if err != nil {
		return errors.NewError("blockMessage - json marshal error", err)
	}

	sent, err := s.publishToNetwork(ctx, s.blockTopicName, msgBytes)
	if err != nil {
		return errors.NewError("blockMessage - publish error", err)
	}

	// Record the tip only when the publish gate actually sent it AND there was
	// someone to reach: the gate drops block publishes in degraded FSM states
	// (returning nil), and a GossipSub publish into an empty mesh succeeds
	// silently — recording either would suppress the re-announcement a
	// later-connecting or recovering peer needs. The connected-peer set is a
	// proxy for the topic mesh.
	if sent && s.hasConnectedPeers() {
		s.lastAnnouncedBlockHash.Store(hash)

		// Only the Block-notification branch records this: it is what
		// handleBlockSubtreesSetNotification's duplicate check above consumes,
		// and a BlockSubtreesSet announcement never needs to arm it, since
		// nothing ever consumes an entry written from that side.
		if !viaSubtreesSetNotification && s.preAnnouncedBlockHashes != nil {
			s.preAnnouncedBlockHashes.Set(*hash, struct{}{})
		}
	}

	// Also send a node_status update when best block changes
	if err = s.handleNodeStatusNotification(ctx); err != nil {
		// Log the error but don't fail the block notification
		ctxLogger.Warnf("[announceBlock] error sending node status update: %v", err)
	}

	return nil
}

// nodeStatusPublishInterval is how often the node status is recomputed and
// published. Each publish is bounded to this interval so one wedged blockchain
// call cannot stall the publisher (and freeze the latestNodeStatus cache) forever.
// Declared as a var (not const) so tests can shorten it; not exposed to settings
// because it is an internal telemetry cadence, not a behavioural knob. The
// default comes from the shared registry-cadence package: the Blockchain
// service's registry TTL floor is derived from this same number.
var nodeStatusPublishInterval = peerregistry.NodeStatusPublishInterval

func (s *Server) publishNodeStatus(ctx context.Context) {
	ticker := time.NewTicker(nodeStatusPublishInterval)
	defer ticker.Stop()

	publish := func() {
		tickCtx, cancel := context.WithTimeout(ctx, nodeStatusPublishInterval)
		defer cancel()

		if err := s.handleNodeStatusNotification(tickCtx); err != nil {
			s.logger.Errorf("[publishNodeStatus] error sending node status: %v", err)
		}
	}

	// Publish initial status immediately
	publish()

	for {
		select {
		case <-ctx.Done():
			s.logger.Infof("[publishNodeStatus] node status publisher shutting down")
			return
		case <-ticker.C:
			publish()
		}
	}
}

// getNodeStatusMessage creates a notification message with the current node's status.
// This is used both for periodic broadcasts and for sending to newly connected WebSocket clients.
//
// Every fallible lookup carries forward the corresponding fields of the last
// cached status when it fails: the zero-value defaults (height 0, fsm_state
// UNKNOWN, storage "pruned", 0 counts) are indistinguishable from real values,
// and this message is cached, broadcast to websocket clients, and published to
// the gossip network, where peers use it for sync-peer selection. This also
// covers a context deadline expiring mid-computation: the remaining lookups
// fail and their fields fall back to the last known-good values.
func (s *Server) getNodeStatusMessage(ctx context.Context) *notificationMsg {
	cached := s.latestNodeStatus.Load()

	// Get best block info
	var bestBlockHeader *model.BlockHeader
	var bestBlockMeta *model.BlockHeaderMeta
	var err error

	if s.blockchainClient != nil {
		bestBlockHeader, bestBlockMeta, err = s.blockchainClient.GetBestBlockHeader(ctx)
	}

	bestHeaderFailed := err != nil
	if bestHeaderFailed {
		s.logger.Errorf("[getNodeStatusMessage] error getting best block header: %s", err)
		// The formatted best-block fields are backfilled from the cached status
		// below; genesis is the fallback only when there is no cached status.
		bestBlockHeader = nil
		bestBlockMeta = nil

		if cached == nil {
			bestBlockHeader = model.GenesisBlockHeader
			bestBlockMeta = model.GenesisBlockHeaderMeta
		}
	}

	// Calculate uptime
	uptime := time.Since(s.startTime).Seconds()

	// Get FSM state from blockchain client
	fsmState := "UNKNOWN"
	if s.blockchainClient != nil {
		currentState, fsmErr := s.blockchainClient.GetFSMCurrentState(ctx)
		switch {
		case fsmErr != nil:
			s.logger.Warnf("[getNodeStatusMessage] error getting FSM state: %s", fsmErr)

			if cached != nil {
				fsmState = cached.FSMState
			}
		case currentState != nil:
			// Convert FSMStateType to string
			fsmState = currentState.String()
		}
	}

	// Get client name from settings. Sanitized so a locally misconfigured
	// value cannot make remote peers score us for a protocol violation.
	clientName := ""
	if s.settings != nil {
		clientName = sanitizePeerDisplayString(s.settings.ClientName, maxPeerDisplayStringLen)
	}

	// Get miner name from the best block metadata. This is extracted from the
	// coinbase scriptSig, so it is chosen by whoever mined the block rather than
	// by us - bound it like any other untrusted display string before it is
	// forwarded to WebSocket clients and published to peers.
	minerName := ""
	if bestBlockMeta != nil {
		minerName = sanitizePeerDisplayString(bestBlockMeta.Miner, maxPeerDisplayStringLen)
	}

	// Get block hash string
	blockHashStr := ""
	if bestBlockHeader != nil {
		hash := bestBlockHeader.Hash()
		if hash != nil {
			blockHashStr = hash.String()
		}
	}

	// Get height
	height := uint32(0)
	if bestBlockMeta != nil {
		height = bestBlockMeta.Height
	}

	// Get chainwork
	chainWorkStr := ""
	if bestBlockMeta != nil && bestBlockMeta.ChainWork != nil {
		chainWorkStr = hex.EncodeToString(bestBlockMeta.ChainWork)
	}

	// Carry forward the last known-good best-block fields when the lookup failed
	if bestHeaderFailed && cached != nil {
		blockHashStr = cached.BestBlockHash
		height = cached.BestHeight
		chainWorkStr = cached.ChainWork
		minerName = cached.MinerName
	}

	// Get sync peer information
	syncPeerID := ""
	syncPeerHeight := uint32(0)
	syncPeerBlockHash := ""
	syncConnectedAt := int64(0)

	// Get current sync peer
	syncPeer := s.getSyncPeer()
	if syncPeer != "" {
		syncPeerID = syncPeer.String()

		// Track when we first connected to this sync peer
		if existingTime, ok := s.syncConnectionTimes.Load(syncPeerID); ok {
			syncConnectedAt = existingTime.(int64)
		} else {
			// First time connecting to this sync peer
			syncConnectedAt = time.Now().Unix()
			s.syncConnectionTimes.Store(syncPeerID, syncConnectedAt)
			s.logger.Debugf("[getNodeStatusMessage] Recording sync connection time for peer %s: %d", syncPeerID, syncConnectedAt)
		}

		// Drop entries for previous sync peers so the map only tracks the current one
		s.syncConnectionTimes.Range(func(key, value any) bool {
			if key != syncPeerID {
				s.syncConnectionTimes.Delete(key)
			}
			return true
		})

		// Get sync peer's height and block hash
		for _, peerInfo := range s.P2PClient.GetPeers() {
			if peerInfo.ID == syncPeer.String() {
				// Get the peer's best block hash from registry
				if pInfo, exists := s.getPeer(syncPeer); exists {
					if pInfo.BlockHash != nil {
						syncPeerBlockHash = pInfo.BlockHash.String()
					}

					syncPeerHeight = pInfo.Height
				}
				break
			}
		}
	} else {
		// No sync peer - clear any old connection time tracking
		s.syncConnectionTimes.Range(func(key, value any) bool {
			s.syncConnectionTimes.Delete(key)
			return true
		})
	}

	// Get peer ID safely
	peerID := ""
	if s.P2PClient != nil {
		peerID = s.P2PClient.GetID()
	}

	// Get version, commit, and listen mode safely
	version := ""
	commit := ""
	listenMode := ""

	if s.settings != nil {
		version = s.settings.Version
		commit = s.settings.Commit
		listenMode = s.settings.P2P.ListenMode
	}

	// Get start time safely
	startTime := int64(0)
	if !s.startTime.IsZero() {
		startTime = s.startTime.Unix()
	}

	// Suppress DataHub and propagation URLs in non-publishing modes so this node
	// cannot be selected as a sync source by remote peers.
	suppressURLs := s.settings.P2P.ListenMode == settings.ListenModeListenOnly ||
		s.settings.P2P.ListenMode == settings.ListenModeSilent

	baseURL := s.AssetHTTPAddressURL
	if suppressURLs {
		baseURL = ""
	}

	propagationURL := s.PropagationURL
	if suppressURLs {
		propagationURL = ""
	}

	// Get minimum mining transaction fee from settings
	// Use a pointer to distinguish between nil (unknown) and 0 (no fee)
	var minMiningTxFee *float64
	var feePolicy *FeePolicy
	if s.settings != nil && s.settings.Policy != nil {
		feePolicy = policyFromSettings(s.settings.Policy)
		if feePolicy != nil {
			// Keep legacy and new fields consistent: only advertise the
			// scalar fee when the full policy is valid.
			fee := s.settings.Policy.GetMinMiningTxFee()
			minMiningTxFee = &fee
			s.logger.Debugf("[getNodeStatusMessage] MinMiningTxFee from settings: %f", fee)
		} else {
			// Warn once per process — this is published every status tick (~10s),
			// so without the gate a bad config would spam the logs.
			s.invalidPolicyWarnOnce.Do(func() {
				s.logger.Warnf("[getNodeStatusMessage] policy settings invalid (NaN/Inf, negative, or out of uint64 range); omitting fee fields from node_status until config is corrected")
			})
			s.logger.Debugf("[getNodeStatusMessage] policy still invalid; fee fields remain omitted")
		}
	} else {
		// For our own node, we always know the fee (even if it's 0)
		// Only leave nil for messages from other peers
		defaultFee := float64(0)
		minMiningTxFee = &defaultFee
		s.logger.Debugf("[getNodeStatusMessage] Policy settings not available, using default MinMiningTxFee: %f", defaultFee)
	}

	// Get connected peers count from the registry. The registry also holds
	// gossiped/disconnected peers, so count only directly connected ones.
	// Precisely: peers with an open libp2p connection that have authored at
	// least one gossip message since process start — liveness derives from
	// the message bus's topic-peer set, so a connected-but-silent peer is
	// invisible until its first message. A flag can lag reality by up to
	// reputationCacheTTL after a connect and by up to one cleanup interval
	// after a disconnect.
	// The two transports are counted separately: ConnectedPeersCount keeps
	// its established libp2p-only meaning for every node already consuming
	// this gossip message, and legacy peers get their own figure.
	connectedPeersCount := 0
	legacyConnectedPeersCount := 0

	if s.peerRegistry != nil {
		allPeers, listErr := s.peerRegistry.ListPeers(ctx, nil, 0, 0, false, false)
		if listErr != nil {
			s.logger.Warnf("[getNodeStatusMessage] ListPeers failed: %v", listErr)

			if cached != nil {
				connectedPeersCount = cached.ConnectedPeersCount
				legacyConnectedPeersCount = cached.LegacyConnectedPeersCount
			}
		} else {
			for _, p := range allPeers {
				if !p.IsConnected {
					continue
				}

				if p.TransportType == blockchain_api.TransportType_TRANSPORT_WIRE_PROTOCOL {
					legacyConnectedPeersCount++
					continue
				}

				connectedPeersCount++
			}
		}
	}

	// Get block assembly state (tx count and subtree count)
	txCount := uint64(0)
	subtreeCount := uint32(0)
	if s.blockAssemblyClient != nil {
		if state, baErr := s.blockAssemblyClient.GetBlockAssemblyState(ctx); baErr == nil && state != nil {
			txCount = state.TxCount
			subtreeCount = state.SubtreeCount
		} else if baErr != nil {
			s.logger.Debugf("[getNodeStatusMessage] Failed to get block assembly state: %v", baErr)

			if cached != nil {
				txCount = cached.TxCount
				subtreeCount = cached.SubtreeCount
			}
		}
	}

	// Determine storage mode (full vs pruned) based on block persister status
	// Query block persister height from blockchain state. A lookup error keeps
	// the cached storage mode below: the error is expected on nodes without a
	// block persister (state key absent), and on transient failures recomputing
	// from a zero height would misreport a full node as pruned.
	var blockPersisterHeight uint32
	persisterHeightFailed := false
	if s.blockchainClient != nil {
		if stateData, stateErr := s.blockchainClient.GetState(ctx, "BlockPersisterHeight"); stateErr != nil {
			persisterHeightFailed = true
			s.logger.Debugf("[getNodeStatusMessage] BlockPersisterHeight state unavailable: %v", stateErr)
		} else if len(stateData) >= 4 {
			blockPersisterHeight = binary.LittleEndian.Uint32(stateData)
		}
	}

	retentionWindow := uint32(0)
	if s.settings != nil && s.settings.GlobalBlockHeightRetention > 0 {
		retentionWindow = s.settings.GlobalBlockHeightRetention
	}

	prunerBlockTrigger := ""
	if s.settings != nil {
		prunerBlockTrigger = s.settings.Pruner.BlockTrigger
	}

	storage := util.DetermineStorageMode(blockPersisterHeight, height, retentionWindow, prunerBlockTrigger)
	if persisterHeightFailed && cached != nil {
		storage = cached.Storage
	}

	s.logger.Debugf("[getNodeStatusMessage] Determined storage=%q for this node (persisterHeight=%d, bestHeight=%d, retention=%d, prunerTrigger=%s)",
		storage, blockPersisterHeight, height, retentionWindow, prunerBlockTrigger)

	msg := &notificationMsg{
		Timestamp:                 time.Now().UTC().Format(isoFormat),
		Type:                      "node_status",
		BaseURL:                   baseURL,
		PropagationURL:            propagationURL,
		PeerID:                    peerID,
		Version:                   version,
		CommitHash:                commit,
		BestBlockHash:             blockHashStr,
		BestHeight:                height,
		TxCount:                   txCount,
		SubtreeCount:              subtreeCount,
		FSMState:                  fsmState,
		StartTime:                 startTime,
		Uptime:                    uptime,
		ClientName:                clientName,
		MinerName:                 minerName,
		ListenMode:                listenMode,
		ChainWork:                 chainWorkStr,
		SyncPeerID:                syncPeerID,
		SyncPeerHeight:            syncPeerHeight,
		SyncPeerBlockHash:         syncPeerBlockHash,
		SyncConnectedAt:           syncConnectedAt,
		MinMiningTxFee:            minMiningTxFee,
		FeePolicy:                 feePolicy,
		ConnectedPeersCount:       connectedPeersCount,
		LegacyConnectedPeersCount: legacyConnectedPeersCount,
		Storage:                   storage,
	}

	// Cache the status so sendInitialNodeStatuses can serve new websocket
	// clients without blocking on blockchain gRPC. Failed lookups above carried
	// forward the last known-good fields, so the cached copy never regresses to
	// zero values, and the cache always matches what this call broadcasts.
	s.latestNodeStatus.Store(msg)

	return msg
}

// checkStaticGossipURLs evaluates the static outbound URL config once,
// logging each problem a single time per process. AssetHTTPAddressURL is
// checked against both the gossip length/charset bound and the SSRF rules
// receivers score on (validateDataHubURL), so the committed default —
// localhost asset_httpAddress with asset_httpPublicAddress unset — produces
// exactly one loud warning instead of an error per publish tick.
//
// The SSRF half is a heuristic, not a security property: validateDataHubURL
// reads OUR AllowPrivateIPs, which governs what this node accepts from peers,
// not what peers accept from us. A publisher at the default false whose peers
// all run true withholds a private BaseURL those peers would have used —
// judged the safer default, since the reverse mismatch gets the node scored.
//
// Only node_status degrades on a bad verdict (BaseURL blanked, message still
// published): an empty BaseURL is legal there on ingress. Block and subtree
// announcements are useless without a fetchable URL and receivers score an
// empty DataHubURL just like a malformed one, so those publish unchanged and
// the warning below is the operator's signal that peers will score them.
func (s *Server) checkStaticGossipURLs() {
	s.staticURLCheckOnce.Do(func() {
		if err := checkGossipString("base_url", s.AssetHTTPAddressURL, maxGossipURLLen); err != nil {
			s.assetURLErr = err
		} else if err := s.validateDataHubURL(s.AssetHTTPAddressURL); err != nil {
			s.assetURLErr = err
		}

		if s.assetURLErr != nil {
			s.logger.Warnf("[checkStaticGossipURLs] DataHubURL %q will be scored as a protocol violation by peers: %v - expected on a deliberately private node, which keeps gossiping with node_status BaseURL blanked and simply cannot be fetched from; set asset_httpPublicAddress when this node should be a reachable source", s.AssetHTTPAddressURL, s.assetURLErr)
		}

		if err := checkGossipString("propagation_url", s.PropagationURL, maxGossipURLLen); err != nil {
			s.propagationURLErr = err
			s.logger.Warnf("[checkStaticGossipURLs] PropagationURL breaches the gossip field bounds and will be omitted from node_status: %v", err)
		}
	})
}

func (s *Server) handleNodeStatusNotification(ctx context.Context) error {
	// Bound the status computation to a fraction of the publish interval so a
	// wedged blockchain call cannot consume the whole tick budget and hand the
	// P2P publish below an already-expired context.
	computeCtx, cancelCompute := context.WithTimeout(ctx, nodeStatusPublishInterval/2)
	msg := s.getNodeStatusMessage(computeCtx)

	cancelCompute()

	if msg == nil {
		return errors.NewError("failed to get node status message", nil)
	}

	// Send to local WebSocket clients before attempting the P2P publish: local
	// monitoring must not depend on gossip succeeding, and the cache inside
	// getNodeStatusMessage serves newly connecting clients this same message,
	// so already-connected clients must receive it too.
	select {
	case s.notificationCh <- msg:
	default:
		notificationDropped("node_status")
		s.logger.Warnf("[handleNodeStatusNotification] notification channel full, dropped node_status notification for %s", msg.PeerID)
	}

	// In silent mode, skip publishing to the P2P network so the node remains undiscoverable.
	if s.settings.P2P.ListenMode == settings.ListenModeSilent {
		s.logger.Debugf("[handleNodeStatusNotification] Silent mode - skipping P2P publish, forwarded to WebSocket only")
		return nil
	}

	// Create the NodeStatusMessage for P2P publishing
	nodeStatusMessage := NodeStatusMessage{
		Type:                      "node_status",
		BaseURL:                   msg.BaseURL,
		PropagationURL:            msg.PropagationURL,
		PeerID:                    msg.PeerID,
		Version:                   msg.Version,
		CommitHash:                msg.CommitHash,
		BestBlockHash:             msg.BestBlockHash,
		BestHeight:                msg.BestHeight,
		TxCount:                   msg.TxCount,
		SubtreeCount:              msg.SubtreeCount,
		FSMState:                  msg.FSMState,
		StartTime:                 msg.StartTime,
		Uptime:                    msg.Uptime,
		ClientName:                msg.ClientName,
		MinerName:                 msg.MinerName,
		ListenMode:                msg.ListenMode,
		ChainWork:                 msg.ChainWork,
		SyncPeerID:                msg.SyncPeerID,
		SyncPeerHeight:            msg.SyncPeerHeight,
		SyncPeerBlockHash:         msg.SyncPeerBlockHash,
		SyncConnectedAt:           msg.SyncConnectedAt,
		MinMiningTxFee:            msg.MinMiningTxFee,
		FeePolicy:                 msg.FeePolicy,
		ConnectedPeersCount:       msg.ConnectedPeersCount,
		LegacyConnectedPeersCount: msg.LegacyConnectedPeersCount,
		Storage:                   msg.Storage,
	}

	// Self-check against the bounds we enforce on ingress, so a local
	// misconfiguration surfaces here instead of getting this node scored and
	// banned by every peer. Local WebSocket clients already received the
	// status above, so monitoring does not depend on this publish.
	sanitizeNodeStatusMessage(&nodeStatusMessage)

	// The URLs are optional in a node_status: a violation (oversized or
	// non-printable operator config, or a BaseURL peers would score under
	// their SSRF check) blanks the field and keeps publishing — mirroring the
	// blacklisted-BaseURL handling on ingress — so a pathological URL degrades
	// sync-source discovery instead of taking the node off gossip entirely.
	// Only PeerID (machine-generated) remains a hard failure. The verdicts are
	// computed (and logged) once: the URLs are static config.
	s.checkStaticGossipURLs()

	if s.assetURLErr != nil {
		nodeStatusMessage.BaseURL = ""
	}

	if s.propagationURLErr != nil {
		nodeStatusMessage.PropagationURL = ""
	}

	if err := nodeStatusMessage.validateFields(); err != nil {
		return errors.NewError("nodeStatusMessage failed gossip field validation, not publishing", err)
	}

	msgBytes, err := json.Marshal(nodeStatusMessage)
	if err != nil {
		return errors.NewError("nodeStatusMessage - json marshal error", err)
	}

	// JSON escaping can expand the in-bounds URLs enough to breach the topic
	// cap peers enforce on the marshalled bytes. Degrade the same way as an
	// invalid URL above — drop the optional URLs and re-marshal once — instead
	// of hard-failing on config that every tick would resubmit;
	// publishToNetwork still enforces the cap as the final backstop.
	if len(msgBytes) > maxNodeStatusMessageSize && (nodeStatusMessage.BaseURL != "" || nodeStatusMessage.PropagationURL != "") {
		s.logger.Errorf("[handleNodeStatusNotification] marshalled size %d exceeds cap %d, publishing node_status without the optional URLs", len(msgBytes), maxNodeStatusMessageSize)
		nodeStatusMessage.BaseURL = ""
		nodeStatusMessage.PropagationURL = ""

		if msgBytes, err = json.Marshal(nodeStatusMessage); err != nil {
			return errors.NewError("nodeStatusMessage - json marshal error", err)
		}
	}

	s.logger.Infof("[handleNodeStatusNotification] P2P publishing node_status to topic %s (height=%d, version=%s, storage=%q)", s.nodeStatusTopicName, nodeStatusMessage.BestHeight, nodeStatusMessage.Version, nodeStatusMessage.Storage)
	s.logger.Debugf("[handleNodeStatusNotification] JSON payload: %s", string(msgBytes))

	if _, err = s.publishToNetwork(ctx, s.nodeStatusTopicName, msgBytes); err != nil {
		return errors.NewError("nodeStatusMessage - publish error", err)
	}

	s.logger.Debugf("[handleNodeStatusNotification] Successfully published node_status message")

	return nil
}

func (s *Server) handleSubtreeNotification(ctx context.Context, hash *chainhash.Hash) error {
	if s.settings.P2P.ListenMode == settings.ListenModeListenOnly || s.settings.P2P.ListenMode == settings.ListenModeSilent {
		return nil
	}

	// Mirror of the consecutive-duplicate guard in handleBlockNotification: a
	// flapping notification source must not re-gossip the same subtree hash
	// with a fresh seqno, which reads as a replay to receivers. Distinct
	// subtrees stream constantly, so only a replayed notification can repeat
	// the immediately preceding hash.
	if last := s.lastAnnouncedSubtreeHash.Load(); last != nil && last.IsEqual(hash) {
		s.logger.Debugf("[handleSubtreeNotification] suppressing repeat announcement of subtree %s", hash.String())
		return nil
	}

	var msgBytes []byte

	subtreeMessage := SubtreeMessage{
		Hash:       hash.String(),
		DataHubURL: s.AssetHTTPAddressURL,
		PeerID:     s.P2PClient.GetID(),
		ClientName: s.settings.ClientName,
	}

	// Self-check against the bounds we enforce on ingress, so a local
	// misconfiguration surfaces here as a loud error instead of getting this
	// node scored and banned by every peer. Hard-fail rather than degrade:
	// hash is machine-generated and receivers score an empty DataHubURL just
	// like a malformed one, so there is no safe reduced form to publish.
	subtreeMessage.sanitizeFields()

	if err := subtreeMessage.validateFields(); err != nil {
		return errors.NewError("subtreeMessage failed gossip field validation, not publishing", err)
	}

	// An empty or unroutable DataHubURL is scored as a protocol violation by
	// every receiver (checkDataHubURL); the once-per-process check below warns
	// loudly but keeps publishing, since suppressing would also silence dev
	// setups that legitimately advertise private addresses to peers configured
	// to accept them.
	s.checkStaticGossipURLs()

	// The topic size cap on the marshalled bytes is enforced centrally in
	// publishToNetwork.
	msgBytes, err := json.Marshal(subtreeMessage)
	if err != nil {
		return errors.NewError("subtreeMessage - json marshal error", err)
	}

	sent, err := s.publishToNetwork(ctx, s.subtreeTopicName, msgBytes)
	if err != nil {
		return errors.NewError("subtreeMessage - publish error", err)
	}

	// Same sent-and-non-empty-mesh gate as handleBlockNotification: a publish
	// nobody heard must not suppress the re-announcement.
	if sent && s.hasConnectedPeers() {
		s.lastAnnouncedSubtreeHash.Store(hash)
	}

	return nil
}

func (s *Server) handlePeerFailureNotification(_ context.Context, notification *blockchain.Notification) error {
	// Extract failure details from metadata
	if notification.Metadata == nil || notification.Metadata.Metadata == nil {
		s.logger.Warnf("[handlePeerFailureNotification] Received PeerFailure notification with no metadata")
		return nil
	}

	peerID := notification.Metadata.Metadata["peer_id"]
	failureType := notification.Metadata.Metadata["failure_type"]
	reason := notification.Metadata.Metadata["reason"]

	s.logger.Infof("[handlePeerFailureNotification] Peer %s failed: type=%s, reason=%s", peerID, failureType, reason)

	// For catchup failures, trigger peer switch via sync coordinator
	if failureType == "catchup" && s.syncCoordinator != nil {
		s.syncCoordinator.HandleCatchupFailure(reason)
	}

	return nil
}

func (s *Server) processBlockchainNotification(ctx context.Context, notification *blockchain.Notification) error {
	ctxLogger := s.logger.WithTraceContext(ctx)
	hash, err := chainhash.NewHash(notification.Hash)
	if err != nil {
		// Specific error about hash conversion, not logged here, but returned to caller.
		return errors.NewError("error getting chainhash from notification hash %s", notification.Hash, err)
	}

	switch notification.Type {
	case model.NotificationType_Block:
		ctxLogger.Infof(logProcessingNotification, notification.Type, hash.String())
		return s.handleBlockNotification(ctx, hash) // These handlers return wrapped errors

	case model.NotificationType_BlockSubtreesSet:
		ctxLogger.Infof(logProcessingNotification, notification.Type, hash.String())
		return s.handleBlockSubtreesSetNotification(ctx, hash)

	case model.NotificationType_Subtree:
		ctxLogger.Infof(logProcessingNotification, notification.Type, hash.String())
		return s.handleSubtreeNotification(ctx, hash)

	case model.NotificationType_PeerFailure:
		ctxLogger.Infof(logProcessingNotification, notification.Type, hash.String())
		return s.handlePeerFailureNotification(ctx, notification)

	default:
		ctxLogger.Warnf("[processBlockchainNotification] Received unhandled notification type: %s for hash %s", notification.Type, hash.String())
	}

	return nil // For unhandled types, not an error that stops the listener
}

// notificationProcessTimeout bounds the work done for one notification on the
// announcement worker: Block, BlockSubtreesSet, Subtree, a PeerFailure that is
// not a catchup failure, and any other type. It covers the calls that honour
// the notification's context: the FSM skip check, the blockchain reads, the
// wait for the pubsub event loop at the start of the gossip publish, and most
// of the node_status refresh. Two waits are not bounded by it: the node_status
// sync-peer lookup (getPeer) uses the service context, and libp2p's final
// hand-off of a message to its event loop waits only on the pubsub's own
// context, so a stalled pubsub loop can still park the announcement worker.
// Peer rotation does not run on that worker. A var so tests can shorten it.
var notificationProcessTimeout = 30 * time.Second

// The queue sizes are vars so tests can shrink them.
var (
	// peerFailureQueueSize holds catchup PeerFailure notifications waiting for
	// the peer-failure worker. Each one rotates the sync peer, so a backlog this
	// deep already means rotation is behind; a drop past it loses nothing a
	// queued entry will not redo.
	peerFailureQueueSize = 64

	// announcementQueueSize matches the blockchain client's per-subscriber
	// channel buffer (services/blockchain/Client.go Subscribe). That client
	// waits up to 30 s for room before it drops a notification; this queue
	// drops at once. A backlog of more than 1,000 that would have drained
	// within 30 s is therefore lost here, where the old serial listener
	// delivered it. Each drop is counted in
	// teranode_p2p_blockchain_notifications_dropped_total with
	// reason="queue_full".
	announcementQueueSize = 1_000
)

// blockchainSubscriptionListener reads the blockchain subscription and hands
// each notification to a worker queue without doing any work itself, so
// nothing it reads can wait behind a slow blockchain call or gossip publish. A
// notification whose queue is full is dropped at once, logged at Warn and
// counted with reason=queue_full.
//
// Catchup PeerFailure notifications get a worker of their own. They are what
// drops a sync peer promptly after a failed catchup; without them rotation
// waits for the periodic reputation check or the no-progress timeout. Catchup
// restores RUNNING before it reports the failure, so they arrive while Block
// notifications are being announced. On a shared serial loop a block announcement parked in
// GetBlockHeader or Publish held the PeerFailure behind it, and once the
// subscription channel filled, the blockchain client dropped it outright: the
// node kept syncing from the peer that had just failed it. Other PeerFailure
// types (today only "block", from the Kafka block-retry path) are only logged,
// so they go with everything else to the announcement worker and cannot fill
// the peer-failure queue ahead of a catchup failure. The announcement worker keeps the order this listener
// receives them in. The blockchain client sends each notification from its
// own goroutine, so that order is not guaranteed.
func (s *Server) blockchainSubscriptionListener(ctx context.Context, blockchainSubscription <-chan *blockchain.Notification) {
	ctxLogger := s.logger.WithTraceContext(ctx)

	peerFailures := make(chan *blockchain.Notification, peerFailureQueueSize)
	announcements := make(chan *blockchain.Notification, announcementQueueSize)

	go s.peerFailureWorker(ctx, peerFailures)
	go s.announcementWorker(ctx, announcements)

	for {
		select {
		case <-ctx.Done():
			ctxLogger.Infof("[blockchainSubscriptionListener] P2P service shutting down")
			return
		case notification := <-blockchainSubscription:
			if notification == nil {
				continue
			}

			queue, queueName := announcements, "announcement"
			if isCatchupPeerFailure(notification) {
				queue, queueName = peerFailures, "peer-failure"
			}

			select {
			case queue <- notification:
			default:
				blockchainNotificationDropped(queueName, notification.Type.String(), dropReasonQueueFull)
				ctxLogger.Warnf("[blockchainSubscriptionListener] dropping notification (Type: %s, Hash: %x): %s queue full", notification.Type, notification.Hash, queueName)
			}
		}
	}
}

// isCatchupPeerFailure reports whether the notification is a catchup
// PeerFailure, the only kind handlePeerFailureNotification acts on.
func isCatchupPeerFailure(notification *blockchain.Notification) bool {
	return notification.Type == model.NotificationType_PeerFailure &&
		notification.Metadata != nil &&
		notification.Metadata.Metadata["failure_type"] == "catchup"
}

// peerFailureWorker handles catchup PeerFailure notifications one at a time, in
// arrival order. HandleCatchupFailure bounds its own registry calls, so this
// worker needs no deadline of its own.
func (s *Server) peerFailureWorker(ctx context.Context, queue <-chan *blockchain.Notification) {
	for {
		select {
		case <-ctx.Done():
			return
		case notification := <-queue:
			if err := s.processBlockchainNotification(ctx, notification); err != nil {
				s.logger.Errorf("[peerFailureWorker] Error processing notification (Type: %s, Hash: %x): %v", notification.Type, notification.Hash, err)
			}
		}
	}
}

// announcementWorker handles every notification except catchup PeerFailures,
// in arrival order, each under its own notificationProcessTimeout. An
// announcement that fails after its deadline has passed is logged at Error,
// counted with reason="timeout", and not retried. One that finishes past the
// deadline without an error is not counted.
func (s *Server) announcementWorker(ctx context.Context, queue <-chan *blockchain.Notification) {
	for {
		select {
		case <-ctx.Done():
			return
		case notification := <-queue:
			s.processAnnouncementNotification(ctx, notification)
		}
	}
}

func (s *Server) processAnnouncementNotification(ctx context.Context, notification *blockchain.Notification) {
	notificationCtx, cancel := context.WithTimeout(ctx, notificationProcessTimeout)
	defer cancel()

	// Skip notifications whose outbound announcement is not allowed in the
	// current FSM state.
	if s.shouldSkipNotification(notificationCtx, notification.Type) {
		return
	}

	if err := s.processBlockchainNotification(notificationCtx, notification); err != nil {
		if notificationCtx.Err() == context.DeadlineExceeded {
			blockchainNotificationDropped("announcement", notification.Type.String(), dropReasonTimeout)
		}

		s.logger.Errorf("[announcementWorker] Error processing notification (Type: %s, Hash: %x): %v", notification.Type, notification.Hash, err)
	}
}

// StartHTTP starts the HTTP server component of the P2P server.
func (s *Server) StartHTTP(ctx context.Context) error {
	addr := s.settings.P2P.HTTPListenAddress
	if addr == "" {
		s.logger.Errorf("[StartHTTP] p2p HTTP listen address is not set")
		return errors.NewConfigurationError("p2p HTTP listen address is not set")
	}

	// Validate TLS configuration before binding so a misconfigured HTTPS setup
	// fails startup instead of being logged and swallowed in the serve goroutine.
	var certFile, keyFile string
	if s.settings.SecurityLevelHTTP != 0 {
		certFile = s.settings.ServerCertFile
		if certFile == "" {
			return errors.NewConfigurationError("[StartHTTP] server_certFile is required for HTTPS")
		}

		keyFile = s.settings.ServerKeyFile
		if keyFile == "" {
			return errors.NewConfigurationError("[StartHTTP] server_keyFile is required for HTTPS")
		}
	}

	// Get listener using util.GetListener
	listener, address, _, err := util.GetListener(s.settings.Context, "p2p", "http://", addr)
	if err != nil {
		return errors.NewServiceError("[StartHTTP] failed to get listener", err)
	}

	s.logger.Infof("[StartHTTP] p2p service listening on %s", address)
	s.e.Listener = listener

	go func() {
		<-ctx.Done()
		s.logger.Infof("[StartHTTP] p2p service shutting down")

		if err := s.e.Shutdown(ctx); err != nil {
			s.logger.Errorf("[StartHTTP] p2p service shutdown error: %v", err)
		}
	}()

	go func() {
		defer util.RemoveListener(s.settings.Context, "p2p", "http://")

		var serveErr error

		if s.settings.SecurityLevelHTTP == 0 {
			servicemanager.AddListenerInfo(fmt.Sprintf("[StartHTTP] p2p HTTP listening on %s", address))
			serveErr = s.e.Server.Serve(listener)
		} else {
			servicemanager.AddListenerInfo(fmt.Sprintf("[StartHTTP] p2p HTTPS listening on %s", address))
			serveErr = s.e.Server.ServeTLS(listener, certFile, keyFile)
		}

		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			s.logger.Errorf("[StartHTTP] server error: %v", serveErr)
			// Record the failure so Health reports the service unhealthy instead
			// of the node staying ready with its HTTP surface down.
			s.httpServeErr.Store(&serveErr)
		}
	}()

	return nil
}

// Stop gracefully shuts down the P2P server and its components.
// This method coordinates an orderly shutdown of all P2P service components, including:
// - Stopping the underlying libp2p P2P node
// - Closing Kafka consumer connections
// - Shutting down the HTTP server
//
// The method attempts to stop all components even if some fail, collecting errors along the way.
// If multiple errors occur during shutdown, the first error is returned.
//
// Context cancellation is honored for time-bound shutdown operations.
//
// Returns any error encountered during the shutdown process, or nil if all components
// shut down successfully.
func (s *Server) Stop(ctx context.Context) error {
	s.logger.Infof("[Stop] Stopping P2P service")

	var errs []error

	// collect logs a component-shutdown error under a consistent prefix and records
	// it, so Stop can attempt every component and still report a failure afterwards.
	collect := func(action string, err error) {
		if err != nil {
			s.logger.Errorf("[Stop] failed to %s: %v", action, err)
			errs = append(errs, err)
		}
	}

	// Stop the sync coordinator first: its monitor goroutines call into the
	// registry and publish to the blocks Kafka producer, both of which are torn
	// down below. The drain gets a sub-budget of the shutdown context rather
	// than ctx itself: coordinator RPCs are bounded at defaultRPCTimeout, so a
	// healthy drain finishes well within it, and a goroutine wedged in a
	// non-context-aware call must not burn the whole per-service stop budget
	// and hand the DC11 producer flushes below an already-expired ctx.
	if s.syncCoordinator != nil {
		coordCtx, coordCancel := context.WithTimeout(ctx, syncCoordinatorStopTimeout)
		s.syncCoordinator.Stop(coordCtx)
		coordCancel()
	}

	// Stop the peer map cleanup ticker before closing the P2P client: a
	// reconcile tick against a closed client sees zero live connections and
	// would clear IsConnected on every registry peer during shutdown. This is
	// best-effort — Stop() only prevents future ticks, it does not cancel a
	// pass the last tick already launched, and nothing waits on
	// reconcileInFlight. A shutdown mass-clear is harmless regardless: Load
	// resets IsConnected on restore, so it has no persistent consequence.
	if s.peerMapCleanupTicker != nil {
		s.peerMapCleanupTicker.Stop()
		s.logger.Infof("[Stop] stopped peer map cleanup ticker")
	}

	// Stop the underlying P2P node
	if s.P2PClient != nil {
		collect("stop P2P node", s.P2PClient.Close())
	}

	// close the kafka consumers gracefully
	if s.rejectedTxKafkaConsumerClient != nil {
		collect("close rejected tx kafka consumer gracefully", s.rejectedTxKafkaConsumerClient.Close())
	}

	if s.invalidBlocksKafkaConsumerClient != nil {
		collect("close invalid blocks kafka consumer gracefully", s.invalidBlocksKafkaConsumerClient.Close())
	}

	// DC12: close the invalid-subtree consumer too, matching its two siblings above.
	if s.invalidSubtreeKafkaConsumerClient != nil {
		collect("close invalid subtree kafka consumer gracefully", s.invalidSubtreeKafkaConsumerClient.Close())
	}

	// DC11: stop the async producers so their final flush runs during shutdown
	// instead of racing process exit. Each Stop() is raced against ctx so a wedged
	// broker flush can't block past the bounded Stop() window — the outstanding
	// Stop() finishes the flush later if it can. Errors are logged (the timeout
	// path leaves Stop() still running, so it can't be aggregated synchronously).
	kafka.StopProducerCtx(ctx, s.logger, "p2p subtree", s.subtreeKafkaProducerClient)
	kafka.StopProducerCtx(ctx, s.logger, "p2p blocks", s.blocksKafkaProducerClient)

	if s.e != nil {
		collect("shutdown Echo server", s.e.Shutdown(ctx))
	}

	// Stop the registry batcher (performs a final flush of pending updates,
	// bounded by the service manager's stop budget carried in ctx)
	if s.registryBatcher != nil {
		s.registryBatcher.stop(ctx)
	}

	// Peer registry cleanup ticker is gone — the centralized blockchain registry
	// drives its own TTL/LRU eviction (deferred to PR2 in any case).

	// Clear the peer maps and seen-hash caches to free memory
	s.blockPeerMap.Clear()
	s.subtreePeerMap.Clear()
	s.reportedInvalidBlocks.Clear()
	s.blockSeenHashes.Clear()
	s.subtreeSeenHashes.Clear()
	s.rejectedTxEgress.clear()
	s.logger.Infof("[Stop] cleared peer maps")

	// Stop preAnnouncedBlockHashes' cleanup goroutine; nil in tests that
	// construct Server directly without going through NewServer.
	if s.preAnnouncedBlockHashes != nil {
		s.preAnnouncedBlockHashes.Stop()
	}

	if len(errs) > 0 {
		// Combine errors if multiple occurred
		// This simple approach just returns the first error, consider a multi-error type if needed
		return errs[0]
	}

	return nil
}

// GetPeers returns a list of connected peers with full registry data.
func (s *Server) GetPeers(ctx context.Context, _ *emptypb.Empty) (*p2p_api.GetPeersResponse, error) {
	s.logger.Debugf("GetPeers called")

	// If the centralized peer registry is available, use it as it has richer data.
	if s.peerRegistry != nil {
		allPeers, err := s.peerRegistry.ListPeers(ctx, transportHTTPFilter(), 0, 0, false, false)
		if err != nil {
			return nil, errors.WrapGRPCPublic(errors.NewServiceError("list peers", err))
		}

		// Look up libp2p addresses once, not per registry peer.
		addrByPeerID := make(map[string]string)
		if s.P2PClient != nil {
			for _, sp := range s.P2PClient.GetPeers() {
				if len(sp.Addrs) > 0 {
					addrByPeerID[sp.ID] = sp.Addrs[0]
				}
			}
		}

		resp := &p2p_api.GetPeersResponse{}
		for _, p := range allPeers {
			if !p.IsConnected {
				continue
			}

			addr := addrByPeerID[p.ID]

			resp.Peers = append(resp.Peers, &p2p_api.Peer{
				Id:               p.ID,
				Addr:             addr,
				Banscore:         p.BanScore,
				CurrentHeight:    p.Height,
				AdvertisedHeight: p.AdvertisedHeight,
				BytesReceived:    p.BytesReceived,
			})
		}

		return resp, nil
	}

	// Fallback to libp2p client data if the registry is unavailable. Ban scores
	// cannot be reported in this path because the local BanManager is gone.
	if s.P2PClient == nil {
		return nil, errors.WrapGRPCPublic(errors.NewError("[GetPeers] P2PClient is not initialised"))
	}

	s.logger.Debugf("Creating reply channel")
	serverPeers := s.P2PClient.GetPeers()

	resp := &p2p_api.GetPeersResponse{}

	for _, sp := range serverPeers {
		if sp.ID == "" || sp.Addrs == nil {
			continue
		}

		// ignore localhost
		if sp.ID == s.P2PClient.GetID() {
			continue
		}

		var addr string

		if len(sp.Addrs) > 0 {
			addr = sp.Addrs[0]
		}

		if addr != "" {
			resp.Peers = append(resp.Peers, &p2p_api.Peer{
				Id:   sp.ID,
				Addr: addr,
			})
		}
	}

	return resp, nil
}

func (s *Server) BanPeer(ctx context.Context, peer *p2p_api.BanPeerRequest) (*p2p_api.BanPeerResponse, error) {
	err := s.banList.Add(ctx, peer.Addr, time.Unix(peer.Until, 0))
	if err != nil {
		return nil, errors.WrapGRPCPublic(err)
	}

	// This RPC bypasses AddBanScore/onPeerBanned entirely, so it must
	// increment prometheusP2PBanEvents itself or operator-issued bans would
	// be invisible to the metric despite its name implying all ban events.
	prometheusP2PBanEvents.WithLabelValues(ReasonOperatorBan).Inc()

	return &p2p_api.BanPeerResponse{Ok: true}, nil
}

func (s *Server) UnbanPeer(ctx context.Context, peer *p2p_api.UnbanPeerRequest) (*p2p_api.UnbanPeerResponse, error) {
	err := s.banList.Remove(ctx, peer.Addr)
	if err != nil {
		return nil, errors.WrapGRPCPublic(err)
	}

	return &p2p_api.UnbanPeerResponse{Ok: true}, nil
}

// ConnectPeer connects the P2P client to the peer at the given multiaddr.
// Banned addresses are refused.
func (s *Server) ConnectPeer(ctx context.Context, req *p2p_api.ConnectPeerRequest) (*p2p_api.ConnectPeerResponse, error) {
	if s.P2PClient == nil {
		return &p2p_api.ConnectPeerResponse{Success: false, Error: "P2P client is not initialised"}, nil
	}

	// Fail closed: if the ban status of the target cannot be determined (bad
	// multiaddr, DNS resolution failure), refuse the dial.
	banned, err := s.checkMultiaddrBanned(ctx, req.PeerAddress)
	if err != nil {
		return &p2p_api.ConnectPeerResponse{Success: false, Error: err.Error()}, nil
	}
	if banned {
		return &p2p_api.ConnectPeerResponse{Success: false, Error: "address is banned"}, nil
	}

	if err := s.P2PClient.Connect(ctx, req.PeerAddress); err != nil {
		return &p2p_api.ConnectPeerResponse{Success: false, Error: err.Error()}, nil
	}

	return &p2p_api.ConnectPeerResponse{Success: true}, nil
}

// DisconnectPeer disconnects a peer by ID: it is removed from the peer
// registry and sync coordinator, and the libp2p connection is closed when the
// P2P client supports it (the p2pMessageBus client does; see
// networkDisconnector).
func (s *Server) DisconnectPeer(ctx context.Context, req *p2p_api.DisconnectPeerRequest) (*p2p_api.DisconnectPeerResponse, error) {
	pid, err := peer.Decode(req.PeerId)
	if err != nil {
		return &p2p_api.DisconnectPeerResponse{Success: false, Error: fmt.Sprintf("invalid peer ID %s: %v", req.PeerId, err)}, nil
	}

	if err := s.disconnectBannedPeerByID(ctx, pid, "operator disconnect request"); err != nil {
		return &p2p_api.DisconnectPeerResponse{Success: false, Error: fmt.Sprintf("failed to close the connection to %s: %v", req.PeerId, err)}, nil
	}

	return &p2p_api.DisconnectPeerResponse{Success: true}, nil
}

func (s *Server) IsBanned(ctx context.Context, req *p2p_api.IsBannedRequest) (*p2p_api.IsBannedResponse, error) {
	// IP-based ban (banList) takes precedence; if not, check the centralized
	// peer registry's score-based ban as well.
	if s.banList.IsBanned(req.IpOrSubnet) {
		return &p2p_api.IsBannedResponse{IsBanned: true}, nil
	}
	if s.peerRegistry == nil {
		return &p2p_api.IsBannedResponse{IsBanned: false}, nil
	}
	banned, err := s.peerRegistry.IsPeerBanned(ctx, req.IpOrSubnet)
	if err != nil {
		return nil, errors.WrapGRPCPublic(errors.NewServiceError("is peer banned", err))
	}
	return &p2p_api.IsBannedResponse{IsBanned: banned}, nil
}

func (s *Server) ListBanned(ctx context.Context, _ *emptypb.Empty) (*p2p_api.ListBannedResponse, error) {
	return &p2p_api.ListBannedResponse{Banned: s.banList.ListBanned()}, nil
}

func (s *Server) ClearBanned(ctx context.Context, _ *emptypb.Empty) (*p2p_api.ClearBannedResponse, error) {
	s.banList.Clear()
	return &p2p_api.ClearBannedResponse{Ok: true}, nil
}

func (s *Server) AddBanScore(ctx context.Context, req *p2p_api.AddBanScoreRequest) (*p2p_api.AddBanScoreResponse, error) {
	reason := req.Reason
	switch reason {
	case "invalid_subtree", "protocol_violation", "spam", "invalid_block", "catchup_malicious", ReasonCorruptBlockBody:
		// known reason; pass through to the registry which has matching weights
	default:
		if reason == "" {
			reason = ReasonUnknown
		} else {
			s.logger.Warnf("[AddBanScore] Unknown ban reason: %s", reason)
		}
	}

	score, banned, err := s.peerRegistry.AddBanScore(ctx, req.PeerId, reason, 0)
	if err != nil {
		return nil, errors.WrapGRPCPublic(errors.NewServiceError("add ban score", err))
	}
	s.logger.Infof("[AddBanScore] Added score to peer %s for reason %s. New score: %d, Banned: %t", req.PeerId, reason, score, banned)

	if banned {
		s.onPeerBanned(req.PeerId, reason)
	}

	return &p2p_api.AddBanScoreResponse{Ok: true}, nil
}

// applyBanScore is a fire-and-forget helper used from internal codepaths that
// can't usefully propagate an error (libp2p notifiees, gossip handlers). It
// returns the AddBanScore error (nil on success, or when no registry is wired)
// for the rare caller that needs to know whether the charge actually landed;
// statement-context callers ignore it and keep their fire-and-forget shape.
func (s *Server) applyBanScore(peerID, reason string) error {
	if s.peerRegistry == nil {
		return nil
	}
	score, banned, err := s.peerRegistry.AddBanScore(s.gCtx, peerID, reason, 0)
	if err != nil {
		s.logger.Warnf("[applyBanScore] AddBanScore %s/%s failed: %v", peerID, reason, err)
		return err
	}
	s.logger.Infof("[applyBanScore] Added score to peer %s for reason %s. New score: %d, Banned: %t", peerID, reason, score, banned)
	if banned {
		s.onPeerBanned(peerID, reason)
	}
	return nil
}

// onPeerBanned reacts to a NEW ban transition (score crossed threshold this
// call) by adding the peer's IP to the local banList and disconnecting it.
// Replaces the old BanEventHandler indirection.
func (s *Server) onPeerBanned(peerID, reason string) {
	// Honor the configured ban duration so the address-level ban list and the
	// centralized peer registry agree on how long the ban lasts. Fall back to
	// 24h if the setting is unset/zero.
	banDuration := 24 * time.Hour
	if s.settings != nil && s.settings.P2P.BanDuration > 0 {
		banDuration = s.settings.P2P.BanDuration
	}
	until := time.Now().Add(banDuration)
	s.logger.Infof("[onPeerBanned] Peer %s banned until %s for reason: %s", peerID, until.Format(time.RFC3339), reason)
	// The label is bounded to the known reason set; the unbounded value
	// handed to peerRegistry.AddBanScore above is untouched so per-reason
	// ban-score weights aren't affected.
	prometheusP2PBanEvents.WithLabelValues(normalizeBanReasonLabel(reason)).Inc()

	// Make the ban effective for gossip filtering immediately, without waiting
	// for the cached IsPeerBanned=false entry to expire.
	s.banStatusCache.Store(peerID, banStatusCacheEntry{banned: true, expiresAt: time.Now().Add(reputationCacheTTL)})

	pid, err := peer.Decode(peerID)
	if err != nil {
		s.logger.Errorf("[onPeerBanned] failed to decode peer ID %s: %v", peerID, err)
		return
	}

	// Ban the peer's addresses by literal IP: the ban list stores IPs/subnets,
	// so multiaddr strings ("/ip4/1.2.3.4/tcp/9905/p2p/...") must be reduced to
	// their IP component or they would never match a lookup.
	if s.P2PClient != nil && s.banList != nil {
		seen := make(map[string]struct{})
		for _, p := range s.P2PClient.GetPeers() {
			if p.ID != pid.String() {
				continue
			}
			for _, addr := range p.Addrs {
				ip := extractIPFromMultiaddr(addr)
				if ip == "" {
					continue
				}
				if _, dup := seen[ip]; dup {
					continue
				}
				seen[ip] = struct{}{}
				if err := s.banList.Add(context.Background(), ip, until); err != nil {
					s.logger.Errorf("[onPeerBanned] failed to add %s to ban list: %v", ip, err)
				}
			}
			break
		}
	}

	_ = s.disconnectBannedPeerByID(s.gCtx, pid, reason) // logged there
}

// RecordBytesDownloaded records the number of bytes downloaded via HTTP from a peer.
// This method is called by services (blockvalidation, subtreevalidation) after downloading
// data from a peer's DataHub URL to track total network usage per peer.
// Parameters:
//   - ctx: Context for the operation
//   - req: Request containing peer_id and bytes_downloaded
//
// Returns a response indicating success or an error if the peer cannot be found.
func (s *Server) RecordBytesDownloaded(ctx context.Context, req *p2p_api.RecordBytesDownloadedRequest) (*p2p_api.RecordBytesDownloadedResponse, error) {
	if _, err := peer.Decode(req.PeerId); err != nil {
		s.logger.Errorf("[RecordBytesDownloaded] failed to decode peer ID %s: %v", req.PeerId, err)
		return &p2p_api.RecordBytesDownloadedResponse{Ok: false}, errors.WrapGRPCPublic(errors.NewServiceError("failed to decode peer ID", err))
	}

	// Atomic delta increment via UpdatePeerMetrics; the registry is the source of truth.
	if err := s.peerRegistry.UpdatePeerMetrics(ctx, req.PeerId, 0, 0, req.BytesDownloaded, false, false, false, 0); err != nil {
		s.logger.Warnf("[RecordBytesDownloaded] UpdatePeerMetrics %s failed: %v", req.PeerId, err)
		// Still return success - the registry call is best-effort metrics tracking.
	}

	s.logger.Debugf("[RecordBytesDownloaded] Updated peer %s: +%d bytes", req.PeerId, req.BytesDownloaded)
	return &p2p_api.RecordBytesDownloadedResponse{Ok: true}, nil
}

func (s *Server) ResetReputation(ctx context.Context, req *p2p_api.ResetReputationRequest) (*p2p_api.ResetReputationResponse, error) {
	peersReset, err := s.peerRegistry.ResetReputation(ctx, req.PeerId)
	if err != nil {
		return nil, errors.WrapGRPCPublic(errors.NewServiceError("reset reputation", err))
	}

	// Drop cached ban statuses so a reset (which may unban) takes effect
	// immediately instead of after the cache TTL.
	if req.PeerId == "" {
		s.banStatusCache.Range(func(key, _ interface{}) bool {
			s.banStatusCache.Delete(key)
			return true
		})
		s.logger.Infof("[ResetReputation] Reset reputation for all peers. Count: %d", peersReset)
	} else {
		s.banStatusCache.Delete(req.PeerId)
		s.logger.Infof("[ResetReputation] Reset reputation for peer %s", req.PeerId)
	}

	return &p2p_api.ResetReputationResponse{
		Ok:         true,
		PeersReset: peersReset,
	}, nil
}

// ReportInvalidBlock adds ban score to the peer that sent an invalid block.
// This method is called by the block validation service when a block is found to be invalid.
// Parameters:
//   - ctx: Context for the operation
//   - blockHash: Hash of the invalid block
//   - peerURL: DataHub URL the block was fetched from, used as attribution
//     fallback when the peer map entry has been evicted; may be empty
//   - reason: Reason for the block being invalid
//
// Returns an error if the peer cannot be found or the ban score cannot be added.
func (s *Server) ReportInvalidBlock(ctx context.Context, blockHash string, peerURL string, reason string) error {
	// Look up the peer ID that sent this block. The map is bounded and its
	// entries evictable under announcement pressure, so fall back to resolving
	// the DataHub URL, mirroring ReportInvalidSubtree — without it a washed-out
	// entry silently voids the ban.
	peerID, err := s.getPeerFromMap(&s.blockPeerMap, blockHash, "block")
	if err != nil {
		if peerURL != "" {
			peerID = s.getPeerIDFromDataHubURL(peerURL)
		}
		if peerID == "" {
			return err
		}
	}

	// Add ban score to the peer
	s.logger.Infof("[ReportInvalidBlock] adding ban score to peer %s for invalid block %s: %s", peerID, blockHash, reason)

	// Record as malicious interaction for reputation tracking
	if err := s.peerRegistry.UpdatePeerMetrics(ctx, peerID, 0, 0, 0, false, false, true, 0); err != nil {
		s.logger.Warnf("[ReportInvalidBlock] UpdatePeerMetrics %s failed: %v", peerID, err)
	}

	// Create the request to add ban score
	req := &p2p_api.AddBanScoreRequest{
		PeerId: peerID,
		Reason: "invalid_block",
	}

	// Call the AddBanScore method
	_, err = s.AddBanScore(ctx, req)
	if err != nil {
		s.logger.Errorf("[ReportInvalidBlock] error adding ban score to peer %s: %v", peerID, err)
		return errors.NewServiceError("error adding ban score to peer %s", peerID, err)
	}

	// Remove the block from the map to avoid memory leaks
	s.blockPeerMap.Delete(blockHash)

	return nil
}

// ReportInvalidSubtree handles invalid subtree reports, charging the peer that
// served the invalid bytes. Attribution order: the reporter's explicit peer ID
// (the peer whose DataHub URL was fetched), then the registry owner of peerURL,
// and the gossip announcer recorded in subtreePeerMap only when no URL was
// supplied at all — with a URL present, an unresolvable URL means no charge.
// The map holds whoever ANNOUNCED the hash, which routinely differs from the
// host the bytes were fetched from, so it must never override the URL-derived
// identity.
func (s *Server) ReportInvalidSubtree(ctx context.Context, subtreeHash string, peerURL string, servingPeerID string, reason string) error {
	// Single snapshot of the announcer entry: reused for the no-URL fallback and
	// the discrepancy log below, then consumed regardless of outcome — a leftover
	// entry would only misattribute a later report and count against the map cap.
	announcer, announcerFound := s.subtreePeerMap.Load(subtreeHash)
	s.subtreePeerMap.Delete(subtreeHash)

	peerID := servingPeerID

	if peerID == "" && peerURL != "" {
		// No explicit peer ID from the reporter — resolve the owner of the URL
		// the bytes were actually fetched from.
		peerID = s.getPeerIDFromDataHubURL(peerURL)
		if peerID != "" {
			s.logger.Debugf("[ReportInvalidSubtree] found peer %s from URL %s for subtree %s",
				peerID, peerURL, subtreeHash)
		}
	} else if peerID != "" && peerURL != "" {
		// Producers pair the peer ID with the DataHub URL it owns; make that
		// invariant self-enforcing by surfacing any drift.
		if urlOwner := s.getPeerIDFromDataHubURL(peerURL); urlOwner != "" && urlOwner != peerID {
			s.logger.Warnf("[ReportInvalidSubtree] reported peer %s does not own URL %s (registry owner %s) for subtree %s",
				peerID, peerURL, urlOwner, subtreeHash)
		}
	}

	// Fall back to the gossip announcer only when no URL was supplied at all.
	// With a URL present, an unresolvable URL means no charge rather than
	// charging a peer that merely announced the hash.
	if peerID == "" && peerURL == "" && announcerFound {
		peerID = announcer.peerID
	}

	if peerID == "" {
		s.logger.Warnf("[ReportInvalidSubtree] could not determine serving peer for subtree %s, url %s, reason: %s",
			subtreeHash, peerURL, reason)
		return nil // Don't return error, just log and continue
	}

	// The announcer and the serving peer are routinely different (subtrees are
	// announced by the miner that built them but fetched from whichever peer's
	// DataHub the block came from); surface the discrepancy for observability.
	if announcerFound && announcer.peerID != peerID {
		s.logger.Infof("[ReportInvalidSubtree] subtree %s was announced by peer %s but served invalid by peer %s (url %s)",
			subtreeHash, announcer.peerID, peerID, peerURL)
	}

	s.logger.Infof("[ReportInvalidSubtree] invalid subtree report for peer %s, subtree %s: %s",
		peerID, subtreeHash, reason)

	// Record as a failed interaction for reputation tracking
	// This will not be too harsh on failures of transient behavior
	// but also track if we are having trouble fetching data from peers
	if _, derr := peer.Decode(peerID); derr != nil {
		s.logger.Warnf("[ReportInvalidSubtree] failed to decode peer ID %s: %v", peerID, derr)
	} else {
		if err := s.peerRegistry.UpdatePeerMetrics(ctx, peerID, 0, 0, 0, false, true, false, 0); err != nil {
			s.logger.Warnf("[ReportInvalidSubtree] UpdatePeerMetrics %s failed: %v", peerID, err)
		}
	}

	return nil
}

// peerInfoToP2PProto converts a centralized blockchain.PeerInfo into the
// existing p2p_api.PeerRegistryInfo wire format expected by external consumers
// (RPC's getpeerinfo, asset dashboard, monitor). Preserved as the boundary
// translation layer; PR2 will retire p2p_api.PeerRegistryInfo entirely.
func peerInfoToP2PProto(p *blockchain.PeerInfo) *p2p_api.PeerRegistryInfo {
	timeToUnix := func(t time.Time) int64 {
		if t.IsZero() {
			return 0
		}
		return t.Unix()
	}

	blockHashStr := ""
	if p.BlockHash != nil {
		blockHashStr = p.BlockHash.String()
	}

	return &p2p_api.PeerRegistryInfo{
		Id:                     p.ID,
		Height:                 p.Height,
		AdvertisedHeight:       p.AdvertisedHeight,
		BlockHash:              blockHashStr,
		DataHubUrl:             p.DataHubURL,
		BanScore:               p.BanScore,
		IsBanned:               p.IsBanned,
		IsConnected:            p.IsConnected,
		ConnectedAt:            timeToUnix(p.ConnectedAt),
		BytesReceived:          p.BytesReceived,
		LastBlockTime:          timeToUnix(p.LastBlockTime),
		LastMessageTime:        timeToUnix(p.LastMessageTime),
		InteractionAttempts:    p.InteractionAttempts,
		InteractionSuccesses:   p.InteractionSuccesses,
		InteractionFailures:    p.InteractionFailures,
		LastInteractionAttempt: timeToUnix(p.LastInteractionAttempt),
		LastInteractionSuccess: timeToUnix(p.LastInteractionSuccess),
		LastInteractionFailure: timeToUnix(p.LastInteractionFailure),
		ReputationScore:        p.ReputationScore,
		MaliciousCount:         p.MaliciousCount,
		AvgResponseTimeMs:      p.AvgResponseTimeMs,
		Storage:                p.Storage,
		ClientName:             p.ClientName,
		LastCatchupError:       p.LastCatchupError,
		LastCatchupErrorTime:   timeToUnix(p.LastCatchupErrorTime),
		CatchupAttempts:        p.CatchupAttempts,
		CatchupSuccesses:       p.CatchupSuccesses,
		CatchupFailures:        p.CatchupFailures,
		BlocksReceived:         p.BlocksReceived,
		SubtreesReceived:       p.SubtreesReceived,
		TransactionsReceived:   p.TransactionsReceived,
	}
}

// GetPeerRegistry returns comprehensive peer registry data with all metadata
func (s *Server) GetPeerRegistry(ctx context.Context, _ *emptypb.Empty) (*p2p_api.GetPeerRegistryResponse, error) {
	s.logger.Debugf("[GetPeerRegistry] called")

	if s.peerRegistry == nil {
		return &p2p_api.GetPeerRegistryResponse{
			Peers: []*p2p_api.PeerRegistryInfo{},
		}, nil
	}

	allPeers, err := s.peerRegistry.ListPeers(ctx, transportHTTPFilter(), 0, 0, false, false)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewServiceError("list peers", err))
	}

	peers := make([]*p2p_api.PeerRegistryInfo, 0, len(allPeers))
	for _, p := range allPeers {
		peers = append(peers, peerInfoToP2PProto(p))
	}

	return &p2p_api.GetPeerRegistryResponse{
		Peers: peers,
	}, nil
}

// GetPeer returns information about a specific peer by peer ID
func (s *Server) GetPeer(ctx context.Context, req *p2p_api.GetPeerRequest) (*p2p_api.GetPeerResponse, error) {
	s.logger.Debugf("[GetPeer] called for peer %s", req.PeerId)

	if s.peerRegistry == nil {
		return &p2p_api.GetPeerResponse{Found: false}, nil
	}

	if _, err := peer.Decode(req.PeerId); err != nil {
		s.logger.Warnf("[GetPeer] invalid peer ID %s: %v", req.PeerId, err)
		return &p2p_api.GetPeerResponse{Found: false}, nil
	}

	peerInfo, found, err := s.peerRegistry.GetPeer(ctx, req.PeerId)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewServiceError("get peer", err))
	}
	if !found {
		s.logger.Debugf("[GetPeer] peer %s not found in registry", req.PeerId)
		return &p2p_api.GetPeerResponse{Found: false}, nil
	}

	return &p2p_api.GetPeerResponse{
		Peer:  peerInfoToP2PProto(peerInfo),
		Found: true,
	}, nil
}
