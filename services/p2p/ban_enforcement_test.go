package p2p

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	p2pMessageBus "github.com/bsv-blockchain/go-p2p-message-bus"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/p2p/p2p_api"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/libp2p/go-libp2p/core/control"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// recordingBanList records Add calls and answers IsBanned from a fixed set.
type recordingBanList struct {
	noopBanList
	mu     sync.Mutex
	added  []string
	banned map[string]bool
}

func (r *recordingBanList) Add(_ context.Context, ipOrSubnet string, _ time.Time) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.added = append(r.added, ipOrSubnet)
	return nil
}

func (r *recordingBanList) IsBanned(ipStr string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.banned[ipStr]
}

func (r *recordingBanList) addedEntries() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.added...)
}

// disconnectCapableClient stands in for the p2pMessageBus client's
// DisconnectPeer, which satisfies networkDisconnector.
type disconnectCapableClient struct {
	MockServerP2PClient
	mu           sync.Mutex
	disconnected []peer.ID
	err          error
}

func (d *disconnectCapableClient) DisconnectPeer(_ context.Context, pid peer.ID) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.disconnected = append(d.disconnected, pid)
	return d.err
}

func TestExtractIPFromMultiaddr(t *testing.T) {
	tests := []struct {
		addr string
		want string
	}{
		{"/ip4/203.0.113.7/tcp/9905", "203.0.113.7"},
		{"/ip4/203.0.113.7/tcp/9905/p2p/12D3KooWAfBVdmphtMFPVq3GEpcg3QMiRbrwD9mpd6D6fc4CswRw", "203.0.113.7"},
		{"/ip6/2001:db8::1/tcp/9905", "2001:db8::1"},
		{"/dns4/peer.example.com/tcp/9905", ""},
		// Relay circuits: the ip4/ip6 component is the RELAY's transport
		// address, not the peer's, and must never be extracted.
		{"/ip4/203.0.113.7/tcp/9905/p2p/12D3KooWAfBVdmphtMFPVq3GEpcg3QMiRbrwD9mpd6D6fc4CswRw/p2p-circuit", ""},
		{fmt.Sprintf("/ip4/203.0.113.7/tcp/9905/p2p/12D3KooWAfBVdmphtMFPVq3GEpcg3QMiRbrwD9mpd6D6fc4CswRw/p2p-circuit/p2p/%s", mustNewPeerID(t)), ""},
		{"/ip6/2001:db8::1/tcp/9905/p2p/12D3KooWAfBVdmphtMFPVq3GEpcg3QMiRbrwD9mpd6D6fc4CswRw/p2p-circuit", ""},
		{"not-a-multiaddr", ""},
		{"", ""},
	}
	for _, tt := range tests {
		require.Equal(t, tt.want, extractIPFromMultiaddr(tt.addr), "addr %q", tt.addr)
		// Circuit rows must return "" because of the circuit rejection: assert
		// they parse AND carry a literal IP component that was deliberately
		// not extracted.
		if strings.Contains(tt.addr, "/p2p-circuit") {
			maddr, err := ma.NewMultiaddr(tt.addr)
			require.NoError(t, err, "addr %q must be a valid multiaddr", tt.addr)
			_, err4 := maddr.ValueForProtocol(ma.P_IP4)
			_, err6 := maddr.ValueForProtocol(ma.P_IP6)
			require.True(t, err4 == nil || err6 == nil,
				"circuit addr %q must carry a literal IP so \"\" proves the circuit rejection", tt.addr)
		}
	}
}

func TestOnPeerBanned_BansIPNotMultiaddr(t *testing.T) {
	s, _ := newServerWithLocalRegistry(t)
	pid := mustNewPeerID(t)

	banList := &recordingBanList{}
	s.banList = banList
	s.P2PClient = &MockServerP2PClient{peers: []p2pMessageBus.PeerInfo{{
		ID: pid.String(),
		Addrs: []string{
			fmt.Sprintf("/ip4/203.0.113.7/tcp/9905/p2p/%s", pid),
			fmt.Sprintf("/ip4/203.0.113.7/udp/9906/p2p/%s", pid), // same IP, must be deduped
			"/dns4/peer.example.com/tcp/9905",                    // no literal IP, must be skipped
		},
	}}}

	s.onPeerBanned(pid.String(), "spam")

	added := banList.addedEntries()
	require.Equal(t, []string{"203.0.113.7"}, added, "ban list must receive the bare IP, deduped, never multiaddrs")
	for _, entry := range added {
		require.NotNil(t, net.ParseIP(entry), "ban list entry %q must be a parseable IP", entry)
	}
}

// TestOnPeerBanned_RelayedAddrDoesNotBanRelayIP guards against collateral IP
// bans: a peer connected over a libp2p circuit reports the RELAY's transport
// address, so banning that IP would ban the relay (e.g. the bootstrap node)
// and every peer behind it. Only directly-observed addresses may produce an
// IP ban; the peer-ID ban still applies regardless.
func TestOnPeerBanned_RelayedAddrDoesNotBanRelayIP(t *testing.T) {
	s, _ := newServerWithLocalRegistry(t)
	pid := mustNewPeerID(t)
	relayID := mustNewPeerID(t)

	banList := &recordingBanList{}
	s.banList = banList
	s.P2PClient = &MockServerP2PClient{peers: []p2pMessageBus.PeerInfo{{
		ID: pid.String(),
		Addrs: []string{
			// Relayed connection: the ip4 component is the relay's address.
			fmt.Sprintf("/ip4/203.0.113.7/tcp/9905/p2p/%s/p2p-circuit/p2p/%s", relayID, pid),
			// Direct connection: the only address allowed to produce an IP ban.
			fmt.Sprintf("/ip4/198.51.100.9/tcp/9905/p2p/%s", pid),
		},
	}}}

	s.onPeerBanned(pid.String(), "spam")

	require.Equal(t, []string{"198.51.100.9"}, banList.addedEntries(),
		"only the directly-observed IP may be banned, never the relay's")
}

func TestOnPeerBanned_CircuitOnlyAddrsBanNoIP(t *testing.T) {
	s, reg := newServerWithLocalRegistry(t)
	pid := mustNewPeerID(t)
	relayID := mustNewPeerID(t)
	reg.Register(&blockchain.PeerInfo{ID: pid.String()})

	banList := &recordingBanList{}
	s.banList = banList
	s.P2PClient = &MockServerP2PClient{peers: []p2pMessageBus.PeerInfo{{
		ID:    pid.String(),
		Addrs: []string{fmt.Sprintf("/ip4/203.0.113.7/tcp/9905/p2p/%s/p2p-circuit/p2p/%s", relayID, pid)},
	}}}

	s.onPeerBanned(pid.String(), "spam")

	require.Empty(t, banList.addedEntries(),
		"a circuit-only peer must produce no IP ban; the peer-ID ban covers it")

	// The peer-ID ban must still take full effect: gossip filter cache marked
	// banned and the peer removed from the registry.
	v, ok := s.banStatusCache.Load(pid.String())
	require.True(t, ok, "banStatusCache must be primed on ban")
	require.True(t, v.(banStatusCacheEntry).banned, "banStatusCache must mark the peer banned")
	_, found := reg.Get(pid.String())
	require.False(t, found, "the banned circuit-only peer must be removed from the registry")
}

// TestDisconnectPeersOnBanList_IgnoresRelayedPeersOfBannedRelayIP: once a
// relay's IP is on the ban list (e.g. an operator ban), peers connected
// THROUGH that relay must not be swept - only peers directly at that IP.
func TestDisconnectPeersOnBanList_IgnoresRelayedPeersOfBannedRelayIP(t *testing.T) {
	s, reg := newServerWithLocalRegistry(t)
	relayedPID := mustNewPeerID(t)
	relayID := mustNewPeerID(t)
	reg.Register(&blockchain.PeerInfo{ID: relayedPID.String()})

	s.banList = &recordingBanList{banned: map[string]bool{"198.51.100.9": true}}
	s.P2PClient = &MockServerP2PClient{peers: []p2pMessageBus.PeerInfo{{
		ID:    relayedPID.String(),
		Addrs: []string{fmt.Sprintf("/ip4/198.51.100.9/tcp/9905/p2p/%s/p2p-circuit/p2p/%s", relayID, relayedPID)},
	}}}

	s.disconnectPeersOnBanList(context.Background(), "sweep")

	_, found := reg.Get(relayedPID.String())
	require.True(t, found, "a peer reached over a circuit must not be evicted when the relay's IP is banned")
}

func TestServer_ConnectPeer_AllowsCircuitThroughBannedRelayIP(t *testing.T) {
	s, _ := newServerWithLocalRegistry(t)
	s.banList = &recordingBanList{banned: map[string]bool{"198.51.100.9": true}}

	addr := fmt.Sprintf("/ip4/198.51.100.9/tcp/9905/p2p/12D3KooWAfBVdmphtMFPVq3GEpcg3QMiRbrwD9mpd6D6fc4CswRw/p2p-circuit/p2p/%s", mustNewPeerID(t))
	client := &MockServerP2PClient{}
	client.On("Connect", mock.Anything, addr).Return(nil)
	s.P2PClient = client

	resp, err := s.ConnectPeer(context.Background(), &p2p_api.ConnectPeerRequest{PeerAddress: addr})
	require.NoError(t, err)
	require.True(t, resp.Success, "a circuit dial target is not the relay; the relay IP ban must not block it")
	client.AssertExpectations(t)
}

func TestServer_ConnectPeer_AllowsCircuitViaDNSAddrOfBannedRelay(t *testing.T) {
	s, _ := newServerWithLocalRegistry(t)
	s.banList = &recordingBanList{banned: map[string]bool{"127.0.0.1": true, "::1": true}}

	addr := fmt.Sprintf("/dns4/localhost/tcp/9905/p2p/12D3KooWAfBVdmphtMFPVq3GEpcg3QMiRbrwD9mpd6D6fc4CswRw/p2p-circuit/p2p/%s", mustNewPeerID(t))
	client := &MockServerP2PClient{}
	client.On("Connect", mock.Anything, addr).Return(nil)
	s.P2PClient = client

	resp, err := s.ConnectPeer(context.Background(), &p2p_api.ConnectPeerRequest{PeerAddress: addr})
	require.NoError(t, err)
	require.True(t, resp.Success, "the DNS name in a circuit addr is the relay's, not the dial target's")
	client.AssertExpectations(t)
}

// TestOnPeerBanned_IncrementsBanEventsCounter confirms the score-threshold
// ban path increments prometheusP2PBanEvents under the actual reason label,
// and that an out-of-band reason (a caller not going through the known
// AddBanScore constants) is bounded to ReasonUnknown rather than minting a
// new label value.
func TestOnPeerBanned_IncrementsBanEventsCounter(t *testing.T) {
	initPrometheusMetrics()

	s, _ := newServerWithLocalRegistry(t)
	s.banList = &recordingBanList{}
	s.P2PClient = &MockServerP2PClient{}

	spamBefore := testutil.ToFloat64(prometheusP2PBanEvents.WithLabelValues(ReasonSpam))
	unknownBefore := testutil.ToFloat64(prometheusP2PBanEvents.WithLabelValues(ReasonUnknown))

	s.onPeerBanned(mustNewPeerID(t).String(), ReasonSpam)
	require.Equal(t, spamBefore+1, testutil.ToFloat64(prometheusP2PBanEvents.WithLabelValues(ReasonSpam)))

	s.onPeerBanned(mustNewPeerID(t).String(), "not_a_known_reason")
	require.Equal(t, unknownBefore+1, testutil.ToFloat64(prometheusP2PBanEvents.WithLabelValues(ReasonUnknown)),
		"an unrecognised reason must be bounded to ReasonUnknown, not minted as a new label value")
}

// TestBanPeer_IncrementsBanEventsCounter confirms the operator BanPeer RPC —
// which bypasses AddBanScore/onPeerBanned entirely — still increments
// prometheusP2PBanEvents, under a distinguishing "operator_ban" reason.
func TestBanPeer_IncrementsBanEventsCounter(t *testing.T) {
	initPrometheusMetrics()

	s, _ := newServerWithLocalRegistry(t)
	s.banList = &recordingBanList{}

	before := testutil.ToFloat64(prometheusP2PBanEvents.WithLabelValues(ReasonOperatorBan))

	resp, err := s.BanPeer(context.Background(), &p2p_api.BanPeerRequest{Addr: "203.0.113.9", Until: time.Now().Add(time.Hour).Unix()})
	require.NoError(t, err)
	require.True(t, resp.Ok)
	require.Equal(t, before+1, testutil.ToFloat64(prometheusP2PBanEvents.WithLabelValues(ReasonOperatorBan)))
}

func TestHandleBanEvent_IPOnlyEventDisconnectsMatchingPeer(t *testing.T) {
	s, reg := newServerWithLocalRegistry(t)
	pid := mustNewPeerID(t)
	reg.Register(&blockchain.PeerInfo{ID: pid.String()})
	require.Equal(t, 1, reg.Count())

	s.banList = &recordingBanList{banned: map[string]bool{"198.51.100.9": true}}
	s.P2PClient = &MockServerP2PClient{peers: []p2pMessageBus.PeerInfo{{
		ID:    pid.String(),
		Addrs: []string{fmt.Sprintf("/ip4/198.51.100.9/tcp/9905/p2p/%s", pid)},
	}}}

	// IP-only event, as emitted by BanList.Add (operator BanPeer RPC).
	s.handleBanEvent(context.Background(), BanEvent{Action: banActionAdd, IP: "198.51.100.9"})

	require.Equal(t, 0, reg.Count(), "peer with banned IP must be removed from the registry")
}

func TestDisconnectPreExistingBannedPeers_DisconnectsOnStartup(t *testing.T) {
	s, reg := newServerWithLocalRegistry(t)
	bannedPID := mustNewPeerID(t)
	okPID := mustNewPeerID(t)
	reg.Register(&blockchain.PeerInfo{ID: bannedPID.String()})
	reg.Register(&blockchain.PeerInfo{ID: okPID.String()})

	s.banList = &recordingBanList{banned: map[string]bool{"198.51.100.9": true}}
	s.P2PClient = &MockServerP2PClient{peers: []p2pMessageBus.PeerInfo{
		{ID: bannedPID.String(), Addrs: []string{fmt.Sprintf("/ip4/198.51.100.9/tcp/9905/p2p/%s", bannedPID)}},
		{ID: okPID.String(), Addrs: []string{fmt.Sprintf("/ip4/192.0.2.10/tcp/9905/p2p/%s", okPID)}},
	}}

	s.disconnectPreExistingBannedPeers(context.Background())

	require.Equal(t, 1, reg.Count(), "only the banned peer must be removed")
	_, found := reg.Get(okPID.String())
	require.True(t, found, "non-banned peer must survive the startup sweep")
}

func TestServer_DisconnectPeer_RemovesPeer(t *testing.T) {
	s, reg := newServerWithLocalRegistry(t)
	pid := mustNewPeerID(t)
	reg.Register(&blockchain.PeerInfo{ID: pid.String()})

	resp, err := s.DisconnectPeer(context.Background(), &p2p_api.DisconnectPeerRequest{PeerId: pid.String()})
	require.NoError(t, err)
	require.True(t, resp.Success)
	require.Equal(t, 0, reg.Count())

	// A failed close is reported, and the peer still leaves the registry.
	reg.Register(&blockchain.PeerInfo{ID: pid.String()})
	s.P2PClient = &disconnectCapableClient{err: errors.NewServiceError("close failed")}
	resp, err = s.DisconnectPeer(context.Background(), &p2p_api.DisconnectPeerRequest{PeerId: pid.String()})
	require.NoError(t, err)
	require.False(t, resp.Success)
	require.Contains(t, resp.Error, "close failed")
	require.Equal(t, 0, reg.Count())
}

func TestServer_DisconnectPeer_InvalidPeerID(t *testing.T) {
	s, _ := newServerWithLocalRegistry(t)

	resp, err := s.DisconnectPeer(context.Background(), &p2p_api.DisconnectPeerRequest{PeerId: "not-a-peer-id"})
	require.NoError(t, err)
	require.False(t, resp.Success)
	require.NotEmpty(t, resp.Error)
}

func TestDisconnectBannedPeerByID_UsesNetworkDisconnectWhenAvailable(t *testing.T) {
	s, _ := newServerWithLocalRegistry(t)
	pid := mustNewPeerID(t)

	client := &disconnectCapableClient{}
	s.P2PClient = client

	require.NoError(t, s.disconnectBannedPeerByID(context.Background(), pid, "test"))

	require.Equal(t, []peer.ID{pid}, client.disconnected,
		"ban path must sever the libp2p connection when the client supports it")
}

func TestDisconnectPeersOnBanList_SeversConnectionEvenWhenNotInRegistry(t *testing.T) {
	s, reg := newServerWithLocalRegistry(t)
	pid := mustNewPeerID(t)
	require.Equal(t, 0, reg.Count(), "peer intentionally absent from the registry")

	s.banList = &recordingBanList{banned: map[string]bool{"198.51.100.9": true}}
	client := &disconnectCapableClient{}
	client.peers = []p2pMessageBus.PeerInfo{{
		ID:    pid.String(),
		Addrs: []string{fmt.Sprintf("/ip4/198.51.100.9/tcp/9905/p2p/%s", pid)},
	}}
	s.P2PClient = client

	s.disconnectPeersOnBanList(context.Background(), "sweep")

	require.Equal(t, []peer.ID{pid}, client.disconnected,
		"sweep must still sever the libp2p connection when the client supports it")
}

func TestServer_ConnectPeer_RefusesBannedAddress(t *testing.T) {
	s, _ := newServerWithLocalRegistry(t)
	s.banList = &recordingBanList{banned: map[string]bool{"198.51.100.9": true}}

	client := &MockServerP2PClient{}
	s.P2PClient = client

	resp, err := s.ConnectPeer(context.Background(), &p2p_api.ConnectPeerRequest{
		PeerAddress: "/ip4/198.51.100.9/tcp/9905/p2p/12D3KooWAfBVdmphtMFPVq3GEpcg3QMiRbrwD9mpd6D6fc4CswRw",
	})
	require.NoError(t, err)
	require.False(t, resp.Success)
	client.AssertNotCalled(t, "Connect", mock.Anything, mock.Anything)
}

func TestServer_ConnectPeer_RefusesBannedDNSAddress(t *testing.T) {
	s, _ := newServerWithLocalRegistry(t)
	s.banList = &recordingBanList{banned: map[string]bool{"127.0.0.1": true, "::1": true}}

	client := &MockServerP2PClient{}
	s.P2PClient = client

	resp, err := s.ConnectPeer(context.Background(), &p2p_api.ConnectPeerRequest{
		PeerAddress: "/dns4/localhost/tcp/9905/p2p/12D3KooWAfBVdmphtMFPVq3GEpcg3QMiRbrwD9mpd6D6fc4CswRw",
	})
	require.NoError(t, err)
	require.False(t, resp.Success, "a DNS multiaddr resolving to a banned IP must be refused")
	client.AssertNotCalled(t, "Connect", mock.Anything, mock.Anything)
}

func TestServer_ConnectPeer_FailsClosedOnUnresolvableDNS(t *testing.T) {
	s, _ := newServerWithLocalRegistry(t)
	s.banList = &recordingBanList{banned: map[string]bool{"198.51.100.9": true}}

	client := &MockServerP2PClient{}
	s.P2PClient = client

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := s.ConnectPeer(ctx, &p2p_api.ConnectPeerRequest{
		PeerAddress: "/dns4/does-not-exist.invalid/tcp/9905/p2p/12D3KooWAfBVdmphtMFPVq3GEpcg3QMiRbrwD9mpd6D6fc4CswRw",
	})
	require.NoError(t, err)
	require.False(t, resp.Success, "an unresolvable DNS multiaddr must be refused (fail closed)")
	require.NotEmpty(t, resp.Error)
	client.AssertNotCalled(t, "Connect", mock.Anything, mock.Anything)
}

// TestServer_ConnectPeer_FailsClosedOnInvalidMultiaddr pins the fail-closed
// ordering now that the parse is the first gate in checkMultiaddrBanned.
func TestServer_ConnectPeer_FailsClosedOnInvalidMultiaddr(t *testing.T) {
	s, _ := newServerWithLocalRegistry(t)
	s.banList = &recordingBanList{}

	client := &MockServerP2PClient{}
	s.P2PClient = client

	resp, err := s.ConnectPeer(context.Background(), &p2p_api.ConnectPeerRequest{PeerAddress: "not-a-multiaddr"})
	require.NoError(t, err)
	require.False(t, resp.Success, "an unparseable multiaddr must be refused (fail closed)")
	require.NotEmpty(t, resp.Error)
	client.AssertNotCalled(t, "Connect", mock.Anything, mock.Anything)
}

func TestServer_ConnectPeer_ConnectsViaClient(t *testing.T) {
	s, _ := newServerWithLocalRegistry(t)
	s.banList = &recordingBanList{}

	addr := "/ip4/192.0.2.10/tcp/9905/p2p/12D3KooWAfBVdmphtMFPVq3GEpcg3QMiRbrwD9mpd6D6fc4CswRw"
	client := &MockServerP2PClient{}
	client.On("Connect", mock.Anything, addr).Return(nil)
	s.P2PClient = client

	resp, err := s.ConnectPeer(context.Background(), &p2p_api.ConnectPeerRequest{PeerAddress: addr})
	require.NoError(t, err)
	require.True(t, resp.Success)
	client.AssertExpectations(t)
}

func TestShouldSkipBannedPeer_IPBanWithoutRegistryBan(t *testing.T) {
	s, reg := newServerWithLocalRegistry(t)
	pid := mustNewPeerID(t)

	s.banList = &recordingBanList{banned: map[string]bool{"198.51.100.9": true}}
	s.P2PClient = &MockServerP2PClient{peers: []p2pMessageBus.PeerInfo{{
		ID:    pid.String(),
		Addrs: []string{fmt.Sprintf("/ip4/198.51.100.9/tcp/9905/p2p/%s", pid)},
	}}}

	require.False(t, reg.IsBannedPeer(pid.String()), "peer intentionally not banned in the registry")
	require.True(t, s.shouldSkipBannedPeer(pid.String(), "test"),
		"an operator IP ban must drop gossip even without a registry score ban")
}

// TestShouldSkipBannedPeer_RelayedPeerOfBannedRelayIPNotSkipped: gossip from a
// peer reached over a circuit must not be dropped just because the RELAY's IP
// is on the ban list.
func TestShouldSkipBannedPeer_RelayedPeerOfBannedRelayIPNotSkipped(t *testing.T) {
	s, reg := newServerWithLocalRegistry(t)
	pid := mustNewPeerID(t)
	relayID := mustNewPeerID(t)

	s.banList = &recordingBanList{banned: map[string]bool{"198.51.100.9": true}}
	s.P2PClient = &MockServerP2PClient{peers: []p2pMessageBus.PeerInfo{{
		ID:    pid.String(),
		Addrs: []string{fmt.Sprintf("/ip4/198.51.100.9/tcp/9905/p2p/%s/p2p-circuit/p2p/%s", relayID, pid)},
	}}}

	require.False(t, reg.IsBannedPeer(pid.String()), "peer intentionally not banned in the registry")
	require.False(t, s.shouldSkipBannedPeer(pid.String(), "test"),
		"a relay IP ban must not drop gossip from peers behind the relay")
}

// TestCleanupPeerMaps_EvictsExpiredIPBanEntries mirrors the reputationCache
// eviction test: isPeerIPBanned only ever inserts, so cleanupPeerMaps must
// sweep expired ipBanCache entries or the map grows once per unique peer ID.
func TestCleanupPeerMaps_EvictsExpiredIPBanEntries(t *testing.T) {
	s := &Server{
		logger:     ulogger.TestLogger{},
		peerMapTTL: time.Minute,
	}

	now := time.Now()
	s.ipBanCache.Store("expired-peer", ipBanCacheEntry{
		banned:    true,
		expiresAt: now.Add(-time.Second),
	})
	s.ipBanCache.Store("fresh-peer", ipBanCacheEntry{
		banned:    false,
		expiresAt: now.Add(reputationCacheTTL),
	})

	s.cleanupPeerMaps()

	_, expiredStillThere := s.ipBanCache.Load("expired-peer")
	require.False(t, expiredStillThere, "expired ipBanCache entry must be evicted")
	_, freshStillThere := s.ipBanCache.Load("fresh-peer")
	require.True(t, freshStillThere, "fresh ipBanCache entry must survive cleanup")
}

func TestHandleBlockTopic_IPBannedPeerDropped(t *testing.T) {
	s, reg := newServerWithLocalRegistry(t)
	banned := mustNewPeerID(t)
	self := mustNewPeerID(t)

	s.notificationCh = make(chan *notificationMsg, 10)
	s.banList = &recordingBanList{banned: map[string]bool{"198.51.100.9": true}}
	client := &MockServerP2PClient{peerID: self}
	client.peers = []p2pMessageBus.PeerInfo{{
		ID:    banned.String(),
		Addrs: []string{fmt.Sprintf("/ip4/198.51.100.9/tcp/9905/p2p/%s", banned)},
	}}
	s.P2PClient = client

	msg, err := json.Marshal(BlockMessage{
		PeerID:     banned.String(),
		Hash:       "000000000019d6689c085ae165831e934ff763ae46a2a6c172b3f1b60a8ce26f",
		Height:     1,
		DataHubURL: "http://203.0.113.5:8090",
	})
	require.NoError(t, err)

	s.handleBlockTopic(context.Background(), msg, banned.String())

	require.Empty(t, s.notificationCh, "IP-banned peer's block must not reach WebSocket clients")
	require.Equal(t, 0, reg.Count(), "IP-banned peer must not be re-registered by its gossip")
}

// banPeerInRegistry pushes a peer over the score-based ban threshold.
func banPeerInRegistry(t *testing.T, reg *blockchain.CentralizedPeerRegistry, pid peer.ID) {
	t.Helper()
	reg.AddBanScore(pid.String(), "spam", 0)
	_, banned := reg.AddBanScore(pid.String(), "spam", 0)
	require.True(t, banned, "two spam scores must cross the default ban threshold")
}

func TestHandleBlockTopic_BannedPeerDroppedBeforeRegistrationAndForwarding(t *testing.T) {
	s, reg := newServerWithLocalRegistry(t)
	banned := mustNewPeerID(t)
	self := mustNewPeerID(t)
	banPeerInRegistry(t, reg, banned)

	s.notificationCh = make(chan *notificationMsg, 10)
	s.P2PClient = &MockServerP2PClient{peerID: self}

	msg, err := json.Marshal(BlockMessage{
		PeerID:     banned.String(),
		Hash:       "000000000019d6689c085ae165831e934ff763ae46a2a6c172b3f1b60a8ce26f",
		Height:     1,
		DataHubURL: "http://203.0.113.5:8090",
	})
	require.NoError(t, err)

	s.handleBlockTopic(context.Background(), msg, banned.String())

	require.Empty(t, s.notificationCh, "banned peer's block must not reach WebSocket clients")
	_, ok := s.blockPeerMap.Load("000000000019d6689c085ae165831e934ff763ae46a2a6c172b3f1b60a8ce26f")
	require.False(t, ok, "banned peer must not be recorded in the block peer map")
	// The handler must not have (re-)registered the banned peer; if a ban-score
	// entry exists it must show no message activity.
	if got, found := reg.Get(banned.String()); found {
		require.True(t, got.LastMessageTime.IsZero(), "banned peer must not be re-registered as active")
		require.Zero(t, got.BytesReceived, "banned peer's traffic must not be accounted")
	}
}

func TestHandleNodeStatusTopic_BannedPeerDropped(t *testing.T) {
	s, reg := newServerWithLocalRegistry(t)
	banned := mustNewPeerID(t)
	self := mustNewPeerID(t)
	banPeerInRegistry(t, reg, banned)

	s.notificationCh = make(chan *notificationMsg, 10)
	s.P2PClient = &MockServerP2PClient{peerID: self}

	msg, err := json.Marshal(NodeStatusMessage{
		PeerID:        banned.String(),
		BestHeight:    123,
		BestBlockHash: "000000000019d6689c085ae165831e934ff763ae46a2a6c172b3f1b60a8ce26f",
	})
	require.NoError(t, err)

	s.handleNodeStatusTopic(context.Background(), msg, banned.String())

	require.Empty(t, s.notificationCh, "banned peer's node_status must not reach WebSocket clients")
	if got, found := reg.Get(banned.String()); found {
		require.Zero(t, got.Height, "banned peer's height must not be updated")
	}
}

const (
	busTestWait  = 10 * time.Second
	busTestTick  = 20 * time.Millisecond
	banTestTopic = "ban-enforcement-test"
	// busQuietWindow bounds how long a test watches for something that must
	// not happen.
	busQuietWindow = 2 * time.Second
)

// listenAddrLogger records the addresses the bus logs once libp2p has bound
// them: Port 0 picks them at random and the Client interface has no accessor.
type listenAddrLogger struct {
	ulogger.TestLogger
	mu    sync.Mutex
	addrs []ma.Multiaddr
}

func (l *listenAddrLogger) Infof(format string, args ...any) {
	if format != "Listening on: %v" || len(args) != 1 {
		return
	}

	if addrs, ok := args[0].([]ma.Multiaddr); ok {
		l.mu.Lock()
		l.addrs = addrs
		l.mu.Unlock()
	}
}

// newBusClient starts a real go-p2p-message-bus client on random ports with
// private IPs allowed, no DHT and no bootstrap peers, and returns it with the
// addresses it bound.
func newBusClient(t *testing.T, name string, opts ...func(*p2pMessageBus.Config)) (p2pMessageBus.Client, []ma.Multiaddr) {
	t.Helper()

	privKey, err := p2pMessageBus.GeneratePrivateKey()
	require.NoError(t, err)

	logger := &listenAddrLogger{}
	conf := p2pMessageBus.Config{
		Name:                         name,
		Logger:                       logger,
		PrivateKey:                   privKey,
		Port:                         0,
		AllowPrivateIPs:              true,
		DHTMode:                      "off",
		DisableDefaultBootstrapPeers: true,
	}
	for _, opt := range opts {
		opt(&conf)
	}

	client, err := p2pMessageBus.NewClient(conf)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })

	logger.mu.Lock()
	defer logger.mu.Unlock()
	require.NotEmpty(t, logger.addrs, "the bus did not log its listen addresses")

	return client, logger.addrs
}

// ipv6LoopbackDialGater lets a client dial IPv6 loopback addresses only. Once B
// has met A, its peerstore holds all of A's addresses and a plain redial may
// pick any of them; this pins B's redials to "::1", the address the ban list
// in these tests matches.
type ipv6LoopbackDialGater struct{}

func (ipv6LoopbackDialGater) InterceptPeerDial(peer.ID) bool { return true }

func (ipv6LoopbackDialGater) InterceptAddrDial(_ peer.ID, addr ma.Multiaddr) bool {
	return strings.HasPrefix(addr.String(), "/ip6/::1/")
}

func (ipv6LoopbackDialGater) InterceptAccept(network.ConnMultiaddrs) bool { return true }

func (ipv6LoopbackDialGater) InterceptSecured(network.Direction, peer.ID, network.ConnMultiaddrs) bool {
	return true
}

func (ipv6LoopbackDialGater) InterceptUpgraded(network.Conn) (bool, control.DisconnectReason) {
	return true, 0
}

// dialAddr returns the multiaddr of client's listener whose IP component is
// ipPrefix ("/ip4/127.0.0.1/" or "/ip6/::1/"), with its peer ID appended.
func dialAddr(t *testing.T, client p2pMessageBus.Client, addrs []ma.Multiaddr, ipPrefix string) string {
	t.Helper()

	for _, addr := range addrs {
		if strings.HasPrefix(addr.String(), ipPrefix) {
			return fmt.Sprintf("%s/p2p/%s", addr, client.GetID())
		}
	}

	require.FailNow(t, "no listen address with prefix "+ipPrefix, "bound: %v", addrs)

	return ""
}

// disconnectCountingClient embeds a real client and records every
// DisconnectPeer call before forwarding it, so tests count network disconnects.
type disconnectCountingClient struct {
	p2pMessageBus.Client
	mu    sync.Mutex
	calls []peer.ID
}

func (d *disconnectCountingClient) DisconnectPeer(ctx context.Context, pid peer.ID) error {
	d.mu.Lock()
	d.calls = append(d.calls, pid)
	d.mu.Unlock()

	return d.Client.(p2pMessageBus.PeerDisconnector).DisconnectPeer(ctx, pid)
}

func (d *disconnectCountingClient) disconnects() []peer.ID {
	d.mu.Lock()
	defer d.mu.Unlock()

	return append([]peer.ID(nil), d.calls...)
}

// receivedMessages records the gossip a Server's topic handler was given.
type receivedMessages struct {
	mu    sync.Mutex
	items []string
}

func (r *receivedMessages) add(from, data string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.items = append(r.items, from+"/"+data)
}

func (r *receivedMessages) has(from peer.ID, data string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, item := range r.items {
		if item == from.String()+"/"+data {
			return true
		}
	}

	return false
}

// banFixture is node A, a Server over a real client, with peers B and C
// connected to it: B over IPv6 loopback and C over IPv4 loopback, so an IP ban
// on "::1" matches B and not C. Both have authored a message on a topic A
// subscribed to, which is what makes A's GetPeers list them.
type banFixture struct {
	s                *Server
	a                *disconnectCountingClient
	b, c             p2pMessageBus.Client
	bID, cID         peer.ID
	aAddrV4, aAddrV6 string
	received         *receivedMessages
}

func newBanFixture(t *testing.T) *banFixture {
	t.Helper()

	ctx := context.Background()

	realA, aAddrs := newBusClient(t, "node-a")
	_, canSever := realA.(networkDisconnector)
	require.True(t, canSever, "the real client must satisfy networkDisconnector, or a ban never closes a connection")

	b, _ := newBusClient(t, "node-b", func(conf *p2pMessageBus.Config) { conf.ConnectionGater = ipv6LoopbackDialGater{} })
	c, _ := newBusClient(t, "node-c")

	f := &banFixture{
		a:        &disconnectCountingClient{Client: realA},
		b:        b,
		c:        c,
		bID:      mustDecodePeerID(t, b.GetID()),
		cID:      mustDecodePeerID(t, c.GetID()),
		aAddrV4:  dialAddr(t, realA, aAddrs, "/ip4/127.0.0.1/"),
		aAddrV6:  dialAddr(t, realA, aAddrs, "/ip6/::1/"),
		received: &receivedMessages{},
	}

	f.s, _ = newServerWithLocalRegistry(t)
	f.s.P2PClient = f.a
	f.s.banList = &recordingBanList{banned: map[string]bool{"::1": true}}
	f.s.subscribeToTopic(ctx, banTestTopic, func(_ context.Context, data []byte, fromID string) {
		f.received.add(fromID, string(data))
	})

	require.NoError(t, b.Connect(ctx, f.aAddrV6))
	require.NoError(t, c.Connect(ctx, f.aAddrV4))

	require.Eventually(t, func() bool {
		_ = b.Publish(ctx, banTestTopic, []byte("hello"))
		_ = c.Publish(ctx, banTestTopic, []byte("hello"))

		return f.hasAddrs(f.bID) && f.hasAddrs(f.cID)
	}, busTestWait, 100*time.Millisecond, "A never listed both peers with addresses")

	return f
}

func mustDecodePeerID(t *testing.T, id string) peer.ID {
	t.Helper()

	pid, err := peer.Decode(id)
	require.NoError(t, err)

	return pid
}

// hasAddrs reports whether A's GetPeers lists the peer with an open connection.
func (f *banFixture) hasAddrs(pid peer.ID) bool {
	for _, p := range f.a.GetPeers() {
		if p.ID == pid.String() {
			return len(p.Addrs) > 0
		}
	}

	return false
}

func (f *banFixture) connected(pid peer.ID) bool {
	return len(f.a.PeerAddrs(pid.String())) > 0
}

// redial has B dial A over IPv6 loopback again and waits until A sees it.
func (f *banFixture) redial(t *testing.T) {
	t.Helper()

	// Connect returns at once, without dialling, while B still holds the
	// connection A closed, so wait until B has seen the close.
	require.Eventually(t, func() bool { return len(f.b.PeerAddrs(f.a.GetID())) == 0 }, busTestWait, busTestTick,
		"B never saw A close the connection")

	require.NoError(t, f.b.Connect(context.Background(), f.aAddrV6))
	require.Eventually(t, func() bool { return f.connected(f.bID) }, busTestWait, busTestTick)

	for _, addr := range f.a.PeerAddrs(f.bID.String()) {
		require.True(t, strings.HasPrefix(addr, "/ip6/::1/"), "B must be seen on the address the IP ban matches, got %s", addr)
	}
}

// Each way a peer is banned or dropped by peer ID closes A's libp2p connection
// to B, once, and leaves C connected and delivering, through a real client.
func TestBanPaths_RealClient_CloseOnlyTheBannedPeer(t *testing.T) {
	ctx := context.Background()

	paths := []struct {
		name string
		ban  func(t *testing.T, f *banFixture)
	}{
		{"ban event", func(_ *testing.T, f *banFixture) {
			f.s.handleBanEvent(ctx, BanEvent{Action: banActionAdd, PeerID: f.bID.String(), Reason: "test"})
		}},
		{"score ban", func(_ *testing.T, f *banFixture) {
			f.s.onPeerBanned(f.bID.String(), ReasonSpam)
		}},
		{"operator disconnect RPC", func(t *testing.T, f *banFixture) {
			resp, err := f.s.DisconnectPeer(ctx, &p2p_api.DisconnectPeerRequest{PeerId: f.bID.String()})
			require.NoError(t, err)
			require.True(t, resp.Success, resp.Error)
		}},
	}

	for _, path := range paths {
		t.Run(path.name, func(t *testing.T) {
			f := newBanFixture(t)
			f.s.connectedPeersProbe.Store(&peersProbe{nonEmpty: true, checkedAt: time.Now()})

			path.ban(t, f)

			require.Equal(t, []peer.ID{f.bID}, f.a.disconnects())
			require.Nil(t, f.s.connectedPeersProbe.Load(), "disconnect must invalidate the cached peer probe")
			require.Eventually(t, func() bool { return !f.connected(f.bID) }, busTestWait, busTestTick,
				"the ban must close A's connection to B")
			require.True(t, f.connected(f.cID), "the ban of B must leave C connected")

			require.Eventually(t, func() bool {
				_ = f.c.Publish(ctx, banTestTopic, []byte("after-ban"))

				return f.received.has(f.cID, "after-ban")
			}, busTestWait, 100*time.Millisecond, "C's messages must still reach A after B was banned")
		})
	}
}

// A banned peer whose address is on the IP ban list is cut, after a redial,
// once per sweep, never by the redial itself. Each disconnectPeersOnBanList
// call here is one tick of the banSweepInterval sweep.
func TestDisconnectPeersOnBanList_RealClient_RedialIsCutOncePerSweep(t *testing.T) {
	f := newBanFixture(t)
	ctx := context.Background()

	f.s.handleBanEvent(ctx, BanEvent{Action: banActionAdd, PeerID: f.bID.String(), Reason: "test"})
	require.Eventually(t, func() bool { return !f.connected(f.bID) }, busTestWait, busTestTick)

	// Nothing blocks the redial, and it alone triggers no disconnect.
	f.redial(t)
	require.Never(t, func() bool {
		return len(f.a.disconnects()) != 1 || !f.connected(f.bID)
	}, busQuietWindow, 100*time.Millisecond, "a redial alone must not cause another disconnect")

	for sweep := 1; sweep <= 2; sweep++ {
		f.s.disconnectPeersOnBanList(ctx, "sweep")

		require.Len(t, f.a.disconnects(), 1+sweep, "sweep %d must disconnect B exactly once", sweep)
		require.Eventually(t, func() bool { return !f.connected(f.bID) }, busTestWait, busTestTick)

		if sweep == 1 {
			f.redial(t)
		}
	}

	// B stays away until it redials: a sweep with nothing connected is a no-op.
	f.s.disconnectPeersOnBanList(ctx, "sweep")
	require.Len(t, f.a.disconnects(), 3)

	for _, pid := range f.a.disconnects() {
		require.Equal(t, f.bID, pid, "only B matches the ban list; C must never be disconnected")
	}

	require.True(t, f.connected(f.cID), "C must stay connected throughout")
}

// A new IP ban scans all connected peers, including a banned peer that
// redialled. A queued score-ban IP event can do the same after the direct cut.
func TestListenForBanEvents_RealClient_RedialCutOnIPAdds(t *testing.T) {
	cases := []struct {
		name      string
		scoreBan  bool
		followUps []string
	}{
		{name: "operator IP adds", followUps: []string{"192.0.2.57", "192.0.2.58"}},
		{name: "queued score-ban IP add", scoreBan: true, followUps: []string{""}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newBanFixture(t)
			bl, _ := newOwnedUnbanBanList(t)
			f.s.banList = bl
			f.s.banChan = bl.Subscribe()
			ctx, cancel := context.WithCancel(context.Background())
			var done chan struct{}
			t.Cleanup(func() {
				cancel()
				if done != nil {
					<-done
				}
				bl.Unsubscribe(f.s.banChan)
			})

			startListener := func() {
				done = make(chan struct{})
				go func() {
					defer close(done)
					f.s.listenForBanEvents(ctx)
				}()
			}
			banIP := func(ip string) {
				resp, err := f.s.BanPeer(ctx, &p2p_api.BanPeerRequest{Addr: ip, Until: time.Now().Add(time.Hour).Unix()})
				require.NoError(t, err)
				require.True(t, resp.Ok)
			}

			start := time.Now()
			if tc.scoreBan {
				// Leave the score ban's IP event queued until after the redial.
				f.s.onPeerBanned(f.bID.String(), ReasonSpam)
			} else {
				startListener()
				banIP("::1")
			}
			require.Eventually(t, func() bool { return !f.connected(f.bID) }, busTestWait, busTestTick)
			require.Equal(t, []peer.ID{f.bID}, f.a.disconnects())

			for i, ip := range tc.followUps {
				f.redial(t)
				if tc.scoreBan {
					startListener()
				} else {
					banIP(ip)
				}
				require.Eventually(t, func() bool { return !f.connected(f.bID) }, busTestWait, busTestTick)
				require.Len(t, f.a.disconnects(), i+2)
				require.Equal(t, f.bID, f.a.disconnects()[i+1])
				require.True(t, f.connected(f.cID), "unbanned peer must stay connected")
			}
			require.Less(t, time.Since(start), banSweepInterval, "each cut must precede the periodic sweep")
		})
	}
}
