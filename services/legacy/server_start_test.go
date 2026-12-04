package legacy

import (
	"context"
	"testing"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/legacy/peer_api"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// TestStart_FSMContextCancellation verifies graceful shutdown handling when
// the context is cancelled during the FSM wait. The error must be returned
// (not swallowed) and must be a context error so the service manager can
// distinguish it from a real failure.
func TestStart_FSMContextCancellation(t *testing.T) {
	ctx := context.Background()

	mockBlockchainClient := &blockchain.Mock{}
	mockBlockchainClient.On("WaitUntilFSMTransitionFromIdleState", mock.Anything).Return(context.Canceled)

	server := &Server{
		logger:           ulogger.TestLogger{},
		settings:         &settings.Settings{},
		blockchainClient: mockBlockchainClient,
	}

	readyCh := make(chan struct{})
	err := server.Start(ctx, readyCh)

	require.Error(t, err)
	require.True(t, errors.IsContextError(err), "expected context error, got %v", err)
	mockBlockchainClient.AssertExpectations(t)
}

// TestStop_NilInnerServer covers the issue #1032 crash path: when newServer
// fails (e.g. "no valid listen address"), Server.Init leaves the inner
// s.server nil. The daemon error path then calls Server.Stop, which must not
// dereference the nil inner server. Without the guard this panics with a
// SIGSEGV in a daemon goroutine and takes the whole test binary down.
func TestStop_NilInnerServer(t *testing.T) {
	s := &Server{
		logger:   ulogger.TestLogger{},
		settings: &settings.Settings{},
		// server intentionally left nil — mirrors the post-Init-failure state.
	}

	require.NotPanics(t, func() {
		err := s.Stop(context.Background())
		require.NoError(t, err)
	})
}

// setban sends the legacy service an IP or a subnet. The ban has to reach the ban list the server
// admits peers by, whether or not a matching peer is connected, as in bitcoin-sv.
func TestServerBanPeer_RecordsAnIPOrSubnetWithoutAConnectedPeer(t *testing.T) {
	s := &Server{logger: ulogger.TestLogger{}, server: &server{logger: ulogger.TestLogger{}, banList: emptyWritableBanList(t)}}
	until := time.Now().Add(time.Hour).Unix()

	require.NoError(t, s.banPeer(t.Context(), "10.1.0.0/16", until))
	require.True(t, s.server.banList.IsBanned("10.1.2.3:8333"), "a subnet ban covers a host inside it")
	require.False(t, s.server.banList.IsBanned("10.2.0.1"))

	require.NoError(t, s.banPeer(t.Context(), "8.8.8.8", until))
	require.True(t, s.server.banList.IsBanned("8.8.8.8:51000"))

	require.NoError(t, s.banPeer(t.Context(), "9.9.9.9:8333", until), "an IP:port is accepted as before")
	require.True(t, s.server.banList.IsBanned("9.9.9.9"))
	require.Contains(t, s.server.banList.ListBanned(), "9.9.9.9", "an IP:port is stored as its IP")
	require.NotContains(t, s.server.banList.ListBanned(), "9.9.9.9:8333")
	require.Contains(t, s.server.banList.ListBanned(), "10.1.0.0/16", "a subnet is stored as given")

	require.Error(t, s.banPeer(t.Context(), "not-an-address", until))

	require.NoError(t, s.banPeer(t.Context(), "2001:db8::/32", until))
	require.True(t, s.server.banList.IsBanned("[2001:db8::7]:8333"), "an IPv6 peer address with a port is inside the prefix")
	require.False(t, s.server.banList.IsBanned("[2001:db9::1]:8333"))
}

// setban remove sends an IP, an IP:port or a CIDR subnet. UnbanPeer lifts the ban list entry before
// it returns, so a ban that follows it holds however late the peer loop runs the queued unban.
func TestServerUnbanPeer_LiftsAnIPOrSubnetBeforeItReturns(t *testing.T) {
	srv := &server{logger: ulogger.TestLogger{}, ctx: t.Context(), banList: emptyWritableBanList(t), unbanPeer: make(chan unbanPeerReq, 8)}
	s := &Server{logger: ulogger.TestLogger{}, server: srv}
	state := newTestPeerState()
	until := time.Now().Add(time.Hour)

	for _, ban := range []string{"10.0.0.0/24", "8.8.8.8", "9.9.9.9"} {
		require.NoError(t, srv.banList.Add(t.Context(), ban, until))
	}

	state.banned.Set("8.8.8.8", until)
	state.banned.Set("9.9.9.9", until)

	// unban calls UnbanPeer, then runs the peer loop's step for the request it queued
	unban := func(addr string) {
		t.Helper()

		_, err := s.UnbanPeer(t.Context(), &peer_api.UnbanPeerRequest{Addr: addr})
		require.NoError(t, err)

		srv.handleUnbanPeerMsg(state, (<-srv.unbanPeer).addr)
	}

	unban("10.0.0.0/24")
	require.False(t, srv.banList.IsBanned("10.0.0.5"), "the subnet is lifted")

	unban("8.8.8.8")
	require.False(t, srv.banList.IsBanned("8.8.8.8"))

	_, held := state.banned.Get("8.8.8.8")
	require.False(t, held, "a bare host is also lifted from the peer loop's own list")

	unban("9.9.9.9:8333")
	require.False(t, srv.banList.IsBanned("9.9.9.9"), "an IP:port still works")

	_, held = state.banned.Get("9.9.9.9")
	require.False(t, held, "the port is stripped before the host is lifted")

	// a misbehaviour ban keys the host as the peer connected from it; setban may spell it otherwise
	origCfg := cfg
	cfg = &config{BanDuration: time.Hour}

	t.Cleanup(func() { cfg = origCfg })

	for _, addr := range []string{"[2001:db8::1]:8333", "[::ffff:10.0.0.5]:8333"} {
		sp := newTestOutboundPeer(t, srv, addr)
		sp.ctx = t.Context()
		srv.handleBanPeerMsg(state, sp)
	}

	require.Equal(t, 2, state.banned.Length())

	unban("2001:DB8::1")
	unban("10.0.0.5")
	require.Zero(t, state.banned.Length(), "any spelling of the IP lifts the peer loop's entry")

	// setban remove, then setban add, while the peer loop is busy
	_, err := s.UnbanPeer(t.Context(), &peer_api.UnbanPeerRequest{Addr: "10.0.0.1"})
	require.NoError(t, err)
	require.NoError(t, s.banPeer(t.Context(), "10.0.0.1", until.Unix()))

	srv.handleUnbanPeerMsg(state, (<-srv.unbanPeer).addr)
	require.True(t, srv.banList.IsBanned("10.0.0.1"), "an unban never lifts the ban that follows it")

	_, err = s.UnbanPeer(t.Context(), &peer_api.UnbanPeerRequest{Addr: "not-an-address"})
	require.Error(t, err)
}
