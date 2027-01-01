package protocol

import (
	"encoding/binary"
	"net"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-wire"
	"github.com/bsv-blockchain/teranode/services/svp2p/svp2ptest"
	"github.com/bsv-blockchain/teranode/services/svp2p/transport"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/stretchr/testify/require"
)

// settings/policy_settings.go excessiveblocksize: the node's own block
// acceptance ceiling, which is what the legacy wire must carry.
func TestBlockPayloadLimit(t *testing.T) {
	tests := []struct {
		name      string
		tSettings *settings.Settings
		want      uint64
	}{
		{name: "the configured excessive block size", tSettings: &settings.Settings{Policy: &settings.PolicySettings{ExcessiveBlockSize: 6_000_000_000}}, want: 6_000_000_000},
		{name: "the settings default", tSettings: &settings.Settings{Policy: &settings.PolicySettings{ExcessiveBlockSize: 4294967296}}, want: 4294967296},
		{name: "zero falls back to the default", tSettings: &settings.Settings{Policy: &settings.PolicySettings{}}, want: defaultExcessiveBlockSize},
		{name: "a negative value falls back to the default", tSettings: &settings.Settings{Policy: &settings.PolicySettings{ExcessiveBlockSize: -1}}, want: defaultExcessiveBlockSize},
		{name: "no policy at all falls back to the default", tSettings: &settings.Settings{}, want: defaultExcessiveBlockSize},
		{name: "no settings at all falls back to the default", tSettings: nil, want: defaultExcessiveBlockSize},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, BlockPayloadLimit(tt.tSettings))
		})
	}
}

// A transaction above maxtxsizepolicy is refused by validation, so the policy
// is also the most a connection buffers; with no policy it is SVNode's
// consensus transaction size.
func TestTxPayloadLimit(t *testing.T) {
	tests := []struct {
		name      string
		tSettings *settings.Settings
		want      uint64
	}{
		{name: "the configured policy size", tSettings: &settings.Settings{Policy: &settings.PolicySettings{MaxTxSizePolicy: 10_485_760}}, want: 10_485_760},
		{name: "zero means no policy limit", tSettings: &settings.Settings{Policy: &settings.PolicySettings{}}, want: transport.MaxTxPayloadConsensus},
		{name: "a negative value means no policy limit", tSettings: &settings.Settings{Policy: &settings.PolicySettings{MaxTxSizePolicy: -1}}, want: transport.MaxTxPayloadConsensus},
		{name: "a policy above consensus is held to consensus", tSettings: &settings.Settings{Policy: &settings.PolicySettings{MaxTxSizePolicy: 2_000_000_000}}, want: transport.MaxTxPayloadConsensus},
		{name: "no policy at all", tSettings: &settings.Settings{}, want: transport.MaxTxPayloadConsensus},
		{name: "no settings at all", tSettings: nil, want: transport.MaxTxPayloadConsensus},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, TxPayloadLimit(tt.tSettings))
		})
	}
}

// The cap must reach the socket, not just the process-wide go-wire default:
// every stream the manager builds carries the node's excessiveblocksize, and its
// maxtxsizepolicy as the transaction limit.
func TestInbound_StreamsCarryTheConfiguredBlockPayloadCap(t *testing.T) {
	const (
		excessive = 6_000_000_000
		maxTx     = 12_345_678
	)

	m := startedManagerWith(t, func(s *settings.Settings) {
		s.Policy = &settings.PolicySettings{ExcessiveBlockSize: excessive, MaxTxSizePolicy: maxTx}
	}, nil)

	id := testAssociationID(3)
	general := establishAssociation(t, m, id)

	raw := dialRaw(t, nodeAddr(t, m, "127.0.0.1"))
	writeMsg(t, raw, &wire.MsgCreateStream{
		AssociationID:    id,
		StreamType:       wire.StreamTypeData1,
		StreamPolicyName: wire.BlockPriorityStreamPolicy,
	})

	_, ok := readMsg(t, raw, 5*time.Second).(*wire.MsgStreamAck)
	require.True(t, ok, "the node must answer createstream with streamack")

	a := m.associationByID(id)
	require.NotNil(t, a)

	for _, streamType := range []wire.StreamType{wire.StreamTypeGeneral, wire.StreamTypeData1} {
		limit, held := a.MaxBlockPayload(streamType)
		require.True(t, held, "the association must hold stream %d", streamType)
		require.Equal(t, uint64(excessive), limit, "stream %d must carry the configured cap", streamType)

		txLimit, held := a.MaxTxPayload(streamType)
		require.True(t, held)
		require.Equal(t, uint64(maxTx), txLimit, "stream %d must carry maxtxsizepolicy", streamType)
	}

	requireChargedToTheNodeBudget(t, m, general.nc, raw)
}

// The outbound DATA1 connection is opened on a separate socket with its own
// transport config (streams.go openNewStreamConnection), so it needs the cap
// as much as the general stream does.
func TestOutbound_Data1CarriesTheConfiguredBlockPayloadCap(t *testing.T) {
	const (
		excessive = 6_000_000_000
		maxTx     = 12_345_678
	)

	peer := scriptedListener(t, svp2ptest.Script{})

	m := outboundManager(t, peer.Addr, func(s *settings.Settings) {
		s.Policy = &settings.PolicySettings{ExcessiveBlockSize: excessive, MaxTxSizePolicy: maxTx}
	})

	require.Eventually(t, func() bool { return peer.Connections() == 2 }, 10*time.Second, 50*time.Millisecond,
		"the node must dial the peer a second time for DATA1")

	cs, ok := firstIn(t, peer.Transcript, wire.CmdCreateStream).Msg.(*wire.MsgCreateStream)
	require.True(t, ok)

	require.Eventually(t, func() bool {
		a := m.associationByID(cs.AssociationID)

		return a != nil && a.HasStream(wire.StreamTypeData1)
	}, 5*time.Second, 20*time.Millisecond)

	a := m.associationByID(cs.AssociationID)
	require.NotNil(t, a)

	for _, streamType := range []wire.StreamType{wire.StreamTypeGeneral, wire.StreamTypeData1} {
		limit, held := a.MaxBlockPayload(streamType)
		require.True(t, held, "the association must hold stream %d", streamType)
		require.Equal(t, uint64(excessive), limit, "stream %d must carry the configured cap", streamType)

		txLimit, held := a.MaxTxPayload(streamType)
		require.True(t, held)
		require.Equal(t, uint64(maxTx), txLimit, "stream %d must carry maxtxsizepolicy", streamType)
	}

	requireChargedToTheNodeBudget(t, m, peer.Conns()...)
}

// requireChargedToTheNodeBudget sends part of a tx on each connection and expects
// the one node-wide budget to hold exactly the bytes that arrived.
func requireChargedToTheNodeBudget(t *testing.T, m *PeerManager, conns ...net.Conn) {
	t.Helper()

	const (
		declared = 1000
		arrived  = 400
	)

	require.Len(t, conns, 2)

	for _, nc := range conns {
		frame := make([]byte, wire.MessageHeaderSize+arrived)
		binary.LittleEndian.PutUint32(frame[0:4], uint32(m.tSettings.ChainCfgParams.Net))
		copy(frame[4:4+wire.CommandSize], wire.CmdTx)
		binary.LittleEndian.PutUint32(frame[16:20], declared)

		_, err := nc.Write(frame)
		require.NoError(t, err)
	}

	require.Eventually(t, func() bool { return m.recvBudget.Outstanding() == int64(len(conns)*arrived) },
		5*time.Second, 10*time.Millisecond, "every stream must charge the node-wide receive budget")
}
