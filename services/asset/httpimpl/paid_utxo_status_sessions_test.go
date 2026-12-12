package httpimpl

import (
	"strconv"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/auth"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/stretchr/testify/require"
)

func TestPaidStatusSessionsBoundAndExpire(t *testing.T) {
	now := time.Now()
	sessions := newPaidStatusSessions(2, time.Minute, func() time.Time { return now })
	identity, err := wallet.NewTestWalletForRandomKey(t).GetPublicKey(t.Context(), wallet.GetPublicKeyArgs{IdentityKey: true}, "")
	require.NoError(t, err)
	first := &auth.PeerSession{SessionNonce: "first", PeerIdentityKey: identity.PublicKey, IsAuthenticated: true}
	second := &auth.PeerSession{SessionNonce: "second", PeerIdentityKey: identity.PublicKey, IsAuthenticated: true}
	third := &auth.PeerSession{SessionNonce: "third"}
	require.NoError(t, sessions.AddSession(first))
	require.NoError(t, sessions.AddSession(second))
	require.True(t, sessions.ClaimInitialRequestNonce("identity", "initial-nonce"))
	require.False(t, sessions.ClaimInitialRequestNonce("identity", "initial-nonce"))
	require.True(t, sessions.ClaimMessageNonce(first.SessionNonce, "message"))
	require.False(t, sessions.ClaimMessageNonce(first.SessionNonce, "message"))

	now = now.Add(30 * time.Second)
	sessions.UpdateSession(first)
	require.NoError(t, sessions.AddSession(third))
	require.Len(t, sessions.byNonce, 2)
	require.False(t, sessions.HasSession(second.SessionNonce))
	sessions.UpdateSession(second)
	result, err := sessions.GetSession(identity.PublicKey.ToDERHex())
	require.NoError(t, err)
	require.Same(t, first, result)

	now = now.Add(time.Minute)
	require.False(t, sessions.HasSession(identity.PublicKey.ToDERHex()))
	require.False(t, sessions.ClaimMessageNonce(third.SessionNonce, "message"))
	require.Empty(t, sessions.byNonce)
	require.Empty(t, sessions.byIdentity)

	other, err := wallet.NewTestWalletForRandomKey(t).GetPublicKey(t.Context(), wallet.GetPublicKeyArgs{IdentityKey: true}, "")
	require.NoError(t, err)
	sessions = newPaidStatusSessions(paidStatusSessionsPerPayer+1, time.Minute, time.Now)
	require.NoError(t, sessions.AddSession(&auth.PeerSession{SessionNonce: "other", PeerIdentityKey: other.PublicKey}))
	for i := range paidStatusSessionsPerPayer + 1 {
		require.NoError(t, sessions.AddSession(&auth.PeerSession{SessionNonce: strconv.Itoa(i), PeerIdentityKey: identity.PublicKey}))
	}
	require.True(t, sessions.HasSession("other"))
	require.False(t, sessions.HasSession("0"))
	require.Equal(t, paidStatusSessionsPerPayer, sessions.byIdentity[identity.PublicKey.ToDERHex()])
}

func TestPaidStatusSessionRetiresBeforeDroppingNonceHistory(t *testing.T) {
	sessions := newPaidStatusSessions(1, time.Minute, time.Now)
	session := &auth.PeerSession{SessionNonce: "session"}
	require.NoError(t, sessions.AddSession(session))
	for i := range paidStatusSessionMessages {
		require.True(t, sessions.ClaimMessageNonce(session.SessionNonce, strconv.Itoa(i)))
	}
	require.False(t, sessions.ClaimMessageNonce(session.SessionNonce, "next"))
	require.False(t, sessions.HasSession(session.SessionNonce))
	require.False(t, sessions.ClaimMessageNonce(session.SessionNonce, "0"))
}
