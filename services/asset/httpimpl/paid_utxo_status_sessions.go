package httpimpl

import (
	"container/list"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-sdk/auth"
)

const (
	paidStatusSessionLimit     = 2048
	paidStatusSessionsPerPayer = 8
	paidStatusSessionIdle      = 10 * time.Minute
	paidStatusSessionMessages  = 512
)

// Keep the SDK's identity index and nonce replay protection. The list tracks
// sessions in order of activity, and every removal also clears the SDK indexes.
type paidStatusSessions struct {
	mu         sync.Mutex
	sdk        *auth.DefaultSessionManager
	byNonce    map[string]*list.Element
	byIdentity map[string]int
	active     list.List
	limit      int
	idle       time.Duration
	now        func() time.Time
}

type paidStatusSession struct {
	session  *auth.PeerSession
	identity string
	touched  time.Time
	claimed  int
}

func newPaidStatusSessions(limit int, idle time.Duration, now func() time.Time) *paidStatusSessions {
	return &paidStatusSessions{
		sdk: auth.NewSessionManager(), byNonce: make(map[string]*list.Element),
		limit: limit, idle: idle, now: now, byIdentity: make(map[string]int),
	}
}

func (s *paidStatusSessions) remove(item *list.Element) {
	entry := item.Value.(*paidStatusSession)
	session := entry.session
	s.byIdentity[entry.identity]--
	if s.byIdentity[entry.identity] == 0 {
		delete(s.byIdentity, entry.identity)
	}
	s.sdk.RemoveSession(session)
	delete(s.byNonce, session.SessionNonce)
	s.active.Remove(item)
}

func (s *paidStatusSessions) expire(now time.Time) {
	for item := s.active.Front(); item != nil && now.Sub(item.Value.(*paidStatusSession).touched) >= s.idle; item = s.active.Front() {
		s.remove(item)
	}
}

func (s *paidStatusSessions) AddSession(session *auth.PeerSession) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	s.expire(now)
	if item := s.byNonce[session.SessionNonce]; item != nil {
		return nil
	}
	if err := s.sdk.AddSession(session); err != nil {
		return err
	}
	identity := ""
	if session.PeerIdentityKey != nil {
		identity = session.PeerIdentityKey.ToDERHex()
	}
	if s.byIdentity[identity] >= paidStatusSessionsPerPayer {
		// Evict the caller's oldest session before considering another payer.
		for item := s.active.Front(); item != nil; item = item.Next() {
			if item.Value.(*paidStatusSession).identity == identity {
				s.remove(item)
				break
			}
		}
	}
	s.byIdentity[identity]++
	s.byNonce[session.SessionNonce] = s.active.PushBack(&paidStatusSession{session: session, identity: identity, touched: now})
	if s.active.Len() > s.limit {
		s.remove(s.active.Front())
	}
	return nil
}

func (s *paidStatusSessions) UpdateSession(session *auth.PeerSession) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	s.expire(now)
	// A request which started before an eviction must not reinsert a session.
	if item := s.byNonce[session.SessionNonce]; item != nil && item.Value.(*paidStatusSession).session == session {
		s.sdk.UpdateSession(session)
		item.Value.(*paidStatusSession).touched = now
		s.active.MoveToBack(item)
	}
}

func (s *paidStatusSessions) GetSession(id string) (*auth.PeerSession, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expire(s.now())
	return s.sdk.GetSession(id)
}

func (s *paidStatusSessions) HasSession(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expire(s.now())
	return s.sdk.HasSession(id)
}

func (s *paidStatusSessions) RemoveSession(session *auth.PeerSession) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if item := s.byNonce[session.SessionNonce]; item != nil && item.Value.(*paidStatusSession).session == session {
		s.remove(item)
	}
}

func (s *paidStatusSessions) ClaimMessageNonce(sessionNonce, messageNonce string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expire(s.now())
	item := s.byNonce[sessionNonce]
	if item == nil {
		return false
	}
	session := item.Value.(*paidStatusSession)
	if session.claimed == paidStatusSessionMessages {
		// Retire the whole session at the nonce limit. Forgetting only its old
		// nonces would make signed messages replayable on the same session.
		s.remove(item)
		return false
	}
	if !s.sdk.ClaimMessageNonce(sessionNonce, messageNonce) {
		return false
	}
	session.claimed++
	return true
}

func (s *paidStatusSessions) ClaimInitialRequestNonce(identityKey, initialNonce string) bool {
	return s.sdk.ClaimInitialRequestNonce(identityKey, initialNonce)
}

var _ auth.SessionManager = (*paidStatusSessions)(nil)
var _ auth.NonceClaimer = (*paidStatusSessions)(nil)
