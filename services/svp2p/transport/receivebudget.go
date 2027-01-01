package transport

import (
	"sync"
	"sync/atomic"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-wire"
)

// unchargedPayloadBytes is the largest body the read loop takes without a
// charge, tx and cmpctblock excepted: those are always charged. It is above the
// largest headers message (162,009 bytes), so a full budget never costs the
// node a handshake, a ping or a headers reply, only a large inventory list.
const unchargedPayloadBytes = 256 << 10

// ReceiveBudget is a node-wide counter of the payload bytes that connections
// hold for the messages it charges: every tx and cmpctblock, and any other
// buffered message above unchargedPayloadBytes. Smaller messages are not
// counted, and streamed blocks and blocktxn are not held. SV Node bounds the
// same exposure with -maxreceivebuffer.
//
// Bytes are charged as they arrive, so a header reserves nothing. One peer holds
// at most peerLimit of the limit.
//
// A transaction above peerLimit could never fit, so the node takes one of those
// at a time in the oversize slot, which is outside the limit. A peer that holds
// the slot therefore delays only other oversize transactions. All charged bytes
// together are at most limit plus the largest transaction a connection delivers.
//
// It counts payload bytes; the decoded form takes several times that.
type ReceiveBudget struct {
	mu        sync.Mutex
	limit     int64
	peerLimit int64
	used      int64

	// oversize is the bytes in the oversize slot, and oversizeTaken whether a
	// charge holds it.
	oversize      int64
	oversizeTaken bool
}

func NewReceiveBudget(limit, peerLimit int64) *ReceiveBudget {
	return &ReceiveBudget{limit: limit, peerLimit: peerLimit}
}

// Outstanding reports the bytes currently charged, the oversize slot included.
func (b *ReceiveBudget) Outstanding() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.used + b.oversize
}

// peerShare is what one peer holds of a ReceiveBudget. Every stream of an
// association uses the same one, so a second stream buys no second share. A nil
// budget means no bound.
type peerShare struct {
	budget *ReceiveBudget

	// used is guarded by budget.mu.
	used int64

	// established is set once the peer has sent its version and verack.
	established atomic.Bool
}

// fits reports whether a body of n bytes can ever be charged to the share.
func (s *peerShare) fits(n uint64) bool {
	return s.budget == nil || n <= uint64(s.budget.peerLimit) //nolint:gosec // a limit is never negative
}

// newCharge opens an empty charge for a body of n bytes. mayOversize lets a body
// that can never fit the share use the oversize slot.
func (s *peerShare) newCharge(n uint64, mayOversize bool) *Charge {
	if s.budget == nil {
		return nil
	}

	return &Charge{share: s, mayOversize: mayOversize && !s.fits(n)}
}

// Charge is the bytes one message holds in a ReceiveBudget. It has one owner at
// a time. Every method is safe on a nil Charge, which charges nothing.
type Charge struct {
	share       *peerShare
	mayOversize bool

	// The rest is guarded by the budget's mutex. shared counts against the peer
	// and the limit, oversize against the slot, which the charge holds while
	// holdsSlot is set.
	shared    int64
	oversize  int64
	holdsSlot bool
}

// grow adds n bytes and reports whether they were granted. What the charge
// already holds stays until Release.
func (c *Charge) grow(n int64) bool {
	if c == nil {
		return true
	}

	b := c.share.budget

	b.mu.Lock()
	defer b.mu.Unlock()

	if !c.holdsSlot {
		if c.share.used+n <= b.peerLimit && b.used+n <= b.limit {
			c.shared += n
			c.share.used += n
			b.used += n

			return true
		}

		if !c.mayOversize || b.oversizeTaken {
			return false
		}

		c.holdsSlot = true
		b.oversizeTaken = true
	}

	c.oversize += n
	b.oversize += n

	return true
}

// Release returns the bytes to the budget. A second call does nothing.
func (c *Charge) Release() {
	if c == nil {
		return
	}

	b := c.share.budget

	b.mu.Lock()
	defer b.mu.Unlock()

	c.share.used -= c.shared
	b.used -= c.shared
	b.oversize -= c.oversize

	if c.holdsSlot {
		b.oversizeTaken = false
	}

	c.shared, c.oversize, c.holdsSlot = 0, 0, false
}

// Take moves the bytes to a new owner. A later Release of c does nothing, so a
// caller can defer its own Release and still hand the bytes on.
func (c *Charge) Take() *Charge {
	if c == nil {
		return nil
	}

	b := c.share.budget

	b.mu.Lock()
	defer b.mu.Unlock()

	taken := *c
	c.shared, c.oversize, c.holdsSlot = 0, 0, false

	return &taken
}

// InboundMessage is one entry of an inbound channel. Its receiver owns Charge
// and must release it once it no longer holds the message. Exactly one of
// Message, RefusedTx and RefusedBlock is set.
type InboundMessage struct {
	Message wire.Message

	// Charge is what the message holds of the receive budget, nil for a small
	// message.
	Charge *Charge

	// RefusedTx is the id of a transaction that the budget refused. Its body
	// was read off the socket and dropped.
	RefusedTx *chainhash.Hash

	// RefusedBlock is the header of a cmpctblock that the budget refused. The
	// rest of its body was read off the socket and dropped.
	RefusedBlock *wire.BlockHeader
}

// ReleaseInbound takes the messages nobody will process off an inbound channel
// and releases their charges. Call it once the connection is closing: it
// returns when the channel closes, or when the connection is done.
func ReleaseInbound(pc PeerConn) {
	for {
		select {
		case in, open := <-pc.Inbound():
			if !open {
				return
			}

			in.Charge.Release()

		case <-pc.Done():
			// A connection closed before it started never closes its channel,
			// and never put anything on it.
			for {
				select {
				case in, open := <-pc.Inbound():
					if !open {
						return
					}

					in.Charge.Release()
				default:
					return
				}
			}
		}
	}
}
