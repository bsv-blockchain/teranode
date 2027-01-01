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

// ReceiveBudget is a node-wide counter of the payload bytes that every
// connection holds in memory, from before a body is read until its message is
// processed. SV Node bounds the same exposure with -maxreceivebuffer.
//
// It refuses a charge that would pass the limit, except when nothing is
// outstanding, so one message larger than the whole limit still gets through,
// one at a time. It counts payload bytes; the decoded form takes several times
// that.
type ReceiveBudget struct {
	mu    sync.Mutex
	limit int64
	used  int64
}

func NewReceiveBudget(limit int64) *ReceiveBudget {
	return &ReceiveBudget{limit: limit}
}

// TryCharge reserves n bytes and reports whether the reservation was granted.
// A nil budget grants every charge.
func (b *ReceiveBudget) TryCharge(n int64) (*Charge, bool) {
	if b == nil {
		return nil, true
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if b.used > 0 && b.used+n > b.limit {
		return nil, false
	}

	b.used += n

	return newCharge(b, n), true
}

// Outstanding reports the bytes currently reserved.
func (b *ReceiveBudget) Outstanding() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.used
}

// Charge is one reservation in a ReceiveBudget. It has one owner at a time.
// Every method is safe on a nil Charge, which reserves nothing.
type Charge struct {
	budget *ReceiveBudget
	n      atomic.Int64
}

func newCharge(b *ReceiveBudget, n int64) *Charge {
	c := &Charge{budget: b}
	c.n.Store(n)

	return c
}

// Release returns the bytes to the budget. A second call does nothing.
func (c *Charge) Release() {
	if c == nil {
		return
	}

	n := c.n.Swap(0)

	c.budget.mu.Lock()
	c.budget.used -= n
	c.budget.mu.Unlock()
}

// Take moves the reservation to a new owner. A later Release of c does nothing,
// so a caller can defer its own Release and still hand the bytes on.
func (c *Charge) Take() *Charge {
	if c == nil {
		return nil
	}

	return newCharge(c.budget, c.n.Swap(0))
}

// InboundMessage is one entry of an inbound channel. Its receiver owns Charge
// and must release it once it no longer holds the message.
type InboundMessage struct {
	// Message is nil when RefusedTx is set.
	Message wire.Message

	// Charge is the message's share of the receive budget, nil for a small
	// message.
	Charge *Charge

	// RefusedTx is the id of a transaction that the budget refused. Its body
	// was read off the socket and dropped.
	RefusedTx *chainhash.Hash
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
