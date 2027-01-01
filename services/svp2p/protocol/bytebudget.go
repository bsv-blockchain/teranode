package protocol

import "sync"

// txIngestBudgetBytes bounds the serialized size of every inbound transaction
// queued for validation across all peers. The per-peer queue is bounded by
// count only, and a transaction has no size limit of its own below the block
// payload limit, so without this a few peers sending large transactions faster
// than they validate could hold gigabytes. SV Node bounds the same exposure by
// bytes (-maxreceivebuffer).
const txIngestBudgetBytes int64 = 128 << 20

// byteBudget is a node-wide byte counter shared by every peer. It refuses a
// charge that would pass the limit, except when nothing is outstanding, so one
// transaction larger than the whole limit can still be validated, one at a time.
type byteBudget struct {
	mu    sync.Mutex
	limit int64
	used  int64
}

func newByteBudget(limit int64) *byteBudget {
	return &byteBudget{limit: limit}
}

// tryCharge reserves n bytes and reports whether the reservation was granted.
// A nil budget grants every charge.
func (b *byteBudget) tryCharge(n int64) bool {
	if b == nil {
		return true
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if b.used > 0 && b.used+n > b.limit {
		return false
	}

	b.used += n

	return true
}

// release returns n bytes reserved by a successful tryCharge.
func (b *byteBudget) release(n int64) {
	if b == nil {
		return
	}

	b.mu.Lock()
	b.used -= n
	b.mu.Unlock()
}

// outstanding reports the bytes currently reserved.
func (b *byteBudget) outstanding() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.used
}
