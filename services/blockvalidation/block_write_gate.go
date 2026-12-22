package blockvalidation

import (
	"context"
	"sync"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
)

// blockWriteGate lets one validation at a time write the UTXO records of a block. Quick
// validation and full validation both write them, and both take the gate for the block's
// hash before their first write and release it after the block is stored or the attempt
// has failed. Each checks, once it holds the gate, whether the block is already stored.
//
// Without it, a full validation that checked which of a block's transactions had records
// before quick validation wrote them goes on to write those it thought missing. When later
// blocks have spent a record and the pruner has deleted it in the meantime, that write
// brings it back with no block id and with outputs the chain has spent.
//
// The zero value is ready to use. The gate lives in memory, so a restart clears it along
// with every validation that held it.
type blockWriteGate struct {
	mu      sync.Mutex
	entries map[chainhash.Hash]*blockWriteGateEntry

	// onWait, when set, runs when a caller finds the gate held and starts to wait. Tests use
	// it to order two validations without sleeping.
	onWait func(hash chainhash.Hash)
}

// blockWriteGateBusyError is returned by a caller that does not wait, such as the revalidation
// worker, when another validation still owns the block's validation slot or holds its write gate.
type blockWriteGateBusyError struct{}

func (*blockWriteGateBusyError) Error() string {
	return "another validation of this block still owns its validation slot or holds its write gate"
}

// newBlockWriteGateBusyError returns a ServiceError, which callers retry later, that errors.As
// finds as a *blockWriteGateBusyError.
func newBlockWriteGateBusyError(caller string, hash *chainhash.Hash) error {
	err := errors.NewServiceError("[%s][%s] another validation of this block still owns its validation slot or holds its write gate", caller, hash.String())
	err.SetWrappedErr(&blockWriteGateBusyError{})

	return err
}

type blockWriteGateEntry struct {
	held chan struct{}
	refs int
}

// acquire waits until no other caller holds the gate for hash, or ctx ends. The release it
// returns must be called exactly once.
func (g *blockWriteGate) acquire(ctx context.Context, hash chainhash.Hash) (release func(), err error) {
	entry := g.ref(hash)

	g.mu.Lock()
	onWait := g.onWait
	g.mu.Unlock()

	select {
	case entry.held <- struct{}{}:
	default:
		if onWait != nil {
			onWait(hash)
		}

		select {
		case entry.held <- struct{}{}:
		case <-ctx.Done():
			g.drop(hash, entry)

			return nil, ctx.Err()
		}
	}

	return func() {
		<-entry.held
		g.drop(hash, entry)
	}, nil
}

// tryAcquire takes the gate for hash only if no other caller holds it. ok is false when another
// caller holds it, and then release is nil.
func (g *blockWriteGate) tryAcquire(hash chainhash.Hash) (release func(), ok bool) {
	entry := g.ref(hash)

	select {
	case entry.held <- struct{}{}:
		return func() {
			<-entry.held
			g.drop(hash, entry)
		}, true
	default:
		g.drop(hash, entry)

		return nil, false
	}
}

// waitFree waits until no caller holds the gate for hash, or ctx ends. It leaves the gate free,
// so another caller can take it before the waiter acts.
func (g *blockWriteGate) waitFree(ctx context.Context, hash chainhash.Hash) error {
	release, err := g.acquire(ctx, hash)
	if err != nil {
		return err
	}

	release()

	return nil
}

// ref returns hash's entry, created if needed, with one more reference that drop gives back.
func (g *blockWriteGate) ref(hash chainhash.Hash) *blockWriteGateEntry {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.entries == nil {
		g.entries = make(map[chainhash.Hash]*blockWriteGateEntry)
	}

	entry := g.entries[hash]
	if entry == nil {
		entry = &blockWriteGateEntry{held: make(chan struct{}, 1)}
		g.entries[hash] = entry
	}

	entry.refs++

	return entry
}

func (g *blockWriteGate) drop(hash chainhash.Hash, entry *blockWriteGateEntry) {
	g.mu.Lock()
	defer g.mu.Unlock()

	entry.refs--
	if entry.refs == 0 {
		delete(g.entries, hash)
	}
}
