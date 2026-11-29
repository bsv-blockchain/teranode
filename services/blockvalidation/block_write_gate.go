package blockvalidation

import (
	"context"
	"sync"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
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

type blockWriteGateEntry struct {
	held chan struct{}
	refs int
}

// acquire waits until no other caller holds the gate for hash, or ctx ends. The release it
// returns must be called exactly once.
func (g *blockWriteGate) acquire(ctx context.Context, hash chainhash.Hash) (release func(), err error) {
	g.mu.Lock()

	if g.entries == nil {
		g.entries = make(map[chainhash.Hash]*blockWriteGateEntry)
	}

	entry := g.entries[hash]
	if entry == nil {
		entry = &blockWriteGateEntry{held: make(chan struct{}, 1)}
		g.entries[hash] = entry
	}

	entry.refs++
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

func (g *blockWriteGate) drop(hash chainhash.Hash, entry *blockWriteGateEntry) {
	g.mu.Lock()
	defer g.mu.Unlock()

	entry.refs--
	if entry.refs == 0 {
		delete(g.entries, hash)
	}
}
