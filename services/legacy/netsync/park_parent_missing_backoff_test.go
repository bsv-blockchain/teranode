package netsync

import (
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/stretchr/testify/require"
)

// TestParentMissingBackoff is the regression test for a hot retry that had the
// node running flat out and committing nothing.
//
// Measured on mainnet on 2026-09-10 at 14:15. A parked block whose parent was
// genuinely absent failed to commit, kept its blob, and left its parent queued
// for a drain, so the very next turn picked the same block and failed the same
// way: 1,494 of the last 3,000 log lines were that one failure, about seven a
// second, on the goroutine that commits blocks. A second parked block whose
// parent WAS the current tip sat behind it and never got a turn, with 127 more
// stacked behind that.
//
// A parent that is genuinely missing will not appear within a turn, so waiting
// before asking again costs nothing and hands the turn to a block that can be
// committed.
func TestParentMissingBackoff(t *testing.T) {
	newPark := func(t *testing.T) *blockPark {
		t.Helper()

		return newParkWiringHarness(t, true).sm.blockPark
	}

	parent := chainhash.Hash{0xaa}

	entryFor := func(n byte) parkedBlock {
		return parkedBlock{hash: chainhash.Hash{n}, prevBlock: parent, size: 1024, parkedAt: time.Now()}
	}

	t.Run("a block that just failed for a missing parent is passed over", func(t *testing.T) {
		p := newPark(t)

		e := entryFor(0x01)
		e.parentMissingAt = time.Now()
		require.True(t, p.AdoptWritten(e))

		_, ok := p.FirstChildFor(parent)
		require.False(t, ok,
			"offering it again in the same second is what spent every turn failing")
	})

	t.Run("and is offered again once the backoff has passed", func(t *testing.T) {
		p := newPark(t)

		e := entryFor(0x02)
		e.parentMissingAt = time.Now().Add(-parentMissingRetryAfter - time.Second)
		require.True(t, p.AdoptWritten(e))

		got, ok := p.FirstChildFor(parent)
		require.True(t, ok, "the backoff is a floor on the retry, not an abandonment")
		require.Equal(t, e.hash, got.hash)
	})

	t.Run("a sibling that never failed still gets the turn", func(t *testing.T) {
		// The whole point. One uncommittable block must not starve a committable
		// one that shares its parent.
		p := newPark(t)

		stuck := entryFor(0x03)
		stuck.parentMissingAt = time.Now()
		require.True(t, p.AdoptWritten(stuck))

		ready := entryFor(0x04)
		require.True(t, p.AdoptWritten(ready))

		got, ok := p.FirstChildFor(parent)
		require.True(t, ok)
		require.Equal(t, ready.hash, got.hash,
			"the drain must reach the block it can commit rather than retrying the one it cannot")
	})

	t.Run("a block that never failed is unaffected", func(t *testing.T) {
		p := newPark(t)
		require.True(t, p.AdoptWritten(entryFor(0x05)))

		_, ok := p.FirstChildFor(parent)
		require.True(t, ok, "the backoff must only apply to a block that actually failed this way")
	})

}

// TestParkedBlockFailed_StampsAMissingParent pins the WIRING. The cases above set
// the stamp by hand, so a mutation that never wrote it passed all of them — the
// same trap as a settings field that is declared and never loaded, and the third
// time it has caught me today.
func TestParkedBlockFailed_StampsAMissingParent(t *testing.T) {
	parent := chainhash.Hash{0xba}

	t.Run("a missing parent is stamped, and the block goes back to the park", func(t *testing.T) {
		h := newParkWiringHarness(t, true)

		entry := parkedBlock{hash: chainhash.Hash{0x11}, prevBlock: parent, size: 1024, parkedAt: time.Now()}

		// The drain hands parkedBlockFailed a block it took out of the park.
		require.True(t, h.sm.blockPark.AdoptWritten(entry))
		entry, ok := h.sm.blockPark.Take(entry.hash)
		require.True(t, ok)

		// The error shape the store returns for a parent it does not have, which
		// is what parkCommitFailure grades as the parent being gone.
		err := errors.NewProcessingError("failed to get block header for previous block",
			errors.NewBlockNotFoundError("not found"))

		require.False(t, h.sm.parkedBlockFailed(entry, err),
			"the drain must stop walking this branch")

		got, ok := h.sm.blockPark.Take(entry.hash)
		require.True(t, ok, "a missing parent keeps the blob; the block is already downloaded")
		require.False(t, got.parentMissingAt.IsZero(),
			"without the stamp the next turn picks this same block again, which is the seven-a-second spin")
	})

	t.Run("a local fault is not stamped as a missing parent, because it says nothing about the parent", func(t *testing.T) {
		h := newParkWiringHarness(t, true)

		// The parent is in the chain: a retry-later failure is stamped only when the
		// chain positively lacks the parent (see the missing-parent refusal below).
		entry := parkedBlock{hash: chainhash.Hash{0x12}, prevBlock: h.genesis, size: 1024, parkedAt: time.Now()}

		require.True(t, h.sm.blockPark.AdoptWritten(entry))
		entry, ok := h.sm.blockPark.Take(entry.hash)
		require.True(t, ok)

		h.sm.parkedBlockFailed(entry, errors.NewStorageError("the store is not answering"))

		got, ok := h.sm.blockPark.Take(entry.hash)
		require.True(t, ok)
		require.True(t, got.parentMissingAt.IsZero(),
			"a busy store says nothing about the parent; it has a backoff of its own (TestStoreFaultBackoff)")
	})

	// Block validation refuses a legacy block whose parent it does not hold with a
	// plain ServiceError (processBlockFound, bitcoin-sv/teranode#4973).
	// parkCommitFailure reads it as retryLater, which on its own carries no stamp, so
	// the drain offered the block again on the very next turn while its parent was
	// still missing.
	refusal := func() error {
		server := errors.NewServiceError("[processBlockFound][hash] legacy block has no stored parent parent-hash")

		// The shape the park sees: the gRPC round trip, then netsync's own wrap.
		return errors.NewProcessingError("failed to process block", errors.UnwrapGRPC(errors.WrapGRPC(server)))
	}

	t.Run("a missing-parent refusal is stamped and is not offered on the next turn", func(t *testing.T) {
		h := newParkWiringHarness(t, true)

		entry := parkedBlock{hash: chainhash.Hash{0x13}, prevBlock: parent, size: 1024, parkedAt: time.Now()}

		require.True(t, h.sm.blockPark.AdoptWritten(entry))
		entry, ok := h.sm.blockPark.Take(entry.hash)
		require.True(t, ok)

		require.Equal(t, parkDispositionRetryLater, parkCommitFailure(refusal()), "precondition: the refusal reads as retry-later")
		require.False(t, h.sm.parkedBlockFailed(entry, refusal()))

		_, ok = h.sm.blockPark.FirstChildFor(parent)
		require.False(t, ok, "the next commit turn must pass over a block whose parent is still missing")
		require.Empty(t, h.sm.blockPark.TakeChildren(parent), "nor may the drain that takes every child hand it out")

		got, ok := h.sm.blockPark.Take(entry.hash)
		require.True(t, ok, "the block stays parked; it commits once its parent lands")
		require.False(t, got.parentMissingAt.IsZero(), "the missing-parent backoff is stamped")
	})

	t.Run("the same refusal with the parent in the chain is not stamped", func(t *testing.T) {
		h := newParkWiringHarness(t, true)

		entry := parkedBlock{hash: chainhash.Hash{0x14}, prevBlock: h.genesis, size: 1024, parkedAt: time.Now()}

		require.True(t, h.sm.blockPark.AdoptWritten(entry))
		entry, ok := h.sm.blockPark.Take(entry.hash)
		require.True(t, ok)

		h.sm.parkedBlockFailed(entry, refusal())

		got, ok := h.sm.blockPark.FirstChildFor(h.genesis)
		require.True(t, ok, "a parent that has landed since must not cost the block a backoff")
		require.Equal(t, entry.hash, got.hash)
	})
}

// TestStoreFaultBackoff: a parked block whose commit failed on this node's own store is kept and
// waits out a backoff, since the store that refused one attempt's writes refuses the next one's;
// once the backoff has passed, the sweep's tick offers it again if its parent is the tip.
func TestStoreFaultBackoff(t *testing.T) {
	t.Run("a store fault is stamped, and the drain passes the block over inside the backoff", func(t *testing.T) {
		h := newParkWiringHarness(t, true)

		entry := parkedBlock{hash: chainhash.Hash{0x21}, prevBlock: h.genesis, size: 1024, parkedAt: time.Now()}
		require.True(t, h.sm.blockPark.AdoptWritten(entry))
		entry, ok := h.sm.blockPark.Take(entry.hash)
		require.True(t, ok)

		// Quick validation's give-up on block 823,045 with every write refused, once the lock
		// fault no longer hides it: a spend the store's open circuit breaker refused.
		spendRefused := errors.NewUtxoError("error in aerospike spend (batched mode) - errors",
			errors.JoinCapped(10, errors.NewServiceUnavailableError("[SPEND] circuit breaker open, rejecting request")))
		err := errors.NewProcessingError("failed to process block",
			errors.NewProcessingError("[applyList][hash] 2 of 2 transactions failed again with no progress, giving up", spendRefused))
		require.Equal(t, parkDispositionRetryLater, parkCommitFailure(err), "precondition: the block is kept")

		require.False(t, h.sm.parkedBlockFailed(entry, err))

		_, ok = h.sm.blockPark.FirstChildFor(h.genesis)
		require.False(t, ok, "dispatched again at once, the block's whole validation re-runs against a store that refuses every write")
		require.Empty(t, h.sm.blockPark.TakeChildren(h.genesis), "nor may the drain that takes every child hand it out")

		got, ok := h.sm.blockPark.Take(entry.hash)
		require.True(t, ok, "the block stays parked")
		require.Equal(t, uint32(1), got.storeFaults)
	})

	t.Run("once the backoff has passed the sweep's tick offers it again, and it commits", func(t *testing.T) {
		h := newParkWiringHarness(t, true)
		h.sm.parkCommits = make(chan parkCommit, parkSweepRPCBudget)

		child := h.blocks[1].MsgBlock().BlockHash()
		parent := h.blocks[0].MsgBlock().BlockHash()

		h.validation.failOnce(child, errors.NewStorageError("the store refused the write"))

		require.NoError(t, h.deliver(t, 1))
		require.NoError(t, h.deliver(t, 0))
		h.drainOneParkCommit(t)
		h.requireCommitted(t, parent)
		require.Equal(t, 1, h.validation.callsFor(child), "the first attempt failed on the store")

		// A faulted block whose parent is not the tip cannot commit yet, so the tick leaves it.
		behind := parkedBlock{hash: chainhash.Hash{0x77}, prevBlock: chainhash.Hash{0x66}, size: 1024, parkedAt: time.Now()}
		require.True(t, h.sm.blockPark.AdoptWritten(behind))

		// A child of the tip with no store fault is the drain's to offer, not the tick's.
		unfaulted := parkedBlock{hash: chainhash.Hash{0x78}, prevBlock: parent, size: 1024, parkedAt: time.Now()}
		require.True(t, h.sm.blockPark.AdoptWritten(unfaulted))

		h.sm.reofferParkedBlocksAfterStoreFault(time.Now())
		require.Empty(t, h.sm.parkCommits, "inside the backoff the tick leaves the block parked")

		h.sm.blockPark.mu.Lock()
		for _, hash := range []chainhash.Hash{child, behind.hash} {
			h.sm.blockPark.entries[hash].storeFaultAt = time.Now().Add(-storeFaultRetryFirst)
			h.sm.blockPark.entries[hash].storeFaults = 1
		}
		h.sm.blockPark.mu.Unlock()

		// The sweep's own ticker, without the block handler's startup pass, which would
		// commit the tip's children itself. The blocks are too young for the sweep proper.
		previous := parkSweepInterval
		parkSweepInterval = 10 * time.Millisecond
		t.Cleanup(func() { parkSweepInterval = previous })

		h.sm.quit = make(chan struct{})
		done := make(chan struct{})

		go func() {
			defer close(done)

			h.sm.runParkSweep()
		}()

		require.True(t, WaitUntil(func() bool { return len(h.sm.parkCommits) > 0 }, 5*time.Second),
			"once its backoff has passed, only the sweep's tick offers a kept block again")
		close(h.sm.quit)
		<-done

		require.Len(t, h.sm.parkCommits, 1, "only the tip's faulted child is offered")
		h.drainOneParkCommit(t)

		exists, err := h.chain.GetBlockExists(h.sm.ctx, &child)
		require.NoError(t, err)
		require.True(t, exists, "the re-offered block commits from disk")
		require.Equal(t, 2, h.validation.callsFor(child))
		h.sm.blockPark.mu.Lock()
		_, stillParked := h.sm.blockPark.entries[behind.hash]
		h.sm.blockPark.mu.Unlock()
		require.True(t, stillParked, "the block behind a missing parent stays parked")
	})

	t.Run("each fault doubles the wait, up to two minutes", func(t *testing.T) {
		require.Equal(t, 30*time.Second, storeFaultRetryAfter(1))
		require.Equal(t, time.Minute, storeFaultRetryAfter(2))
		require.Equal(t, 2*time.Minute, storeFaultRetryAfter(3))
		require.Equal(t, 2*time.Minute, storeFaultRetryAfter(40))
	})
}
