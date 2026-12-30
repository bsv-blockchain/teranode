package subtreeprocessor

import "sync/atomic"

// Superseded reports whether the processor took back what this request was built from after the
// request was made: reset() retired the state, or ParentTxMap was emptied or closed while the request
// still held it, because the processor needed the map again. A meta build that cannot find a parent
// has then not failed on its own: the build is cancelled, not failed and not retried. The zero value,
// a request made without a processor, is never superseded. A request that afterBlockSnapshot.storeOnce
// makes carries the token of the state its snapshot was taken from, and its claim on what the map held
// then.
func (r NewSubtreeRequest) Superseded() bool {
	return (r.superseded != nil && r.superseded.Load()) || r.parents.gone()
}

// supersedeToken is the flag shared by the store requests of the current state. Made on first use,
// so a processor built without a constructor needs no setup.
func (stp *SubtreeProcessor) supersedeToken() *atomic.Bool {
	if token := stp.supersedeFlag.Load(); token != nil {
		return token
	}

	stp.supersedeFlag.CompareAndSwap(nil, new(atomic.Bool))

	return stp.supersedeFlag.Load()
}

// supersedeStoreRequests marks the store requests stamped with the current token as superseded and
// starts a new state for the requests made from now on. The requests afterBlockSnapshot.storeOnce
// makes carry the token current when their snapshot was taken. It sets a flag and waits for nothing,
// so reset() never waits for a store. It runs before the tx map is cleared: a build that misses a
// parent because of the clear then finds the flag set.
func (stp *SubtreeProcessor) supersedeStoreRequests() {
	if old := stp.supersedeFlag.Swap(new(atomic.Bool)); old != nil {
		old.Store(true)
	}
}
