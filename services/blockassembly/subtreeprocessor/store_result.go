package subtreeprocessor

import "time"

// StoreResult is the final outcome of storing one subtree and its meta, delivered once on
// NewSubtreeRequest.Result. ErrChan carries an error only when the store fails before it starts
// the writes, such as when the subtree cannot be serialized or an existing subtree's DAH update
// fails; a write that was started and failed is retried afterwards, and ErrChan is answered with
// nil. The result is
// posted when the store is settled: stored on the first try or on a retry, or failed because
// the retries ran out.
//
// A retry, or a meta build, cancelled during its backoff settles its part as cancelled, and the
// result is posted only if every other part has settled too. A request a worker takes after its
// context ended settles as cancelled, and so does each entry the retry processor finds queued when
// it stops, or that is handed to it afterwards. Nothing is posted for requests left in the worker
// queue at shutdown.
// A waiter must also watch its context.
//
// Below utxostore_laneMigration lanes, a subtree that existed with no meta file is reported with
// MetaStored false and Err nil. An error returned by the store's Exists check on that meta is
// reported as a failure in Err; a blob store that turns some of its own lookup errors into "not
// found" cannot be told apart from a missing meta.
type StoreResult struct {
	// SubtreeStored is true when the subtree file is in the store, written by this store or
	// found there (ExistedAlready).
	SubtreeStored bool

	// MetaStored is true when the subtree meta file is in the store, and at utxostore_laneMigration
	// lanes the lane positions file too. It is false, with MetaNotApplicable true, when no meta is
	// written: the request has no ParentTxMap, or blockassembly_storeTxInpointsForSubtreeMeta is off
	// below lanes.
	MetaStored        bool
	MetaNotApplicable bool

	// ExistedAlready is true when the subtree file was already in the store.
	ExistedAlready bool

	// Cancelled is true when the store ended because block assembly was shutting down, or a
	// reset retired the state the request was built from, not because a write failed.
	Cancelled bool

	// Err is why the store failed, when it did.
	Err error

	// CompletedAt is when the final outcome was settled, not when a waiter read it.
	CompletedAt time.Time
}

// OK reports whether everything the store has to write is in the store.
func (r StoreResult) OK() bool {
	return r.Err == nil && !r.Cancelled && r.SubtreeStored && (r.MetaStored || r.MetaNotApplicable)
}
