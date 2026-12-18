// Package subtreeprocessor provides functionality for processing transaction subtrees in Teranode.
package subtreeprocessor

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// Options represents a function type for configuring the SubtreeProcessor.
// This type implements the functional options pattern, allowing for flexible and
// extensible configuration of the SubtreeProcessor with optional parameters.
// Multiple options can be composed together to customize processor behavior.
type Options func(*SubtreeProcessor)

// WithMmapDir enables mmap-backed subtree Nodes stored in the given directory.
// When set, subtree Node arrays are allocated as file-backed mmap regions instead
// of on the Go heap, eliminating GC pressure and enabling OS-managed paging.
// An empty string disables mmap (uses heap allocation).
func WithMmapDir(dir string) Options {
	return func(stp *SubtreeProcessor) {
		stp.mmapDir = dir
	}
}

// WithRetainedSubtrees makes closeRetiredSubtrees keep every subtree fn returns mapped,
// for readers outside the processor such as cached mining jobs. fn is called on the
// processor goroutine at every close.
func WithRetainedSubtrees(fn func() []*subtreepkg.Subtree) Options {
	return func(stp *SubtreeProcessor) {
		stp.retainedSubtrees = fn
	}
}

// WithTxMapDirs enables disk-backed transaction map using the given directories.
// Each directory should ideally be on a separate physical disk for I/O parallelism.
// When set, the currentTxMap is replaced with a DiskTxMap that uses sharded
// cuckoo filters for fast existence checks and BadgerDB for TxInpoints storage.
// Empty or nil keeps the in-memory SplitTxInpointsMap.
func WithTxMapDirs(dirs []string) Options {
	return func(stp *SubtreeProcessor) {
		stp.txMapDirs = dirs
	}
}

// WithTxMetaEvictor makes the processor publish txmeta DELETEs for every tx its
// conflict processing marks conflicting, so subtree validation evicts the stale
// non-conflicting cache entries. A nil evictor disables publishing.
func WithTxMetaEvictor(e *TxMetaEvictor) Options {
	return func(stp *SubtreeProcessor) {
		stp.txMetaEvictor = e
	}
}

// WithStoredSet makes the processor cut every mining template at the first chained subtree that is
// not in set, which the storage side fills as it stores (blockassembly_storedPrefixTemplate). Nil,
// the default, publishes the whole chain as before.
func WithStoredSet(set *StoredSet) Options {
	return func(stp *SubtreeProcessor) {
		stp.storedSet = set
		stp.prefixWatch = newStoredPrefixWatch()
	}
}

// WithStoreQueue makes the processor hand every store request to q, which accepts it without
// waiting for space, instead of sending on newSubtreeChan (blockassembly_storedPrefixTemplate).
// The processor still waits for the snapshot stores it sends itself. Nil, the default, keeps the
// blocking send.
func WithStoreQueue(q *StoreQueue) Options {
	return func(stp *SubtreeProcessor) {
		stp.storeQueue = q
	}
}

// WithLaneCapReader makes the processor read the running cap's cap grants (running_cap.go) with read
// instead of the blockchain client's LaneCap.
func WithLaneCapReader(read func(ctx context.Context, target *chainhash.Hash, height uint32) (*lane.Cap, error)) Options {
	return func(stp *SubtreeProcessor) {
		stp.laneCapRead = read
	}
}

// WithLaneBitmapsKeeper makes the processor build the lane bitmaps (util/lane) of each subtree it
// chains, at utxostore_laneMigration shadow, and hand them to k before a mining candidate can list
// the subtree. At off it is ignored.
func WithLaneBitmapsKeeper(k LaneBitmapsKeeper) Options {
	return func(stp *SubtreeProcessor) {
		stp.laneKeeper = k
	}
}
