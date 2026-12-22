// Package utxo provides UTXO (Unspent Transaction Output) management for the BSV Blockchain Teranode implementation.
//
// This file defines the UnminedTxIterator interface and UnminedTransaction struct for efficiently
// iterating over transactions that have not yet been included in a block.
package utxo

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
)

// UnminedTransaction represents an unmined transaction in the UTXO store.
// It contains metadata about transactions that have been validated but not yet included in a block.
type UnminedTransaction struct {
	*subtree.Node
	TxInpoints   *subtree.TxInpoints
	CreatedAt    int
	Locked       bool
	Skip         bool
	UnminedSince int
	BlockIDs     []uint32
	// LanePosition is the record's own lane position (util/lane), or 0 for none. Only an iterator
	// asked for it fills it, at utxostore_laneMigration shadow, for block assembly's reload: the
	// pool keeps it so the lane bitmaps of the subtrees the reload builds hold the tx.
	LanePosition uint64
	// Mined and ParentOverCap are set only by block assembly's reload from the lane window, at
	// utxostore_laneMigration rows and lanes, which judges by the lane rows instead of BlockIDs.
	// Mined: a row of the reload target's chain takes the record, which is passed on only because
	// its unmined_since is still set and the reload repairs it. ParentOverCap: a parent whose lane
	// position the record carries reads unmined and is below its lane's cap grant.
	Mined         bool
	ParentOverCap bool
	// ParentLanePositions is the record's copy of its parents' lane positions, in the order of
	// TxInpoints.ParentTxHashes, set only by that reload, for its parent check at lanes.
	ParentLanePositions []uint64
}

// InconsistentTxRecord is a lightweight record used by the consistency scan.
// It contains only the fields needed to detect unmined_since inconsistencies:
// transactions that have block_ids on the main chain but unmined_since still set.
type InconsistentTxRecord struct {
	Hash         chainhash.Hash
	BlockIDs     []uint32
	UnminedSince int
}

// MissingExternalSkipper is a store that offers block assembly's load scan: an
// unmined record marked external whose file the external store does not have is
// counted and returned as a Skip record carrying its hash (Node.Hash), block IDs
// and unmined_since, instead of failing the scan. Block assembly repairs such a
// record if it is already mined on the best chain, and otherwise adds the hash to
// the drop filter of the queue drain after the load, so an implementation must
// not omit the record. Block
// assembly finds it with
// As, and uses it only while its parent chain check drops a skipped record's
// children. It falls back to GetUnminedTxIterator otherwise, and on a store
// without it. Aerospike at utxostore_laneMigration=lanes returns a configuration error.
type MissingExternalSkipper interface {
	GetUnminedTxIteratorSkippingMissingExternal() (UnminedTxIterator, error)
}

// UnminedTxIterator provides an interface to iterate over unmined transactions efficiently.
// It enables streaming access to large sets of unmined transactions without loading them all into memory.
// Implementations should be safe for concurrent use and handle context cancellation appropriately.
type UnminedTxIterator interface {
	// Next advances the iterator and returns a batch of unmined transactions, or nil if iteration is done.
	// The batch size is implementation-dependent and optimized for performance.
	// Returns an empty slice when iteration is complete, or an error if one occurred during iteration or data retrieval.
	Next(ctx context.Context) ([]*UnminedTransaction, error)
	// Err returns the first error encountered during iteration.
	// Should be called after Next returns nil to check for iteration errors.
	Err() error
	// Close releases any resources held by the iterator.
	// Must be called when iteration is complete to prevent resource leaks.
	Close() error
}

// ConsistencyScanIterator provides a lightweight scan over all records to detect
// unmined_since inconsistencies. Unlike UnminedTxIterator, it only fetches
// txid, block_ids, and unmined_since — no TxInpoints or heavy data.
type ConsistencyScanIterator interface {
	Next(ctx context.Context) ([]*InconsistentTxRecord, error)
	TotalScanned() int64
	Err() error
	Close() error
}
