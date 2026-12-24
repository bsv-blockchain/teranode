// Package fields defines the field names used for accessing and storing data in the UTXO store.
//
// This package provides constants and utilities for working with database field names
// in a type-safe manner. These field names are used across various UTXO store implementations
// (Aerospike, SQL, in-memory) for consistent data access patterns.
package fields

// FieldName represents database bin/column names when getting data from UTXO store.
// It provides a type-safe way to reference field names across different database implementations,
// ensuring consistency and preventing typos when accessing UTXO data.
type FieldName string

const (
	// Tx represents the full serialized transaction data
	Tx FieldName = "tx"
	// TxID represents the transaction ID
	TxID FieldName = "txID"
	// Inputs represents the transaction inputs data
	Inputs FieldName = "inputs"
	// Outputs populates Data.Tx with the parent outputs. Data.Tx may be a partial
	// projection: do not hash or serialize it as a complete transaction.
	Outputs FieldName = "outputs"
	// External indicates external data associated with the transaction
	External FieldName = "external"
	// LockTime is the block height or timestamp until which the transaction is locked
	LockTime FieldName = "locktime"
	// Version is the transaction version number
	Version FieldName = "version"
	// Fee is the transaction fee in satoshis
	Fee FieldName = "fee"
	// SizeInBytes is the serialized size of the transaction in bytes
	SizeInBytes FieldName = "sizeInBytes"
	// ExtendedSize is the size of the transaction including additional metadata
	ExtendedSize FieldName = "extendedSize"
	// TxInpoints contains the transaction inpoints, which are references to previous transaction outputs
	TxInpoints FieldName = "txInpoints"
	// IsCoinbase indicates whether the transaction is a coinbase transaction
	IsCoinbase FieldName = "isCoinbase"
	// Conflicting indicates whether the transaction conflicts with another transaction
	Conflicting FieldName = "conflicting"
	// ConflictingChildren contains transactions that spend from this conflicting transaction
	ConflictingChildren FieldName = "conflictingCs" // bin Fieldname can only be max 15 chars in aerospike
	// ConflictingChildrenFull is set once a parent's record is so large that a later child's name could
	// be refused (Aerospike, at utxostore_laneMigration lanes). A conflict loser that carries it may
	// have a child its ConflictingChildren list does not name, so the pruner never removes it.
	ConflictingChildrenFull FieldName = "childrenFull"
	// Locked indicates whether the transaction outputs are marked as locked, and therefor not spendable
	Locked FieldName = "locked"
	// Creating indicates the transaction is in the process of being created (multi-record 2-phase commit)
	Creating FieldName = "creating"
	// RollingBack marks a creating record whose create-first transition is being undone; nothing may finalize it
	RollingBack FieldName = "rollingBack"
	// Attempt is the random token of one create-first attempt; it is written with Creating on the master and
	// every pagination child, and every write that ends the attempt is filtered on it
	Attempt FieldName = "attempt"
	// Hold marks the master of a rolled-back create-first attempt that is kept as a placeholder for its txid
	Hold FieldName = "hold"
	// HoldUntil is the unix time in seconds until which a hold refuses a new create of its txid
	HoldUntil FieldName = "holdUntil"
	// Busy marks a hold whose holder is reversing the spends of its inputs
	Busy FieldName = "busy"
	// Spenders maps the lease of each actor that may still be spending the inputs of a creating record
	// to the unix time in seconds by which its spend must end
	Spenders FieldName = "spenders"
	// Reversed marks a rolling back record whose spends have all been reversed, so the rollback needs
	// no transaction data to finish
	Reversed FieldName = "reversed"
	// BlockSeen marks a record that a block or announced subtree relies on (utxo.Store MarkBlockSeen)
	BlockSeen FieldName = "blockSeen"
	// Finalizing marks a creating master whose finalize has begun to clear its pagination children: every
	// input of the attempt is spent, and no rollback may claim the record from then on
	Finalizing FieldName = "finalizing"
	// MarkOwed marks a creating master whose transaction is in a block of the longest chain: the mark that
	// clears unminedSince was asked for it and waits until the record is complete. No rollback may claim it
	MarkOwed FieldName = "markOwed"
	// UtxoSpendableIn indicates the number of blocks after which the UTXO becomes spendable
	UtxoSpendableIn FieldName = "utxoSpendableIn"
	// SpendingHeight is the block height at which the UTXO was spent
	SpendingHeight FieldName = "spendingHeight"
	// Utxos represents the UTXOs associated with a transaction
	Utxos FieldName = "utxos"
	// TotalUtxos is the total number of UTXOs created by a transaction
	TotalUtxos FieldName = "totalUtxos"
	// RecordUtxos represents UTXOs that are stored in the record
	RecordUtxos FieldName = "recordUtxos"
	// SpentUtxos is the number of UTXOs that have been spent
	SpentUtxos FieldName = "spentUtxos"
	// TotalExtraRecs is the total number of extra records
	TotalExtraRecs FieldName = "totalExtraRecs"
	// SpentExtraRecs is the number of spent extra records
	SpentExtraRecs FieldName = "spentExtraRecs"
	// BlockIDs contains the block IDs where this transaction appears
	BlockIDs FieldName = "blockIDs"
	// BlockHeights contains the block heights where this transaction appears
	BlockHeights FieldName = "blockHeights"
	// SubtreeIdxs contains the subtree indexes where this transaction appears
	SubtreeIdxs FieldName = "subtreeIdxs"
	// Reassignments tracks UTXOs that have been reassigned
	Reassignments FieldName = "reassignments"
	// DeleteAtHeight specifies the block height at which the record should be deleted
	DeleteAtHeight FieldName = "deleteAtHeight"
	// DAHVersion counts the writes of DeleteAtHeight on a master record. Every writer bumps it with the write,
	// so a child page write that carries an older version can be refused.
	DAHVersion FieldName = "dahVer"
	// CreatedAt is the timestamp when the unmined transaction was first added to the store
	CreatedAt FieldName = "createdAt"
	// UnminedSince is the block height when an unmined transaction was first stored.
	// When set to a block height value, it indicates the transaction is unmined.
	// When nil/not set, it indicates the transaction has been mined.
	// This field replaces the combination of NotMined and StoredAtHeight for unmined transactions.
	UnminedSince FieldName = "unminedSince"
	// LoserSince is the height of the claim of a conflict loser's removal (Aerospike, at
	// utxostore_laneMigration lanes). Its presence on a rolling-back record says the claim is a
	// loser's.
	LoserSince FieldName = "loserSince"
	// PreserveUntil specifies a block height until which a transaction should be preserved from deletion.
	// When set, it overrides DeleteAtHeight - the transaction won't be deleted until after this height.
	// This is used to protect parent transactions of unmined transactions from being deleted.
	PreserveUntil FieldName = "preserveUntil"
	// DeletedChildren map of child records that have been deleted
	DeletedChildren FieldName = "deletedChildren"
	// SpendHeights holds the block height of each output's spend, 4 little-endian bytes per output
	// in output order; zero means none was recorded
	SpendHeights FieldName = "spendHeights"
	// LanePosition is the record's lane position (util/lane): written once at
	// create, never updated. Absent on a record created with none (the lane
	// migration off, before it existed, or a tool that opens its own store), and
	// on utxoset unreadable once the row carrying it has aged out; see
	// meta.Data.LanePosition. At shadow the daemon refuses unsupported stores.
	// On Aerospike a page record gets the master's position in the write that
	// clears its creating bin, from the create that wrote the master, so a spend
	// on it can answer it. A page holds none when it was written before pages
	// carried it, or when a retried create that found the master already stored,
	// or the mined step, cleared its creating bin.
	// Not part of utxo.MetaFields: a caller names it.
	LanePosition FieldName = "lanePos"
	// SpendingLanePositions is the slot lane-position bin: a byte string on the
	// master or page record that holds the outputs, eight little-endian bytes
	// per output in output order, beside the utxos bin, zero for an output with
	// no position. A fresh Lua or native spend that carries the spender's lane
	// position writes it in the same record write as the slot's spending data,
	// growing the bin to cover that output; the expression operate writes no bin.
	// The slot's binary spending-data layout is unchanged.
	// It has the spendHeights bin's shape. See stores/utxo/aerospike/lane_bins.go.
	SpendingLanePositions FieldName = "spendLanePos"
	// ParentLanePositions is the child's copy of its parents' lane positions: a
	// list on the master record, one signed 64-bit lane position per distinct
	// parent in TxInpoints parent order. A create with lane positions on writes
	// it when the list it is given is not empty, every entry is a valid position
	// and it holds at most maxParentLanePositions (about 116,500); a longer list
	// is left off and its parents count as not carried. The store does not check
	// the list's length against the parent count: the caller builds one position
	// per distinct parent.
	ParentLanePositions FieldName = "parentLanePos"
	// SlotMovesOwed is the slot moves a transaction's record still owes its parents: a list on
	// the master record of the input indexes whose parent slot named the transaction at another
	// validator's lane position when its create was written (utxo.AdoptedLanePosition). Only a
	// create that adopted or found such a slot writes it, in the same write as the record, so a
	// record without a race has no such bin. Whoever moves a listed slot to the record's own
	// position removes its index, and the bin goes with the last one (utxo.SlotLaneRewriter).
	SlotMovesOwed FieldName = "slotMovesOwed"
)

// String returns the string representation of the FieldName.
// This method implements the Stringer interface, allowing FieldName
// to be used in contexts requiring a string.
func (f FieldName) String() string {
	return string(f)
}

// FieldNamesToStrings converts a slice of FieldName to a slice of strings.
// This is useful when interacting with APIs that require string identifiers
// instead of the typed FieldName values.
//
// Parameters:
//   - fieldNames: Slice of FieldName values to convert
//
// Returns:
//   - Slice of strings containing the string representation of each FieldName
func FieldNamesToStrings(fieldNames []FieldName) []string {
	fieldStrings := make([]string, len(fieldNames))
	for i, fieldName := range fieldNames {
		fieldStrings[i] = string(fieldName)
	}

	return fieldStrings
}
