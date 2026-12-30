// Package utxo provides UTXO (Unspent Transaction Output) management for the BSV Blockchain Teranode implementation.
//
// The package implements a UTXO store interface that handles:
//   - UTXO creation, retrieval, and deletion
//   - Transaction spending and unspending operations
//   - UTXO freezing for alert system functionality
//   - Transaction metadata management
//   - Block height and median time tracking
//
// # UTXO States
//
// UTXOs can exist in several states:
//   - OK: The UTXO is valid and spendable
//   - SPENT: The UTXO has been spent in a transaction
//   - LOCKED: The UTXO is temporarily locked (e.g., coinbase maturity)
//   - FROZEN: The UTXO has been frozen by the alert system
//
// # Usage Example
//
//	store := // initialize your UTXO store implementation
//
//	// Spend the transaction's inputs and create its outputs in one operation
//	metadata, spends, err := store.SpendAndCreate(ctx, transaction, blockHeight)
//
//	// Only create the transaction's outputs (e.g. coinbase, no inputs to spend)
//	metadata, _, err = store.SpendAndCreate(ctx, coinbaseTx, blockHeight, WithCreateOnly())
//
//	// Only spend the transaction's inputs
//	_, spends, err = store.SpendAndCreate(ctx, transaction, blockHeight, WithSpendOnly())
package utxo

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"sort"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/pruner"
	"github.com/bsv-blockchain/teranode/stores/utxo/spend"
)

// ReAssignedUtxoSpendableAfterBlocks is the number of blocks that must pass
// before a reassigned UTXO becomes spendable.
const ReAssignedUtxoSpendableAfterBlocks = 1_000

// ReassignedSpendableBlocks resolves the reassigned-UTXO hold a store should
// apply: the utxostore_reassignedUtxoSpendableAfterBlocks setting when it is
// set, otherwise the constant. One function so every store resolves it the
// same way - the setting once worked on the SQLite store and was silently
// ignored on Aerospike, inverting which deployments the knob actually reached.
func ReassignedSpendableBlocks(tSettings *settings.Settings) uint32 {
	if tSettings != nil && tSettings.UtxoStore.ReAssignedUtxoSpendableAfterBlocks > 0 {
		return tSettings.UtxoStore.ReAssignedUtxoSpendableAfterBlocks
	}

	return ReAssignedUtxoSpendableAfterBlocks
}

// BlockState is the pair of chain-tip values validation reads together: the
// block height and the median block time. GetBlockState returns it in a single
// atomic load, so the two fields can never be torn mid-read the way separate
// reads of two atomics could be; how consistent the pair is with one chain tip
// is down to the writer (see SetBlockState).
type BlockState struct {
	Height     uint32 // Current block height
	MedianTime uint32 // Median time of recent blocks
}

// ConflictIntentKind identifies the direction of a conflict-resolution
// operation recorded in the write-ahead log.
type ConflictIntentKind string

const (
	// ConflictIntentForward records a ProcessConflicting invocation.
	ConflictIntentForward ConflictIntentKind = "forward"

	// ConflictIntentReverse records a ReverseProcessConflicting invocation.
	ConflictIntentReverse ConflictIntentKind = "reverse"
)

// ConflictIntent is a write-ahead-log record describing one in-flight
// conflict-resolution operation (ProcessConflicting or
// ReverseProcessConflicting). It is persisted durably BEFORE the operation's
// first state mutation and removed once the operation's terminal step
// completes, so a process kill between any two steps can be detected and the
// operation replayed on restart. See ProcessConflicting / ReverseProcessConflicting.
type ConflictIntent struct {
	// Recovery is the versioned before-image and progress of a forward operation.
	// BeginConflictIntent stores it. PendingConflictIntents leaves it nil; use
	// LoadConflictRecovery to read it.
	Recovery *ConflictRecovery `json:"recovery,omitempty"`

	// Kind is the operation direction: forward = ProcessConflicting,
	// reverse = ReverseProcessConflicting.
	Kind ConflictIntentKind

	// BlockHeight is the block height the operation was invoked with.
	BlockHeight uint32

	// BlockHash is the hash of the block whose movement triggered the operation
	// — the moved-forward block for a forward intent, the moved-back block for a
	// reverse intent. Startup replay gates on this block's chain membership so a
	// stale intent (whose block was reorged out from under it) is discarded rather
	// than blindly re-applied, which would undo a later, valid reorg.
	BlockHash chainhash.Hash

	// TxHashes is the operation's input hash slice — conflictingTxHashes for
	// forward, demotedTxHashes for reverse.
	TxHashes []chainhash.Hash

	// StartedAt is the unix-nanosecond timestamp the intent was recorded.
	StartedAt int64

	// ID is the key the record is stored under. PendingConflictIntents sets it, so a record
	// written by an older build, under the key formula of that build, is still addressed by its
	// own key. A zero ID means the key is derived from the other fields.
	ID chainhash.Hash
}

// IntentID derives a deterministic identifier for the intent. A forward intent is keyed by its
// block alone (ForwardConflictIntentID): its checklist holds the winners, so a retry with a subset of
// them, or a caller that filters them differently, finds the same record. A reverse intent is keyed
// by its kind, block hash, block height and the (sorted) set of tx hashes. Two invocations with the
// same key yield the same id, which makes BeginConflictIntent idempotent across a crash-retry of the
// same operation and lets startup replay deduplicate naturally.
func (ci ConflictIntent) IntentID() chainhash.Hash {
	if ci.ID != (chainhash.Hash{}) {
		return ci.ID
	}

	if ci.Kind == ConflictIntentForward {
		return ForwardConflictIntentID(ci.BlockHash)
	}

	return LegacyConflictIntentID(ci.Kind, ci.BlockHash, ci.BlockHeight, ci.TxHashes)
}

// LegacyConflictIntentID is the key formula of older builds for every intent, and of this build for
// a reverse intent: a hash of the kind, block hash, block height and the sorted tx hashes. A forward
// record that an older build wrote is stored under this key.
func LegacyConflictIntentID(kind ConflictIntentKind, blockHash chainhash.Hash, blockHeight uint32, txHashes []chainhash.Hash) chainhash.Hash {
	sorted := make([]chainhash.Hash, len(txHashes))
	copy(sorted, txHashes)
	sort.Slice(sorted, func(i, j int) bool {
		return bytes.Compare(sorted[i][:], sorted[j][:]) < 0
	})

	buf := make([]byte, 0, len(kind)+chainhash.HashSize+4+len(sorted)*chainhash.HashSize)
	buf = append(buf, []byte(kind)...)
	buf = append(buf, blockHash[:]...)

	var heightBytes [4]byte
	binary.BigEndian.PutUint32(heightBytes[:], blockHeight)
	buf = append(buf, heightBytes[:]...)

	for i := range sorted {
		buf = append(buf, sorted[i][:]...)
	}

	return chainhash.HashH(buf)
}

// ForwardConflictIntentID is the ID of the forward intent of a block. Callers that acknowledge or
// retire a block's intent compute it, so they need no scan of the WAL.
func ForwardConflictIntentID(blockHash chainhash.Hash) chainhash.Hash {
	buf := make([]byte, 0, len(ConflictIntentForward)+chainhash.HashSize)
	buf = append(buf, []byte(ConflictIntentForward)...)
	buf = append(buf, blockHash[:]...)

	return chainhash.HashH(buf)
}

// Spend represents a UTXO spending operation, containing both the UTXO being spent
// and the transaction that spends it.
type Spend struct {
	// TxID is the transaction ID that created this UTXO
	TxID *chainhash.Hash `json:"txId"`

	// ParentLanePosition is the lane position (util/lane) of TxID's own record as the spend found
	// it, 0 when the spend reported none: lane positions off, a route or server that does not
	// report it, a record without a position, or an output on an Aerospike page record that holds
	// none (see fields.LanePosition). A store fills it only at utxostore_laneMigration
	// shadow, for a spend that carried the spender's lane position, or on any spend of a route that
	// reads it at shadow.
	ParentLanePosition uint64 `json:"parentLanePosition,omitempty"`

	// SlotLanePosition is the spender position the parent output's slot holds; see SlotLaneHeld.
	SlotLanePosition uint64 `json:"-"`

	// ParentHasNoLanePosition is true when the spend asked for TxID's lane position and its record
	// answered that it holds none, as against a route, server or page that could not say. Only
	// Aerospike sets it.
	ParentHasNoLanePosition bool `json:"-"`

	// SlotLaneHeld is true when a spend that carried the spender's lane position found the output
	// already spent by the same spender, wrote nothing, and its store reported what the slot holds:
	// SlotLanePosition, 0 for none. A fresh spend writes the position it carried, so it reports
	// nothing. Only Aerospike sets it. SequentialSpendAndCreate reads it so two validators of one
	// transaction converge on one position (AdoptedLanePosition).
	SlotLaneHeld bool `json:"-"`

	// Written is true when this call's own write recorded the spend. It is false for a match of an
	// earlier spend of the same spender, and where the store does not say. Only Aerospike sets it.
	Written bool `json:"-"`

	// Vout is the output index in the creating transaction
	Vout uint32 `json:"vout"`

	// UTXOHash is the unique identifier of this UTXO
	UTXOHash *chainhash.Hash `json:"utxoHash"`

	// SpendingData contains information about the transaction that spends this UTXO
	// This will be nil if the UTXO is unspent
	SpendingData *spend.SpendingData `json:"spendingData,omitempty"`

	// OutpointOnly marks a spend built by GetSpendsOutpointOnly, whose UTXOHash is the zero hash
	// and not the output's. A store that checks the hash skips the check for this spend and for
	// its unspend (the Aerospike store does), instead of comparing the zero hash.
	OutpointOnly bool `json:"outpointOnly,omitempty"`

	// ConflictingTxID is the transaction ID that conflicts with this UTXO
	ConflictingTxID *chainhash.Hash `json:"conflictingTxId,omitempty"`

	// error is the error that occurred during the spend operation
	Err error `json:"err,omitempty"`
}

// Clone creates a deep copy of the Spend struct.
// Returns nil if the receiver is nil.
func (s *Spend) Clone() *Spend {
	if s == nil {
		return nil
	}

	clone := &Spend{
		Vout:               s.Vout,
		Err:                s.Err,
		ParentLanePosition: s.ParentLanePosition,
		OutpointOnly:       s.OutpointOnly,

		ParentHasNoLanePosition: s.ParentHasNoLanePosition,
		SlotLanePosition:        s.SlotLanePosition,
		SlotLaneHeld:            s.SlotLaneHeld,
		Written:                 s.Written,
	}

	if s.TxID != nil {
		clone.TxID = &chainhash.Hash{}
		*clone.TxID = *s.TxID
	}

	if s.UTXOHash != nil {
		clone.UTXOHash = &chainhash.Hash{}
		*clone.UTXOHash = *s.UTXOHash
	}

	if s.SpendingData != nil {
		clone.SpendingData = s.SpendingData.Clone()
	}

	if s.ConflictingTxID != nil {
		clone.ConflictingTxID = &chainhash.Hash{}
		*clone.ConflictingTxID = *s.ConflictingTxID
	}

	return clone
}

// IgnoreFlags controls which UTXO states should be ignored during spend operations.
type IgnoreFlags struct {
	IgnoreConflicting bool
	IgnoreLocked      bool
	// SkipUTXOHashCheck disables the per-input utxo-hash integrity comparison during Spend.
	// Set ONLY on the gated below-checkpoint outpoint-only path (spec §3.2 Seam 1). Default
	// false — above-checkpoint and steady-state spends always enforce the hash.
	SkipUTXOHashCheck bool
	// RequireParentOutputs makes a spend whose parent output is not found fail, even when the
	// spending transaction already has a record. Without it the store reads that record as
	// proof the spends were made in an earlier attempt and the parent has since been pruned
	// ("already blessed"), which holds only when records are created after their spends. Set
	// ONLY by DefaultSpendAndCreateMulti's second-wave spends for a WithBelowCheckpoint list,
	// whose records the first wave created before any of those spends, so the record proves
	// nothing. Its first-wave combined calls spend before they create and leave it unset.
	// The fresh create-first spend sets it too: the record it would find is its own tentative
	// one, so it proves nothing. A create-first roll-forward re-spend leaves it unset: that
	// record exists by design, and a parent is pruned only once every output is spent.
	RequireParentOutputs bool
}

// ConflictingChildRemoval identifies one (parent, child) pair that should be
// scrubbed from the parent's conflictingChildren list.
// Used with utxo.Store.RemoveFromConflictingChildren.
type ConflictingChildRemoval struct {
	ParentHash *chainhash.Hash
	ChildHash  *chainhash.Hash
}

// BlockIDsRemoval identifies the set of block IDs to strip from one
// transaction's blockIDs membership.
// Used with utxo.Store.RemoveBlockIDs.
type BlockIDsRemoval struct {
	TxHash   *chainhash.Hash
	BlockIDs []uint32
}

var (
	// MetaFields defines the standard set of metadata fields that can be queried.
	MetaFields = []fields.FieldName{fields.LockTime, fields.Fee, fields.SizeInBytes, fields.TxInpoints, fields.BlockIDs, fields.IsCoinbase, fields.Conflicting, fields.Locked, fields.Creating, fields.RollingBack, fields.Attempt}
	// MetaFieldsWithTx defines the set of metadata fields including the transaction data.
	MetaFieldsWithTx = append(MetaFields, fields.Tx)
)

// UnresolvedMetaData represents a transaction's metadata that needs to be resolved.
// It is used by the BatchDecorate function to efficiently fetch metadata for multiple transactions.
// It is struct that holds the hash of a tx and the index in the original list
// of hashes that was passed to the MetaBatchDecorate function. It also holds the optional fields
// that should be fetched and the error that was returned when fetching the data.
type UnresolvedMetaData struct {
	// Hash is the transaction hash
	Hash chainhash.Hash
	// Idx is the index in the original list of hashes passed to BatchDecorate
	Idx int
	// Data holds the fetched metadata, nil until fetched
	Data *meta.Data
	// Fields specifies which metadata fields should be fetched
	Fields []fields.FieldName
	// Err holds any error encountered while fetching the metadata
	Err error
}

// CreatingTx is a transaction QueryCreatingTxsInRange found still in the "creating" state, with the
// unminedSince height its record carries.
type CreatingTx struct {
	Hash         chainhash.Hash
	UnminedSince uint32
}

// CreateOption is a function type that modifies CreateOptions.
// It follows the functional options pattern for configuring UTXO creation.
type CreateOption func(*CreateOptions)

// CreateOptions holds optional parameters for UTXO creation.
type CreateOptions struct {
	MinedBlockInfos    []MinedBlockInfo
	TxID               *chainhash.Hash
	TxIDs              []chainhash.Hash // SpendAndCreateMulti only: one txid per transaction of the list
	SubtreeIdxs        []int            // SpendAndCreateMulti only: one subtree index per transaction of the list
	IsCoinbase         *bool
	BelowCheckpoint    bool // SpendAndCreateMulti only: the list is from a block the caller already knows is valid
	CheckpointProven   bool // per transaction: block validation's checkpoint quick path created it; see WithCheckpointProven
	Frozen             bool
	Conflicting        bool
	Locked             bool
	Creating           bool
	SkipExtendedInputs bool

	// SpendAndCreate-specific options.
	CreateOnly bool // skip the spend phase
	SpendOnly  bool // skip the create phase
	// CompleteCreating makes a spend-only call complete the tentative record of a create-first
	// attempt when it finds one at the txid: its spend then runs as the roll-forward of that record.
	// See withCompleteCreating.
	CompleteCreating bool
	// ProposedLanePosition marks LanePosition as a proposal the caller took, as a below-checkpoint
	// list takes its positions in bulk: like a position the store takes itself, it gives way to
	// the first input's slot position when another validator of the same transaction spent first
	// (AdoptedLanePosition). Without it a named position is pinned.
	ProposedLanePosition bool
	IgnoreFlags          IgnoreFlags // spend-phase flags (ignored with CreateOnly)

	// Caller names the service the create is made for. It only labels a burned lane position;
	// see WithCaller. It sits after the bools so this struct does not grow.
	Caller Caller

	// LanePosition is a lane position (util/lane) the caller names for this one record, which
	// takes the place of the one the store's source would give it. It is 8 bytes of what was
	// padding, so this struct, which every create allocates, stays the size it was: the bools above
	// are grouped for that reason, and TestCreateOptionsSize holds it.
	LanePosition uint64

	// ParentLanePositions is the lane position of each distinct parent of the record, in the
	// order of its TxInpoints parents. The validator names it at utxostore_laneMigration shadow
	// from the parent reads it already makes, with one entry per distinct parent and 0 for a
	// parent with no position. nil means the caller read no parent positions: lane positions off,
	// or a path that reads no parents. Utxoset writes the list beside the inpoints when it holds
	// one valid position per distinct parent and the row stores inpoints. Aerospike writes its
	// parentLanePos bin when every entry is valid, without checking the length against the parent
	// count, and leaves a list too long for the record off. The SQL column is installed and not
	// written in this build. A store never reads a parent to fill it.
	ParentLanePositions []uint64

	// SlotMovesOwed is the input indexes whose parent slot names this record's transaction at a
	// lane position other than the one the create carries, which the create records on the record
	// (fields.SlotMovesOwed) so a later validation of the transaction or the pruner can move them
	// if the caller dies first. SequentialSpendAndCreate sets it only after a race; nil otherwise.
	// A pointer, so this struct stays in its size class (TestCreateOptionsSize). Only
	// Aerospike writes it; a list ignores it.
	SlotMovesOwed *[]uint32

	// CreatedAfter is the latest createdAt, in Unix milliseconds, of the record's parents, which the
	// validator reads with them. Aerospike and utxoset stamp the record's createdAt after it, so a
	// child sorts after its parents on the unmined reload even when the parent was stamped by a host
	// whose clock is ahead of this one. SQL and pebble ignore it: one clock stamps every row. Only
	// the validator's single-transaction creates set it; SpendAndCreateMulti (block-path) creates
	// and reorg restores carry no floor. Zero sets no floor.
	CreatedAfter int64
}

// WithMinedBlockInfo returns a CreateOption that sets the block IDs for a UTXO.
// Multiple block IDs can be specified in case of a transaction that appears in multiple blocks.
func WithMinedBlockInfo(minedBlockInfos ...MinedBlockInfo) CreateOption {
	return func(o *CreateOptions) {
		if o.MinedBlockInfos == nil {
			o.MinedBlockInfos = make([]MinedBlockInfo, 0)
		}

		o.MinedBlockInfos = append(o.MinedBlockInfos, minedBlockInfos...)
	}
}

// WithTXID returns a CreateOption that sets a custom transaction ID for a UTXO.
func WithTXID(txID *chainhash.Hash) CreateOption {
	return func(o *CreateOptions) {
		o.TxID = txID
	}
}

// WithSubtreeIdxs supplies the subtree index of each transaction of a SpendAndCreateMulti list,
// in the same order, so a list that spans several subtrees of one block records each
// transaction where it is. Each index replaces SubtreeIdx on the list's mined-block info for that
// transaction only. It needs WithMinedBlockInfo and has no effect on SpendAndCreate.
func WithSubtreeIdxs(idxs []int) CreateOption {
	return func(o *CreateOptions) {
		o.SubtreeIdxs = idxs
	}
}

// WithBelowCheckpoint tells SpendAndCreateMulti that the list comes from a block at or below a
// checkpoint the caller trusts, so the block is already known valid and the list may be written in
// any order. DefaultSpendAndCreateMulti then writes it in two waves instead of one dependency
// level at a time: a first wave that creates every record, spending in the same call the inputs
// of each transaction with no parent in the list, and a second that spends the rest. A chain of
// N transactions costs two rounds of store calls rather than N. A store that nets the list may ignore it. Never
// set it above the checkpoint: there a transaction's inputs must be spent before its outputs
// exist, or a transaction that fails its spends leaves outputs behind. It has no effect on
// SpendAndCreate.
func WithBelowCheckpoint() CreateOption {
	return func(o *CreateOptions) {
		o.BelowCheckpoint = true
	}
}

// WithCheckpointProven tells the store that block validation's quick path supplied the mined-block
// information. Quick validation runs only for a block whose header run reaches a pinned checkpoint
// hash, so the block is on the chain the hardcoded checkpoints pin. Unlike WithBelowCheckpoint it is
// kept per transaction, on SpendAndCreate and on every transaction of a SpendAndCreateMulti list.
// Only at or below the highest hardcoded checkpoint, and never while a catch-up checkpoint is
// configured, the aerospike store then skips an inline transaction's body
// (utxostore_skipTxBodyBelowCheckpoint) and trims a large transaction's external file to its
// spendable outputs (utxostore_trimExternalBelowCheckpoint).
func WithCheckpointProven() CreateOption {
	return func(o *CreateOptions) {
		o.CheckpointProven = true
	}
}

// ItemOptions returns the options transaction i of a SpendAndCreateMulti list is written with: a
// copy carrying its own subtree index on the mined-block info, with the list-only fields, which
// describe the whole list, cleared.
func (o *CreateOptions) ItemOptions(i int) *CreateOptions {
	c := *o
	c.TxIDs = nil
	c.SubtreeIdxs = nil
	c.BelowCheckpoint = false
	c.ParentLanePositions = nil
	c.SlotMovesOwed = nil
	if o.SubtreeIdxs != nil && i < len(o.SubtreeIdxs) && len(o.MinedBlockInfos) > 0 {
		c.MinedBlockInfos = make([]MinedBlockInfo, len(o.MinedBlockInfos))
		copy(c.MinedBlockInfos, o.MinedBlockInfos)

		for k := range c.MinedBlockInfos {
			c.MinedBlockInfos[k].SubtreeIdx = o.SubtreeIdxs[i]
		}
	}

	return &c
}

// withRequireParentOutputs sets IgnoreFlags.RequireParentOutputs, for the spend wave of a
// list written create-then-spend.
func withRequireParentOutputs() CreateOption {
	return func(o *CreateOptions) {
		o.IgnoreFlags.RequireParentOutputs = true
	}
}

// withCompleteCreating sets CompleteCreating, for the spend wave of a list written
// create-then-spend, on a transaction whose create found a record at its txid. That record can be
// the tentative one of a create-first attempt, which a spend alone does not finish.
func withCompleteCreating() CreateOption {
	return func(o *CreateOptions) {
		o.CompleteCreating = true
	}
}

// The boolean CreateOptions below return one of two package-level closures
// rather than closing over their argument. A closure that captures anything is
// heap-allocated the moment it escapes, and these escape on every call: they go
// straight into SpendAndCreate's variadic list, which the quick-validation write
// path built once per TRANSACTION when this was measured.
//
// That is one allocation per option per transaction, and on a node whose heap
// sits at GOMEMLIMIT an allocation is not cheap. A CPU profile taken on Hetzner
// mainnet while block 760431 was applied charged 14.77 core-seconds to
// runtime.newobject underneath WithIgnoreLocked alone, inside a 25-second
// window, because each allocation first pays off sweep debt through
// runtime.deductSweepCredit before it is allowed to proceed.
//
// A closure that captures nothing is a static function value, so these cost
// nothing at all. TestCreateOptionsDoNotAllocate holds them to that.
var (
	optFrozenTrue  CreateOption = func(o *CreateOptions) { o.Frozen = true }
	optFrozenFalse CreateOption = func(o *CreateOptions) { o.Frozen = false }

	optConflictingTrue  CreateOption = func(o *CreateOptions) { o.Conflicting = true }
	optConflictingFalse CreateOption = func(o *CreateOptions) { o.Conflicting = false }

	optLockedTrue  CreateOption = func(o *CreateOptions) { o.Locked = true }
	optLockedFalse CreateOption = func(o *CreateOptions) { o.Locked = false }

	optSkipExtendedInputsTrue  CreateOption = func(o *CreateOptions) { o.SkipExtendedInputs = true }
	optSkipExtendedInputsFalse CreateOption = func(o *CreateOptions) { o.SkipExtendedInputs = false }

	optIgnoreConflictingTrue  CreateOption = func(o *CreateOptions) { o.IgnoreFlags.IgnoreConflicting = true }
	optIgnoreConflictingFalse CreateOption = func(o *CreateOptions) { o.IgnoreFlags.IgnoreConflicting = false }

	optIgnoreLockedTrue  CreateOption = func(o *CreateOptions) { o.IgnoreFlags.IgnoreLocked = true }
	optIgnoreLockedFalse CreateOption = func(o *CreateOptions) { o.IgnoreFlags.IgnoreLocked = false }

	optSkipUTXOHashCheckTrue  CreateOption = func(o *CreateOptions) { o.IgnoreFlags.SkipUTXOHashCheck = true }
	optSkipUTXOHashCheckFalse CreateOption = func(o *CreateOptions) { o.IgnoreFlags.SkipUTXOHashCheck = false }
)

// WithTXIDs supplies the txids of a SpendAndCreateMulti list, in the same order,
// so the store does not rehash each transaction. It is the list form of WithTXID
// and has no effect on SpendAndCreate.
func WithTXIDs(txIDs []chainhash.Hash) CreateOption {
	return func(o *CreateOptions) {
		o.TxIDs = txIDs
	}
}

// WithLanePosition names the lane position (util/lane) of the record SpendAndCreate creates, in
// place of the next one from the store's source. A list refuses it, because it describes one record.
func WithLanePosition(position uint64) CreateOption {
	return func(o *CreateOptions) {
		o.LanePosition = position
	}
}

// WithProposedLanePosition names position as WithLanePosition does, as a proposal the caller took
// for the record: see CreateOptions.ProposedLanePosition.
func WithProposedLanePosition(position uint64) CreateOption {
	return func(o *CreateOptions) {
		o.LanePosition = position
		o.ProposedLanePosition = true
	}
}

// WithParentLanePositions names the lane positions of the record's distinct parents, in
// TxInpoints parent order; see CreateOptions.ParentLanePositions. A list ignores it, because it
// describes one record.
func WithParentLanePositions(positions []uint64) CreateOption {
	return func(o *CreateOptions) {
		o.ParentLanePositions = positions
	}
}

// CreatedAtAfter is the createdAt a record is written with: now, or one millisecond after after,
// the latest createdAt of its parents (CreateOptions.CreatedAfter), when now has not passed it.
// Every store that honours the option stamps through it, so they cannot drift apart.
func CreatedAtAfter(now, after int64) int64 {
	if now <= after && after < math.MaxInt64 {
		return after + 1
	}

	return now
}

// WithCreatedAfter names the latest createdAt of the record's parents; see CreateOptions.CreatedAfter.
func WithCreatedAfter(ms int64) CreateOption {
	return func(o *CreateOptions) {
		o.CreatedAfter = ms
	}
}

// WithSlotMovesOwed names the input indexes whose slot moves the create records as owed; see
// CreateOptions.SlotMovesOwed.
func WithSlotMovesOwed(inputs []uint32) CreateOption {
	return func(o *CreateOptions) {
		o.SlotMovesOwed = &inputs
	}
}

// WithSetCoinbase returns a CreateOption that marks a UTXO as coming from a coinbase transaction.
func WithSetCoinbase(b bool) CreateOption {
	return func(o *CreateOptions) {
		o.IsCoinbase = &b
	}
}

// WithFrozen returns a CreateOption that marks a UTXO as frozen.
func WithFrozen(b bool) CreateOption {
	if b {
		return optFrozenTrue
	}

	return optFrozenFalse
}

// WithConflicting marks a transaction as conflicting with another transaction.
func WithConflicting(b bool) CreateOption {
	if b {
		return optConflictingTrue
	}

	return optConflictingFalse
}

// WithLocked sets the transactions as locked and not spendable on creation
func WithLocked(b bool) CreateOption {
	if b {
		return optLockedTrue
	}

	return optLockedFalse
}

// WithCreating creates the transaction in the tentative "creating" state: the
// record exists (Get/GetMeta return it with meta.Data.Creating=true) but every
// spend of its outputs is rejected with ErrTxCreating until FinalizeTransaction
// clears the flag. Used by the create-first ordering inside SpendAndCreate
// (create → spend inputs → finalize).
func WithCreating(b bool) CreateOption {
	return func(o *CreateOptions) {
		o.Creating = b
	}
}

// WithSkipExtendedInputs marks a create as minimal: compute meta with fee=0 (no GetFees) and
// persist per-input parent script/satoshis as empty/zero, while ALWAYS retaining the per-input
// outpoint and every output. Set ONLY on the gated below-checkpoint path (spec §3.2 Seam 3, §3.3).
func WithSkipExtendedInputs(b bool) CreateOption {
	if b {
		return optSkipExtendedInputsTrue
	}

	return optSkipExtendedInputsFalse
}

// WithIgnoreConflicting makes the spend phase of SpendAndCreate ignore the
// conflicting flag on the UTXOs being spent.
func WithIgnoreConflicting(b bool) CreateOption {
	if b {
		return optIgnoreConflictingTrue
	}

	return optIgnoreConflictingFalse
}

// WithIgnoreLocked makes the spend phase of SpendAndCreate ignore the locked
// flag on the UTXOs being spent.
func WithIgnoreLocked(b bool) CreateOption {
	if b {
		return optIgnoreLockedTrue
	}

	return optIgnoreLockedFalse
}

// WithSkipUTXOHashCheck disables the per-input utxo-hash integrity comparison in
// the spend phase of SpendAndCreate. Set ONLY on the gated below-checkpoint
// outpoint-only path (see IgnoreFlags.SkipUTXOHashCheck). A store that does not
// implement the outpoint-only fast path ignores it (see SupportsOutpointOnlySpend).
func WithSkipUTXOHashCheck(b bool) CreateOption {
	if b {
		return optSkipUTXOHashCheckTrue
	}

	return optSkipUTXOHashCheckFalse
}

// WithCreateOnly makes SpendAndCreate skip the spend phase: only the
// transaction's outputs and metadata are stored (coinbase, seeding, and batch
// flows whose inputs are spent elsewhere).
func WithCreateOnly() CreateOption {
	return func(o *CreateOptions) {
		o.CreateOnly = true
	}
}

// WithSpendOnly makes SpendAndCreate skip the create phase: only the
// transaction's inputs are spent (reorg/conflict helpers and batch flows whose
// outputs are created elsewhere).
func WithSpendOnly() CreateOption {
	return func(o *CreateOptions) {
		o.SpendOnly = true
	}
}

// Outpoint names one output of one transaction.
type Outpoint struct {
	TxID chainhash.Hash
	Vout uint32
}

// ParentOutputStatus says what ParentOutputsForValidation found for one outpoint.
type ParentOutputStatus uint8

const (
	// ParentOutputUnknown is the zero value and never a valid answer: a slot left
	// at it must carry an Err.
	ParentOutputUnknown ParentOutputStatus = iota
	// ParentOutputMined means Satoshis, LockingScript and Height are set.
	ParentOutputMined
	// ParentOutputNotMined means Satoshis and LockingScript are set, and the store
	// has no block recorded for the parent at all. Height is not set.
	ParentOutputNotMined
	// ParentOutputTxNotFound means the store looked and holds no such transaction.
	// It is never used for a transient fault; those come back as Err.
	ParentOutputTxNotFound
	// ParentOutputNoSuchIndex means the store holds the parent and its output list
	// proves there is no spendable output at Vout. Callers treat it as an invalid
	// spend.
	ParentOutputNoSuchIndex
)

// ParentOutput is ParentOutputsForValidation's answer for one outpoint.
type ParentOutput struct {
	Status        ParentOutputStatus
	Satoshis      uint64
	LockingScript *bscript.Script
	// Height is the creation height, valid only when Status is ParentOutputMined.
	Height uint32
	// LanePosition is the parent transaction's own lane position (util/lane), read in the same
	// call. Zero means the store did not read it or holds none, as for a parent created before
	// lane positions were on.
	LanePosition uint64
	// IsCoinbase is whether the parent is a coinbase, read in the same call, for the lanes shadow
	// only. The stores that give positions fill it: utxoset and Aerospike with lane positions on,
	// SQL always. It is false otherwise, so it must not decide anything such as coinbase maturity.
	IsCoinbase bool
	// Unmined is whether the parent still carries its unmined marker: no block on the longest chain
	// has mined it, though a fork block may have. utxoset and Aerospike fill it with lane positions
	// on; it is false otherwise.
	Unmined bool
	// CreatedAt is the parent's createdAt in Unix milliseconds, read in the same call. Zero means the
	// store did not read it.
	CreatedAt int64
	// Err is set when this outpoint could not be answered; Status is then Unknown.
	Err error
}

// ParentOutputOptions holds the options of ParentOutputsForValidation. It has no
// fields yet; the parameter naming the chain being validated will arrive here.
type ParentOutputOptions struct{}

// ParentOutputOption configures a ParentOutputsForValidation call.
type ParentOutputOption func(*ParentOutputOptions)

type MinedBlockInfo struct {
	BlockID        uint32
	BlockHeight    uint32
	SubtreeIdx     int
	OnLongestChain bool
	UnsetMined     bool // if true, the mined info will be removed from the tx
	// LanePositions, set only at utxostore_laneMigration shadow and never with UnsetMined, asks the
	// store to report each record's own lane position from the mined write's reply into it, for
	// block validation's lanes membership check. Nil asks nothing: the write and its reply are as
	// before. The SQL store ignores it.
	LanePositions *MinedLanePositions
}

// Store defines the interface for UTXO management operations.
// Implementations must be thread-safe as they will be accessed concurrently.
type Store interface {
	// Health checks the health status of the UTXO store.
	// If checkLiveness is true, it performs additional liveness checks.
	// Returns status code, status message and any error encountered.
	Health(ctx context.Context, checkLiveness bool) (int, string, error)

	// SupportsOutpointOnlySpend reports whether this store correctly honours the
	// below-checkpoint outpoint-only fast path — i.e. whether it acts on the
	// CreateOptions.SkipExtendedInputs and IgnoreFlags.SkipUTXOHashCheck flags rather
	// than silently ignoring them. Callers that intend to skip decorate (and hence
	// hand un-decorated inputs to Create/Spend) MUST consult this first: a store that
	// returns false would still try to derive the UTXO hash from absent parent data
	// and hard-error on every transaction. The SQL and Aerospike stores return true;
	// stores without fast-path support return false. Decorators delegate to the
	// wrapped store. It is fixed per store type, because the fee skip of a
	// checkpoint-proven block reads it to know the store may hold the fee-0 records the
	// fast path writes. Whether the node may spend by outpoint now is
	// OutpointOnlySpendReady, which a store whose server must prove the skip refines.
	SupportsOutpointOnlySpend() bool

	// SupportsCreateFirst reports whether this store implements the tentative-create
	// contract: SpendAndCreate's create phase honours CreateOptions.Creating (spends of
	// the tx's outputs are rejected with ErrTxCreating while set), FinalizeTransaction
	// clears the state, and QueryStaleCreatingTxs finds abandoned tentative records.
	// SpendAndCreate only uses the create-first ordering when this returns true; stores
	// that ignore CreateOptions.Creating MUST return false.
	SupportsCreateFirst() bool

	// FinalizeTransaction clears the tentative "creating" state set by the create-first
	// phase of SpendAndCreate, making the transaction's outputs spendable. It takes the
	// full tx so multi-record stores can derive the record count without a read.
	// attempt is the token of the attempt the caller created or read: the clear touches only
	// a record that carries that token, so a finalize left over from an earlier attempt of the
	// same txid cannot clear a later attempt's state. A record that is absent, rolling back or
	// owned by another attempt is refused with ErrTxNotFound. It returns nil only to the
	// caller whose write cleared the state, and that caller owns the hand-off of the
	// transaction and any unwind of it. lease says who the caller is: the spend lease it holds
	// on the attempt, which is the attempt token for the call that created the record and the
	// lease of TakeSpendLease for a roll-forward, or nil for a caller with none. The store
	// records it with the write, so a call that finds the record final is told exactly whose
	// write did it: nil when an earlier send of the same caller did, and an ErrTxExists for
	// which IsAlreadyFinal is true when another actor did. A finalize can therefore be repeated
	// after an error, and exactly one caller of an attempt gets nil. The write removes the
	// lease of its caller and leaves the leases of other spenders. Stores without create-first
	// support return nil.
	FinalizeTransaction(ctx context.Context, tx *bt.Tx, attempt, lease []byte) error

	// QueryStaleCreatingTxs returns the hashes of transactions still in the "creating"
	// state whose unminedSince height is strictly below unminedSinceBefore. Used by the
	// pruner sweeper to roll forward abandoned tentative creates. When limit > 0 the
	// result holds at most that many hashes (the caller sweeps any remainder next pass)
	// and the query stops once it has them; with fewer matches the store may still read
	// every record in the range. limit <= 0 means unbounded. The context stops the scan
	// at the next result it returns. Stores without create-first support return (nil, nil).
	QueryStaleCreatingTxs(ctx context.Context, unminedSinceBefore uint32, limit int) ([]chainhash.Hash, error)

	// QueryCreatingTxsInRange returns the transactions still in the "creating" state whose
	// unminedSince height is in [from, before), each with that height. It has no page limit: the
	// pruner's creating sweep at utxostore_laneMigration=lanes reads each height range once, so a
	// limit would lose what it cut. The store reads every record in the range to apply the filter. A
	// from of 0 is read as 1, and an empty range returns nothing. The context stops the scan at the
	// next result it returns. Stores without create-first support return (nil, nil).
	QueryCreatingTxsInRange(ctx context.Context, from, before uint32) ([]CreatingTx, error)

	// Close drains any in-flight batched writes (Create, Spend, Get, Unlock,
	// or any other batched operations the implementation owns) and releases
	// backing resources (connection pools, file handles, batcher workers).
	//
	// After Close returns, no further Store operations are valid.
	//
	// Unless the supplied context expires first, implementations MUST wait
	// for outstanding batched writes to complete before returning. Returning
	// before pending writes have committed risks silently losing UTXO state:
	// callers (block validation, legacy sync) will have already received
	// successful responses for those writes and will have committed the
	// parent block, but on restart the UTXOs will be missing — breaking
	// subsequent blocks that spend them.
	//
	// The context bounds the drain. If it expires before the drain completes,
	// implementations should return its error; the underlying drain and
	// resource release may continue best-effort in the background, but the
	// caller must treat a context error as "drain not confirmed complete".
	Close(ctx context.Context) error

	// Get retrieves UTXO metadata for a given transaction hash.
	// The fields parameter can be used to specify which metadata fields to retrieve.
	// If fields is empty, all fields will be retrieved.
	Get(ctx context.Context, hash *chainhash.Hash, fields ...fields.FieldName) (*meta.Data, error)

	// Delete removes a UTXO and its associated metadata from the store.
	Delete(ctx context.Context, hash *chainhash.Hash) error

	// DeleteComplete removes a transaction and every record it owns: the master
	// record, all pagination (child) records, and any external blob(s). Unlike
	// Delete — which on paginated backends removes only the master record — a
	// SUCCESSFUL DeleteComplete leaves nothing behind, so a descendant spending any
	// output gets a clean missing-parent answer rather than TX_LOCKED against a
	// surviving locked pagination record. A cascade that FAILS after the master is
	// gone can leave locked orphan pagination records, and a descendant of an output
	// that lived on one gets TX_LOCKED instead; see the backend implementation for
	// the ordering rationale and what that costs the descendant. It is idempotent:
	// an absent record, absent children and absent blobs are all treated as success.
	// On a backend whose Delete is already complete (e.g. SQL) this is equivalent to
	// Delete. A store that grants spend leases refuses the delete, with an error and the
	// record left in place, while a lease on the record is live: its holder may still spend
	// the inputs of the transaction.
	DeleteComplete(ctx context.Context, hash *chainhash.Hash) error

	// DeleteCompleteAndUnspend takes back what one submission of a transaction wrote. With created
	// true it removes the record and reverses spends, the spends that submission made. With created
	// false (the submission spent and created nothing) it removes nothing and reverses the spends
	// only while the store holds no record of the transaction, because such a record belongs to
	// another submission. A store that can delete and reverse in one database transaction does so,
	// under the lock every create of the transaction takes, and then no crash can leave one done
	// without the other. The Aerospike store claims the record, rolling back, with one conditional
	// write, reverses the spends and leaves a hold. Both refuse a record that is relied on
	// (UnwindRefused): marked by MarkBlockSeen, with a spent output, conflicting, mined or no longer
	// locked; Aerospike also keeps one with pagination records, or with more inputs than one claim
	// can free (UnwindKeptLarge). The others run
	// DeleteCompleteThenUnspend, which reads that the record is gone before it reverses, but cannot
	// exclude a create that lands between that read and the reversal. A failure is an *UnwindError
	// naming where the call stopped.
	DeleteCompleteAndUnspend(ctx context.Context, hash *chainhash.Hash, spends []*Spend, created bool) error

	// MarkBlockSeen records on each transaction that a block or announced subtree relies on it, so
	// DeleteCompleteAndUnspend refuses it. missing[i] is true when the store holds no usable record,
	// or holds one that DeleteCompleteAndUnspend would still take because this call did not mark it.
	// A store whose DeleteCompleteAndUnspend does not order itself against this call writes nothing
	// and reports nothing missing.
	MarkBlockSeen(ctx context.Context, hashes []chainhash.Hash) (missing []bool, err error)

	// FinishShedRollback continues the rollback of a shed transaction whose record carries the shed
	// token attempt (IsShedAttempt): it reverses spends, removes the files of the record and leaves a
	// hold for the txid. Each write of the record or of an input is sent once, and none starts at or
	// after the end of the claim or the deadline of ctx, or once ctx is done. A write of the record is
	// filtered on the claim the call holds. The counter and delete-at-height updates on a parent with
	// pagination records, which follow an unspend, keep their own retries and waits and are not bounded
	// by that. A failure keeps the claim. A store that never writes a shed token does nothing.
	//
	// While the rollback is open or reversed, spends given must hold a spend of every input of the
	// transaction: the inputs are recorded as free once the ones given are, and a reversed rollback
	// given any is opened again, since a submission may have spent an input since the reversal. Use
	// FinishRollBackCreating there with reversed false, which builds them from the transaction. A hold
	// may be given any of them. With none given, a reversed rollback or a hold has nothing freed.
	FinishShedRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte, spends []*Spend) (ShedRollbackStep, error)

	// BeginCreateFirstRollback claims the rollback of a record that is still creating, by
	// marking it as rolling back, so no concurrent roll-forward can finalize it. attempt is the
	// token of the attempt the caller created or read, and the claim touches only a record that
	// carries it. The claim is exclusive: it reports true only to the one caller whose write set
	// the marker, and that caller alone reverses the spends and ends the rollback. The store
	// refuses the claim while a spend lease of the attempt is live: it writes nothing and returns
	// an error for which IsSpendLeaseLive is true (MarkSpendLeaseLive), and the caller tries again
	// until the lease is released or stale. A store that can grant a lease must refuse the claim
	// this way, because the caller reverses the spends as soon as the claim succeeds. It reports
	// false, and writes nothing, when the record is absent, already finalized, owned by another
	// attempt, or already rolling back under another caller. A store with no tentative state
	// reports false. Used by the create-first rollback, which then reverses its spends and calls
	// EndCreateFirstRollback. The pruner sweep resumes an abandoned rollback without this call,
	// because the record already carries the marker.
	BeginCreateFirstRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error)

	// EndCreateFirstRollback ends the create-first rollback of the attempt that carries the
	// token: it removes the pagination children and the external blobs of the transaction, then
	// turns the master record into a hold. The hold keeps the txid, the creating and rollingBack
	// markers and the token, and refuses a new create of the txid until it expires, one
	// utxostore_spendRollbackTimeout after it was written or last taken. The master stays in
	// place throughout, so no attempt at the same txid can create records while the children and
	// blobs are removed. A record that is absent, a hold already, or owned by another attempt is
	// left alone and the call reports success. The call marks the record busy for its own
	// cleanup, so it fails while a holder is reversing spends under TakeRollbackHold or another
	// caller is ending the rollback. The hold expires on its own where the store can expire a
	// record. A store with no tentative state treats it as DeleteComplete, because it is never
	// called for a record that store marked.
	EndCreateFirstRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte) error

	// TakeRollbackHold reserves the right to reverse the spends of the inputs of a transaction
	// whose attempt, identified by the token, was marked as rolling back. A spend record is the
	// txid and the input index, so a reversal cannot tell two attempts of one txid apart. This
	// call is the proof that the attempt it names still owns the txid: it reports true only when
	// the record is rolling back, carries the token and is not already held by another actor, and
	// then marks the record busy. Two states can be taken: a rollback whose spends are not yet
	// recorded as reversed, and the hold that EndCreateFirstRollback left, whose time to live the
	// take renews. A record that is recorded as reversed and is not yet a hold is refused, because
	// its cleanup is running. A caller that gets false, because the record is absent, belongs to
	// another attempt, is busy or is in that state, must not reverse any spend. The
	// caller reverses under a context bounded by utxostore_spendRollbackTimeout and then calls
	// ReleaseRollbackHold. A store with no tentative state reports false.
	TakeRollbackHold(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error)

	// ReleaseRollbackHold clears the busy marker that TakeRollbackHold set. It touches only a
	// record that carries the token, and an absent record or one owned by another attempt is
	// success.
	ReleaseRollbackHold(ctx context.Context, hash *chainhash.Hash, attempt []byte) error

	// TakeSpendLease registers the caller as a spender of the inputs of a creating record, before
	// it spends them. attempt is the token of the attempt the caller read. The grant is one write
	// that the store refuses once the record is rolling back, so a spend either starts before the
	// rollback and is waited for, or never starts. It returns the lease and true, or false when the
	// record is absent, final, rolling back or owned by another attempt. The attempt that creates a
	// record holds a lease from its create on, under its own token. A lease names the time by
	// which its spend must end, utxostore_spendRollbackTimeout after it was taken. A store with no
	// tentative state reports false.
	TakeSpendLease(ctx context.Context, hash *chainhash.Hash, attempt []byte) ([]byte, bool, error)

	// ReleaseSpendLease removes a lease once the spend it covers has returned with a known
	// outcome and the caller will not finalize the record. A spender whose spend may still
	// commit does not call it, and the lease then stays live until it is stale. A lease also
	// stays on a record that another spender finalized, and it is released there as well. An
	// absent record, or one that carries no such lease, is success.
	ReleaseSpendLease(ctx context.Context, hash *chainhash.Hash, attempt, lease []byte) error

	// SpendLeasesLive reports whether a spender of the attempt that carries the token may still be
	// spending: a lease is live until the time it names has passed by a further
	// utxostore_spendRollbackTimeout. BeginCreateFirstRollback is refused while it reports true.
	// The pruner sweep reads it before it claims or resumes a rollback. A store with no tentative
	// state reports false.
	SpendLeasesLive(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error)

	// ClearCreateFirstHold removes the hold that EndCreateFirstRollback left for the txid, when
	// it may go, and reports whether the txid is free of a hold afterwards: true when the record
	// is absent or the hold was removed, false when a hold stands or the record is not a hold.
	// With adopt false the hold goes only once it has expired: utxostore_spendRollbackTimeout
	// after its last write while no holder is busy, or twice that while a holder is busy, which
	// is a holder that crashed. With adopt true, used by a create in block context that must not
	// wait out the hold, the hold goes at once unless a holder is busy. The delete is filtered on
	// the hold, so it never removes a record of a later attempt. A store with no tentative state
	// reports false.
	ClearCreateFirstHold(ctx context.Context, hash *chainhash.Hash, adopt bool) (bool, error)

	GetSpend(ctx context.Context, spend *Spend) (*SpendResponse, error) // Remove? Only used in tests
	GetMeta(ctx context.Context, hash *chainhash.Hash, data *meta.Data) error

	// Blockchain specific functions

	// SpendAndCreate spends tx's inputs and creates its outputs + metadata as one
	// logical operation. Implementations SHOULD make this atomic (followup work);
	// the current shared sequential implementation spends, then creates, and
	// unspends on create failure (except ErrTxExists — see below).
	//
	// Semantics (contract for all implementations):
	//   - Default: spend inputs, then create outputs. On create failure other than
	//     ErrTxExists, successful spends are rolled back before returning.
	//   - ErrTxExists from the create phase is returned to the caller WITH the
	//     spends left in place; the caller decides what to do with the existing tx.
	//     The create-first path differs: when the existing record is still creating,
	//     the call rolls it forward itself (re-spend, finalize) under the caller's
	//     ignore flags and returns an error for which IsRolledForward is true, with the
	//     spends. When it cannot complete the record it returns that failure instead,
	//     and a rolling-back record is an error that is not ErrTxExists.
	//   - WithCreateOnly(): skip the spend phase (coinbase, seeding, batch flows
	//     whose inputs are spent elsewhere). Returned []*Spend is nil.
	//   - WithSpendOnly(): skip the create phase (reorg/conflict helpers, batch
	//     flows whose outputs are created elsewhere). Returned *meta.Data is nil.
	//   - On spend failure the returned []*Spend carries per-input Err values for
	//     caller inspection (conflict detection).
	//   - When the create phase fails and the spends were rolled back, the
	//     returned []*Spend is nil; a non-nil slice alongside a non-nil error
	//     means the spends are still in effect (ErrTxExists, or rollback failure).
	//   - Transactions with no inputs to spend (synthesized seed txs) must pass
	//     WithCreateOnly(); backend behaviour for a default-mode spend of a
	//     zero-input tx is undefined.
	SpendAndCreate(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...CreateOption) (*meta.Data, []*Spend, error)

	// SpendAndCreateMulti is SpendAndCreate for an ordered list of transactions,
	// parents before children, that have already passed every consensus and
	// script check. It spends every input and creates every record, applying
	// opts to every transaction exactly as SpendAndCreate applies them to one;
	// with no WithMinedBlockInfo each record is created unmined. WithTXID and
	// WithSetCoinbase describe one transaction and are refused; WithTXIDs is the
	// list form of WithTXID. WithCreateOnly and WithSpendOnly are refused: the
	// results cannot report half a write.
	//
	// It returns one result per transaction, in list order. The call is not
	// atomic across the list: each transaction succeeds or fails on its own, a
	// failed transaction's descendants in the list are not written
	// (MultiTxParentFailed), and a transaction whose create finds its record
	// already there (ErrTxExists) is reported MultiTxExisted. Callers drop
	// transactions that already have a record before calling, as the
	// per-transaction block path does. A repeat after a crash is safe for the
	// same reasons it is there: a spend repeated by the same spender is accepted
	// as the same spend, and SpendAndCreate spends before it creates, so a
	// record that exists has made its spends.
	//
	// A caller may repeat only the transactions that were not Created or
	// Existed, with their parents in the list, in list order; quick validation
	// does. The parents keep each transaction written the way it was the first
	// time, which the store's reading of an existing record relies on. So a
	// store that reports
	// per-transaction failures must leave the store such that the shorter list
	// finishes the write, with every parent that went through outside it. A
	// store whose write depends on the whole list, one that leaves out the
	// coins a later transaction of the list spends for instance, cannot: it
	// returns an error for the whole call instead, and the caller repeats the
	// whole list.
	//
	// WithBelowCheckpoint lets the store write the list in any order, because
	// the caller already knows the block is valid. In that order a record can
	// exist before its spends are made, after a crash for instance, so finding
	// a record no longer proves its spends: the store makes the spends of a
	// MultiTxExisted transaction itself before reporting it. See
	// DefaultSpendAndCreateMulti for how the option changes the results.
	//
	// A list that breaks the caller's guarantees (a transaction spending a later
	// one or an outpoint spent twice, an output index past the end of a parent
	// in the list, a coinbase) is refused with nothing written; see
	// IsSpendAndCreateMultiRefused. Stores without a faster implementation
	// delegate to DefaultSpendAndCreateMulti.
	SpendAndCreateMulti(ctx context.Context, txs []*bt.Tx, blockHeight uint32, opts ...CreateOption) ([]SpendAndCreateMultiResult, error)

	// Unspend reverses a previous spend operation, marking UTXOs as unspent.
	// This is used during blockchain reorganizations.
	//
	// flagAsLocked is optional. Without it the parent's locked flag is left as
	// it is, which is what every caller in teranode wants. With it, the SQL,
	// Pebble and utxoset stores set the flag (true), and SQL and Pebble also
	// clear it (false). The Aerospike store ignores it. Conflict processing
	// locks and unlocks parents through SetConflictLocks, not through Unspend.
	Unspend(ctx context.Context, spends []*Spend, flagAsLocked ...bool) error

	// SpendsMadeBy returns the coins this transaction consumed, as records its own
	// Unspend can restore. Undoing a conflict resolution uses it to put those coins
	// back.
	//
	// The store answers rather than the caller working it out from the transaction,
	// because a coin's identity is computed from the amount and locking script of the
	// output being spent, and a transaction only records those when it is stored in
	// extended form. A store that keeps transactions in the plain form cannot answer
	// the question that way and has to answer it from what it does keep.
	//
	// Only what the store can still speak for is returned. An input whose coin was
	// never actually spent, or whose record has passed out of retention, is omitted
	// rather than guessed at, because a record that cannot be restored fails the whole
	// restore on a store that checks.
	//
	// Called only when undoing a conflict resolution, which happens during a chain
	// reorganisation or when replaying an operation a crash interrupted. It is never on
	// the path an ordinary transaction takes, so it may be as expensive as it needs to be.
	SpendsMadeBy(ctx context.Context, txHash chainhash.Hash) ([]*Spend, error)

	// SetMinedMulti marks transactions as mined in the block described by minedBlockInfo.
	//
	// Postcondition (when minedBlockInfo.UnsetMined is false and a nil error is returned):
	//   - Every hash in `hashes` MUST appear as a key in the returned map.
	//   - Every returned slice MUST contain minedBlockInfo.BlockID.
	// Implementations that cannot prove this MUST return a non-nil error.
	//
	// An implementation marks that error with MarkSetMinedOnlyMissing only when every hash it failed
	// has no record, and it marked and unlocked every other hash in full.
	//
	// When minedBlockInfo.UnsetMined is true, missing or empty entries are tolerated:
	// the call may no-op for transactions that no longer exist.
	SetMinedMulti(ctx context.Context, hashes []*chainhash.Hash, minedBlockInfo MinedBlockInfo) (map[chainhash.Hash][]uint32, error)

	// GetUnminedTxIterator returns an iterator for unmined transactions in the store.
	// Uses the unmined_since secondary index to query only transactions with unmined_since set,
	// and does NOT scan all records. For full consistency checking that scans all records
	// regardless of unmined_since, see ScanInconsistentUnminedTxs.
	GetUnminedTxIterator() (UnminedTxIterator, error)

	// ScanInconsistentUnminedTxs returns a lightweight iterator that scans all records
	// to detect unmined_since inconsistencies (mined txs with unmined_since still set).
	// Only fetches txid, block_ids, and unmined_since — no heavy data like TxInpoints.
	ScanInconsistentUnminedTxs() (ConsistencyScanIterator, error)

	// GetPrunableUnminedTxIterator returns a lightweight iterator optimized for the pruner's needs.
	// Unlike GetUnminedTxIterator, this iterator:
	// - Filters server-side for only unmined transactions with unminedSince <= cutoffBlockHeight
	// - Fetches only the bins needed by the pruner (txID, unminedSince, external, inputs)
	// This reduces bandwidth by 90-99%+ compared to the full iterator when the mempool is large.
	GetPrunableUnminedTxIterator(cutoffBlockHeight uint32) (UnminedTxIterator, error)

	// QueryOldUnminedTransactions returns transaction hashes for unmined transactions older than the cutoff height.
	// This method is used by the store-agnostic cleanup implementation.
	QueryOldUnminedTransactions(ctx context.Context, cutoffBlockHeight uint32) ([]chainhash.Hash, error)

	// PreserveTransactions marks transactions to be preserved from deletion until a specific block height.
	// This clears any existing DeleteAtHeight and sets PreserveUntil to the specified height.
	// Used to protect parent transactions when cleaning up unmined transactions.
	PreserveTransactions(ctx context.Context, txIDs []chainhash.Hash, preserveUntilHeight uint32) error

	// ProcessExpiredPreservations handles transactions whose preservation period has expired.
	// For each transaction with PreserveUntil <= currentHeight, it sets an appropriate DeleteAtHeight
	// and clears the PreserveUntil field.
	ProcessExpiredPreservations(ctx context.Context, currentHeight uint32) error

	// these functions are not pure as they will update the data object in place

	// BatchDecorate efficiently fetches metadata for multiple transactions.
	// The fields parameter specifies which metadata fields to retrieve.
	BatchDecorate(ctx context.Context, unresolvedMetaDataSlice []*UnresolvedMetaData, fields ...fields.FieldName) error

	// PreviousOutputsDecorate fetches information about transaction inputs' previous outputs.
	PreviousOutputsDecorate(ctx context.Context, tx *bt.Tx) error

	// ParentOutputsForValidation returns, for each outpoint, the output's value and
	// locking script and the height of the block that created it. It is read-only:
	// it never modifies its argument or any transaction, and callers assign the
	// values they need themselves.
	//
	// The result has one entry per outpoint, in the same order; duplicate outpoints
	// get identical answers. Answers come only from the parent's own stored outputs,
	// never from a child's stored copy of an input. The returned error covers the
	// whole call only (a cancelled context, a store unreachable before any work);
	// anything that affects some outpoints goes in that entry's Err.
	//
	// Height is the lowest height among the blocks recorded for the parent. The
	// contract is the height on the chain being validated, but nothing tells the
	// store which chain that is yet, so a parent recorded in two forks reports the
	// lower of the two. The validator reads the height for two things: the script
	// era (Genesis, Chronicle), and BIP68 sequence locks, which TxValidator only
	// enforces below Genesis. On a fork above the highest checkpoint the choice
	// cannot change a verdict while both activation heights sit below that
	// checkpoint, as they do on mainnet and testnet. A side chain forking below
	// the checkpoint can never become the best chain, but blocks on it are not
	// yet refused outright, so a verdict on one below Genesis can still read the
	// wrong fork's height. The chain-blind read it replaces, the first recorded
	// height, had the same limit.
	//
	// Parent flags (frozen, conflicting, locked, creating, spendable-in, coinbase
	// maturity) are not reported: the spend checks them.
	ParentOutputsForValidation(ctx context.Context, outpoints []Outpoint, opts ...ParentOutputOption) ([]ParentOutput, error)

	// BatchPreviousOutputsDecorate fetches previous output information for inputs across
	// multiple transactions in bulk. This is more efficient than calling PreviousOutputsDecorate
	// per-transaction because it reduces database round-trips.
	// Inputs that are already decorated (PreviousTxScript != nil) are skipped.
	BatchPreviousOutputsDecorate(ctx context.Context, txs []*bt.Tx) error

	// functions related to Alert System

	// FreezeUTXOs marks UTXOs as frozen, preventing them from being spent.
	// This is used by the alert system to prevent spending of UTXOs.
	FreezeUTXOs(ctx context.Context, spends []*Spend, tSettings *settings.Settings) error

	// UnFreezeUTXOs removes the frozen status from UTXOs, allowing them to be spent again.
	UnFreezeUTXOs(ctx context.Context, spends []*Spend, tSettings *settings.Settings) error

	// ReAssignUTXO updates a frozen UTXO's commitment and maturity gate.
	// It does not persist a replacement locking script. Changing the owner
	// currently strands the output for both owners even after maturity; see
	// https://github.com/bsv-blockchain/teranode/issues/1725.
	// SQL honors the configured delay; Aerospike currently uses the fixed constant.
	ReAssignUTXO(ctx context.Context, utxo *Spend, newUtxo *Spend, tSettings *settings.Settings) error

	// GetCounterConflicting returns the counter conflicting transactions for a given transaction hash.
	GetCounterConflicting(ctx context.Context, txHash chainhash.Hash) ([]chainhash.Hash, error)

	// GetConflictingChildren returns the children of the given conflicting transaction
	GetConflictingChildren(ctx context.Context, txHash chainhash.Hash) ([]chainhash.Hash, error)

	// SetConflicting marks transactions as conflicting or not conflicting and returns the affected spends.
	SetConflicting(ctx context.Context, txHashes []chainhash.Hash, value bool) ([]*Spend, []chainhash.Hash, error)

	// RemoveFromConflictingChildren removes each child hash from its parent's
	// conflictingChildren list. Used by repair tooling when child transactions
	// are deleted and must no longer appear in any surviving parent's
	// conflictingChildren field. The call is idempotent — missing parents,
	// missing list bins, and missing list entries are silently tolerated.
	// Implementations must use the backend's batch API (e.g. Aerospike
	// BatchOperate) so large removals stay fast.
	RemoveFromConflictingChildren(ctx context.Context, removals []ConflictingChildRemoval) error

	// RemoveBlockIDs trims the supplied block IDs from each transaction's
	// blockIDs membership without deleting the transaction record. Used by
	// repair tooling when transactions are referenced by multiple blocks and
	// only a subset is being removed. Idempotent.
	// Implementations must batch across removals using the backend's batch
	// API.
	RemoveBlockIDs(ctx context.Context, removals []BlockIDsRemoval) error

	// GetConflictingTxIterator returns an iterator over transactions currently
	// marked conflicting=true. Complements GetUnminedTxIterator, which filters
	// out conflicting records. Used by repair tooling to purge losing-side
	// transactions during a rewind.
	GetConflictingTxIterator() (UnminedTxIterator, error)

	// ConflictingTxHashes returns the hash of every transaction whose record the
	// store currently flags conflicting, answered from an index of conflicting
	// records rather than by reading each transaction. Block validation uses it to
	// check already-validated subtrees without a read per transaction.
	//
	// indexed is false when the store cannot answer from an index right now (an
	// index still building, or a server that cannot hold one); the hashes are then
	// nil and the caller must find the conflicting transactions some other way.
	// An error means the store failed to answer and must not be read as "none".
	ConflictingTxHashes(ctx context.Context) (hashes []chainhash.Hash, indexed bool, err error)

	// SetLocked marks transactions as locked for spending.
	SetLocked(ctx context.Context, txHashes []chainhash.Hash, value bool) error

	// LockUnmined locks the transactions that are not mined on the longest chain, deciding per
	// transaction in the same write, so a mine that lands first leaves the transaction unlocked.
	// It returns the hashes it locked; one mined on the longest chain or not stored is skipped, and on
	// Aerospike so is a conflicting one, whose lock would clear its delete-at-height. A
	// store that cannot decide it in the write returns an error and locks nothing. forkMined lists
	// those of locked that a block off the longest chain contains: that block's mine released any
	// lock the transaction had, so a child may have spent it before this call.
	LockUnmined(ctx context.Context, txHashes []chainhash.Hash) (locked, forkMined []chainhash.Hash, err error)

	// conflict-resolution write-ahead log (crash safety for ProcessConflicting /
	// ReverseProcessConflicting — see #861)

	// BeginConflictIntent durably records a conflict-resolution intent BEFORE the
	// operation's first state mutation. It MUST be committed durably before
	// returning. Recording the same intent id more than once is idempotent (the
	// id is deterministic over kind+height+hashes), so a crash-retry of the same
	// operation does not create a duplicate. A non-nil error MUST abort the
	// caller — the operation must not proceed without a durable intent record.
	BeginConflictIntent(ctx context.Context, intent ConflictIntent) error

	// SaveConflictRecovery atomically publishes the recovery checklist and phase.
	// The intent must already exist. A failed write must stop state mutation.
	SaveConflictRecovery(ctx context.Context, intentID chainhash.Hash, recovery *ConflictRecovery) error

	// SetConflictLocks acquires/releases only locks owned by this WAL operation.
	// Backends whose conflict Unspend never locks parents may implement a no-op.
	SetConflictLocks(ctx context.Context, intentID chainhash.Hash, parents []chainhash.Hash, locked bool) error

	// ReleaseConflictLocks releases the parent locks this WAL operation still owns and leaves every
	// other lock as it is. A rollback before mutation uses it: the operation may never have taken a
	// lock that another holder has. Backends that never lock parents may implement a no-op.
	ReleaseConflictLocks(ctx context.Context, intentID chainhash.Hash, parents []chainhash.Hash) error

	// LoadConflictRecovery returns nil for an absent or legacy intent.
	LoadConflictRecovery(ctx context.Context, intentID chainhash.Hash) (*ConflictRecovery, error)

	// RestoreConflictSpends restores only the specified recorded spends. Each
	// write must reject a different existing spender and accept the same spender.
	RestoreConflictSpends(ctx context.Context, spends []*Spend, blockHeight uint32) error

	// CompleteConflictIntent deletes the intent record identified by intentID
	// after the operation's terminal step has committed. Removing an
	// already-absent intent is idempotent (no error).
	CompleteConflictIntent(ctx context.Context, intentID chainhash.Hash) error

	// PendingConflictIntents returns every intent that was begun but not yet
	// completed — i.e. operations that may have been interrupted by a crash.
	// Called once at BlockAssembler startup to drive replay.
	PendingConflictIntents(ctx context.Context) ([]ConflictIntent, error)

	// MarkTransactionsOnLongestChain marks transactions as being on the longest chain or not.
	// When onLongestChain is true, the unminedSince field is unset (transaction is mined).
	// When onLongestChain is false, an existing unminedSince is kept; only an absent value is
	// stamped, with BackdatedUnminedSince (issue 1768).
	MarkTransactionsOnLongestChain(ctx context.Context, txHashes []chainhash.Hash, onLongestChain bool) error

	// internal state functions

	// SetBlockHeight updates the current block height in the store.
	//
	// height must be non-zero: implementations return an ErrInvalidArgument
	// error for zero rather than publishing a height that cannot be told
	// apart from a store that was never written. SetBlockState states the
	// same precondition and the shared suite pins it for every store.
	SetBlockHeight(height uint32) error

	// GetBlockHeight returns the current block height from the store.
	GetBlockHeight() uint32

	// SetMedianBlockTime updates the median block time in the store.
	SetMedianBlockTime(height uint32) error

	// GetMedianBlockTime returns the current median block time from the store.
	GetMedianBlockTime() uint32

	// SetBlockState publishes the block height and median block time of one
	// chain tip as a single atomic snapshot. This is the write side of
	// GetBlockState's consistency guarantee: callers that have both values
	// for the same tip (the blockchain notification listener) must use this
	// rather than the two individual setters, whose back-to-back calls leave
	// a window where a reader pairs a new height with a stale median time
	// (issue 1443).
	//
	// height must be non-zero, matching SetBlockHeight: implementations
	// return an ErrInvalidArgument error for zero rather than publishing a
	// snapshot that cannot be distinguished from a store that was never
	// written. medianTime has no such restriction — zero is the legitimate
	// "not yet known" value.
	SetBlockState(height, medianTime uint32) error

	// GetBlockState returns the block height and median block time as one
	// snapshot: both fields come from a single atomic load, so a reader can
	// never observe a pair torn mid-read. The pair is only as consistent as
	// its writer — SetBlockState publishes both fields from one tip
	// atomically, while the individual setters update one field at a time.
	GetBlockState() BlockState

	// Stamper returns the store's stamp: the deep pass that writes each UTXO's block onto it
	// once its tx_mined partition is deep enough. Every store answers, so no caller has to test
	// the store's type to find it, and a wrapper forwards it like any other method. A store
	// whose UTXOs carry their block from the moment they are mined has nothing to stamp and
	// returns pruner.NoStamp, whose WindowBlocks is zero.
	Stamper() pruner.Stamper
}
