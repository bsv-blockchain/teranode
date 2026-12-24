// Package meta provides types and utilities for handling BSV Blockchain transaction metadata
// in the UTXO store. It includes serialization and deserialization of transaction data
// along with associated metadata like parent transactions, block references, and fees.
//
// The meta package is a core component of the UTXO store, providing:
//   - Structured representation of transaction metadata
//   - Binary serialization/deserialization for efficient storage
//   - Support for advanced Bitcoin features like conflicting transaction tracking
//   - Methods for retrieving and manipulating transaction metadata
//
// Transaction metadata is essential for efficient blockchain validation, allowing
// quick access to critical information without requiring full transaction parsing.
package meta

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	spendpkg "github.com/bsv-blockchain/teranode/stores/utxo/spend"
)

// Data represents transaction metadata including the transaction itself,
// its parent transactions, block references, and other metadata.
// The struct fields are ordered for optimal memory layout.
// IMPORTANT - Do not change order, it has been optimized for size: https://golangprojectstructure.com/how-to-make-go-structs-more-efficient/
type Data struct {
	// Tx is the full transaction data
	Tx *bt.Tx `json:"tx"`

	// TxInpoints contains the transaction IDs and indexes of all parent transactions
	TxInpoints subtree.TxInpoints `json:"txInpoints"`

	// BlockIDs contains the block heights where this transaction appears
	BlockIDs []uint32 `json:"blockIDs"`

	// BlockHeights contains the block heights where this transaction appears
	BlockHeights []uint32 `json:"blockHeights"`

	// SubtreeIdxs contains the subtree indexes where this transaction appears
	SubtreeIdxs []int `json:"subtreeIdxs"`

	// Fee is the total transaction fee in satoshis
	Fee uint64 `json:"fee"`

	// SizeInBytes is the serialized size of the transaction
	SizeInBytes uint64 `json:"sizeInBytes"`

	// IsCoinbase indicates if this is a coinbase transaction
	IsCoinbase bool `json:"isCoinbase"`

	// Finalizing marks a creating record whose finalize has begun to clear its pagination children.
	// Every input of its attempt was spent before the mark was written, and no rollback may claim the
	// record from then on, so recovery only completes the finalize. Not part of the serialized form.
	// It is declared here, beside IsCoinbase, because it fits in the padding before LockTime: with
	// the other flags below it would add eight bytes to this struct. TestDataSize holds the size.
	Finalizing bool `json:"finalizing,omitempty"`

	// MarkOwed marks a creating record whose transaction is in a block of the longest chain. The mark
	// that clears unminedSince was asked for it while it was creating, and waits until the record is
	// complete. No rollback may claim the record, and it is not announced to block assembly. Not part
	// of the serialized form. It sits in the same padding as Finalizing.
	MarkOwed bool `json:"markOwed,omitempty"`

	// LockTime is the block height or timestamp until which this transaction is locked.
	// This can differ from the transaction's own locktime, especially for coinbase transactions.
	LockTime uint32 `json:"lockTime"`

	// UnminedSince is the block height when an unmined transaction was first stored.
	// When set to a block height value, it indicates the transaction is unmined on the longest chain.
	// When 0, it indicates the transaction has been mined on the longest chain.
	UnminedSince uint32 `json:"unminedSince"`

	// CreatedAt is when the tx record was first inserted into the UTXO store, in Unix
	// milliseconds on the clock of the pod that wrote it. Set once at Create and never
	// updated. A record the validator created singly on a store that honours
	// utxo.WithCreatedAfter (Aerospike, utxoset) is stamped after every parent the validator
	// read, so it can run ahead of the wall clock by that parent's lead. Other writers
	// (SpendAndCreateMulti on the block path, quick validate, reorg restores) stamp with the
	// local clock only, so readers must not assume a child is later than its parents. Used by ReverseProcessConflicting as the "first-seen mempool spender" hint
	// — the lowest-CreatedAt entry in parent.ConflictingChildren is the original
	// canonical spender that an earlier ProcessConflicting demoted.
	CreatedAt int64 `json:"createdAt,omitempty"`

	// LanePosition is the record's lane position (util/lane), written once at
	// create and never updated. It fits in the padding that grouping the bools
	// below freed, so this struct, allocated per record read, stays the size it
	// was. TestDataSize holds it. Zero (lane.None) means this read has no position:
	// the field was not named, or the record was created with none (the lane
	// migration off, before it existed, or a tool that opens its own store rather
	// than going through the daemon), or the store no longer
	// holds it. On utxoset that last case is a read answered from a live UTXO, an
	// undo copy or a thin preserved row, once the row is below the lookup floor or
	// its tx_mined partition has dropped.
	// At shadow the daemon refuses stores that cannot write positions, such as null or pebble.
	//
	// It is deliberately NOT carried by any of the binary encodings on this type
	// (Bytes/NewDataFromBytes, MetaBytes/MetaBytesInto/NewMetaDataFromBytes).
	// Bytes ends with an unlengthed run of 4-byte block IDs read to EOF, and the
	// Meta pair has a fixed header with no version, so eight more bytes would
	// decode as block IDs or shift fields rather than fail. Carrying it needs a
	// versioned encoding: the lane metadata encoding (LaneMetaBytesInto) on the
	// txmeta topic, and the txmeta cache form (CacheBytesInto), which at
	// utxostore_laneMigration shadow puts the own position after MetaBytes, where
	// a decoder that walks the inpoints finds it.
	//
	// So at shadow the txmeta cache keeps it. GetMetaCachedInto and the pointer
	// cache return the cached position, and subtree validation reads it from
	// there when it builds a subtree's lane bitmaps. The byte backends' Get and
	// the cache's GetMeta return it too, with lane positions on. utxo.MetaFields
	// does not name it, so GetMeta from the store returns zero; a store read
	// returns it only when the caller names fields.LanePosition. The one exception
	// is on utxoset, where a GetMeta that shares a get batch with a read that
	// named the field can get the position, because the batch reads the column if
	// any item asked, so a non-zero value on a read that did not name the field is
	// not an answer to it. A utxoset read naming only fields.ParentLanePositions
	// can get it too. The validator's handoff to block assembly reads the
	// position a create returned on this struct (lanes Phase 1, P2b).
	LanePosition uint64 `json:"lanePosition,omitempty"`

	// ParentLanePositions is the record's copy of its parents' lane positions
	// (util/lane): one per distinct parent, in TxInpoints.ParentTxHashes order.
	// A store returns it only when the caller names fields.ParentLanePositions.
	// The values are as stored, unchecked. Of the serialized forms only the txmeta cache form at
	// utxostore_laneMigration lanes (LaneCacheBytesInto) carries it.
	//
	// Nil means the read found no copy, not that none exists anywhere. A record
	// has none when it was created before lanes, or on utxoset as mined at or
	// below the checkpoint. A read also answers nil for a stored value the SQL or
	// utxoset store cannot decode, on a database without the column, and on
	// utxoset when a coin row or an undo copy answers, which carry none. On
	// Aerospike a malformed list is the error of a read that fills this field. The
	// restart window (utxo.LaneWindowRecord) does not fill it: there a malformed
	// list reads as none, and the reload refuses a record it keeps whose list does
	// not match its parent count.
	ParentLanePositions []uint64 `json:"parentLanePositions,omitempty"`

	// Frozen is a flag indicating if the transaction is frozen
	Frozen bool `json:"frozen"`

	// Conflicting is a flag indicating if the transaction is conflicting
	Conflicting bool `json:"conflicting"`

	// Locked is a flag indicating if the transaction is locked and not spendable
	Locked bool `json:"locked"`

	// InBlock is a flag indicating the metadata was produced while validating a
	// transaction that arrived as part of a block or announced subtree (block
	// validation, subtree validation, legacy sync) rather than via mempool
	// submission. Relay consumers of the txmeta Kafka topic must not announce
	// these transactions to peers.
	InBlock bool `json:"inBlock"`

	// Creating indicates the transaction is still being created (multi-record 2-phase commit)
	// When true, the transaction is incomplete and should trigger re-processing for auto-recovery
	Creating bool `json:"creating"`

	// RollingBack marks a creating record whose create-first transition is being undone: its
	// spends are being reversed and the record deleted. Only the rollback owner may complete
	// it, so finalize and roll-forward refuse a record in this state. Always accompanies Creating.
	RollingBack bool `json:"rollingBack"`

	// Hold marks the placeholder a rolled-back create-first attempt leaves for its txid. It carries no
	// transaction data. Always accompanies Creating and RollingBack. Not part of the serialized form.
	Hold bool `json:"hold,omitempty"`

	// Reversed marks a rolling back record whose spends have all been reversed, so the rollback can
	// be finished without the transaction data. Not part of the serialized form.
	Reversed bool `json:"reversed,omitempty"`

	// Attempt is the token of the create-first attempt that wrote a creating record. It is nil for a
	// record that is not creating or that no create-first attempt wrote. Not part of the serialized form.
	Attempt []byte `json:"attempt,omitempty"`

	// ConflictingChildren contains the transaction IDs of all transactions that tried to spend this conflicting transaction
	ConflictingChildren []chainhash.Hash `json:"conflictingChildren"`

	// SpendingDatas is the transaction ID of the transaction that spent the given tx output idx
	SpendingDatas []*spendpkg.SpendingData `json:"spendingDatas"`
}

// NewMetaDataFromBytes creates a new Data object from a byte slice.
// This function populates an existing Data object with metadata extracted from the binary format.
// It's optimized for performance by avoiding allocations and operating directly on the provided slice.
//
// The binary format is as follows:
//   - [0:8]   - 8 bytes for Fee (uint64, little-endian)
//   - [8:16]  - 8 bytes for SizeInBytes (uint64, little-endian)
//   - [16]    - 1 byte for flags (bit 0: IsCoinbase, bit 1: Frozen, bit 2: Conflicting, bit 3: Locked, bit 4: InBlock, bit 5: Creating, bit 6: RollingBack)
//   - [17:21] - 4 bytes for number of ParentTxHashes (uint32, little-endian)
//   - [21+]   - 32 bytes for each ParentTxHash, then per parent a 4-byte
//     vout-count followed by 4 bytes per vout (uint32, little-endian)
//
// Parameters:
//   - dataBytes: Pointer to a byte slice containing the serialized metadata
//   - d: Pointer to a Data object to populate
//
// Note: This function assumes the byte slice is valid and contains enough data.
func NewMetaDataFromBytes(dataBytes []byte, d *Data) (err error) {
	if len(dataBytes) < 17 {
		return errors.NewProcessingError("dataBytes too short, expected at least 17 bytes, got %d", len(dataBytes))
	}

	// read the numbers
	d.Fee = binary.LittleEndian.Uint64(dataBytes[:8])
	d.SizeInBytes = binary.LittleEndian.Uint64(dataBytes[8:16])

	d.IsCoinbase = (dataBytes[16] & 0b01) == 0b01
	d.Frozen = (dataBytes[16] & 0b10) == 0b10
	d.Conflicting = (dataBytes[16] & 0b100) == 0b100
	d.Locked = (dataBytes[16] & 0b1000) == 0b1000
	d.InBlock = (dataBytes[16] & 0b10000) == 0b10000
	d.Creating = (dataBytes[16] & 0b100000) == 0b100000
	d.RollingBack = (dataBytes[16] & 0b1000000) == 0b1000000

	d.TxInpoints, err = subtree.NewTxInpointsFromBytes(dataBytes[17:])

	return err
}

// NewDataFromBytes creates a new Data object from a byte slice.
// This function allocates and returns a new Data object containing transaction metadata
// and the transaction itself.
//
// The binary format is as follows:
//   - [0:8]   - 8 bytes for Fee (uint64, little-endian)
//   - [8:16]  - 8 bytes for SizeInBytes (uint64, little-endian)
//   - [16]    - 1 byte for flags (bit 0: IsCoinbase, bit 1: Frozen, bit 2: Conflicting, bit 3: Locked, bit 4: InBlock, bit 5: Creating, bit 6: RollingBack)
//   - [17:21] - 4 bytes for number of ParentTxHashes (uint32, little-endian)
//   - [21+]   - 32 bytes for each ParentTxHash, then per parent a 4-byte
//     vout-count followed by 4 bytes per vout (uint32, little-endian)
//   - [...]   - Variable-length transaction data (full transaction)
//   - [...]   - Remainder: block IDs as 4-byte integers (uint32, little-endian)
//
// Unlike NewMetaDataFromBytes, this function:
//   - Performs error checking on the input data
//   - Allocates and returns a new Data object
//   - Parses the full transaction data
//   - Extracts block IDs
//
// Parameters:
//   - dataBytes: Byte slice containing the serialized data
//
// Returns:
//   - Pointer to a new Data object
//   - Error if parsing fails or input data is invalid
func NewDataFromBytes(dataBytes []byte) (d *Data, err error) {
	if len(dataBytes) < 24 {
		return nil, errors.NewProcessingError("dataBytes too short, expected at least 24 bytes, got %d", len(dataBytes))
	}

	d = &Data{}

	// read the numbers
	d.Fee = binary.LittleEndian.Uint64(dataBytes[:8])
	d.SizeInBytes = binary.LittleEndian.Uint64(dataBytes[8:16])

	d.IsCoinbase = dataBytes[16]&0b01 == 0b01
	d.Frozen = dataBytes[16]&0b10 == 0b10
	d.Conflicting = dataBytes[16]&0b100 == 0b100
	d.Locked = dataBytes[16]&0b1000 == 0b1000
	d.InBlock = dataBytes[16]&0b10000 == 0b10000
	d.Creating = dataBytes[16]&0b100000 == 0b100000
	d.RollingBack = dataBytes[16]&0b1000000 == 0b1000000

	buf := bytes.NewReader(dataBytes[17:])

	// read the number of parent tx inpoints
	d.TxInpoints, err = subtree.NewTxInpointsFromReader(buf)
	if err != nil {
		return nil, errors.NewProcessingError("could not deserialize tx inpoints", err)
	}

	// read the tx
	d.Tx = &bt.Tx{}

	if _, err = d.Tx.ReadFrom(buf); err != nil {
		return nil, errors.NewProcessingError("could not read transaction", err)
	}

	// read the block hashes as the remainder data
	var blockBytes [4]byte

	d.BlockIDs = make([]uint32, 0)

	for {
		_, err = io.ReadFull(buf, blockBytes[:])
		if err != nil {
			if err == io.EOF {
				break
			}

			return nil, errors.NewProcessingError("could not read block bytes", err)
		}

		d.BlockIDs = append(d.BlockIDs, binary.LittleEndian.Uint32(blockBytes[:]))
	}

	return d, nil
}

// TxIsSerializable reports whether d.Tx can safely be turned back into bytes.
//
// It is false for a transaction reconstructed from a UTXO-set snapshot. A node
// bootstrapped by cmd/seeder stores such transactions with no inputs and with
// nil outputs at every index that was not a live UTXO at snapshot time, and the
// UTXO store hands that shape straight back out — from the external .outputs
// blob (stores/utxo/aerospike/get.go getExternalTransaction) or from the inline
// bins (getTxFromBins), symmetrically: a seeded parent above
// MaxTxSizeInStoreInBytes arrives by the first route and one below it by the
// second, and both reach the caller as this same shape.
// Serializing it panics inside go-bt, whose Output.Size()
// and Output.appendTo() dereference the nil *Output; Tx.TxIDChainHash() and
// Tx.MarshalJSON() reach the same fault.
//
// nil is the store's deliberate encoding of "not a live UTXO", and callers that
// only read specific output indices rely on it — see the guards at
// stores/utxo/aerospike/get.go and services/validator/Validator.go, which error
// out rather than fabricate a placeholder. So this predicate is for the callers
// that serialize, and it must not be used to decide whether the transaction is
// the one that was asked for: the snapshot blob retains no inputs, version or
// locktime, so a reconstruction never hashes back to its own txid even when
// every output survived. Callers that need that guarantee must compare
// TxIDChainHash() against the requested hash — gated by this predicate, since
// TxIDChainHash() panics on the same shape.
func (d *Data) TxIsSerializable() bool {
	// An input-less transaction is the snapshot signature: every real
	// transaction, coinbase included, carries at least one input. Test the
	// length, not nil-ness — getTxFromBins allocates a non-nil empty slice,
	// which is enough to make bt.Tx.IsExtended() report true.
	if d == nil || d.Tx == nil || len(d.Tx.Inputs) == 0 {
		return false
	}

	for _, output := range d.Tx.Outputs {
		if output == nil || output.LockingScript == nil {
			return false
		}
	}

	return true
}

// Bytes returns the Data object as a byte slice.
// This method provides a binary serialization of the complete Data object,
// including the transaction data and all metadata. It's the inverse operation
// of NewDataFromBytes.
//
// The binary format is as follows:
//   - [0:8]   - 8 bytes for Fee (uint64, little-endian)
//   - [8:16]  - 8 bytes for SizeInBytes (uint64, little-endian)
//   - [16]    - 1 byte for flags (bit 0: IsCoinbase, bit 1: Frozen, bit 2: Conflicting, bit 3: Locked, bit 4: InBlock, bit 5: Creating, bit 6: RollingBack)
//   - [17:21] - 4 bytes for number of ParentTxHashes (uint32, little-endian)
//   - [21+]   - 32 bytes for each ParentTxHash, then per parent a 4-byte
//     vout-count followed by 4 bytes per vout (uint32, little-endian)
//   - [...]   - Variable-length transaction data (full transaction)
//   - [...]   - Remainder: block IDs as 4-byte integers (uint32, little-endian)
//
// Returns:
//   - Byte slice containing the serialized Data object
//
// Note: This method allocates a new byte slice with an initial capacity of 1024 bytes
// and grows it as needed to accommodate the full serialized data.
func (d *Data) Bytes() ([]byte, error) {
	buf := make([]byte, 17, 1024) // 8 for Fee, 8 for SizeInBytes

	binary.LittleEndian.PutUint64(buf[:8], d.Fee)
	binary.LittleEndian.PutUint64(buf[8:16], d.SizeInBytes)

	if d.IsCoinbase {
		buf[16] |= 0b01
	}

	if d.Frozen {
		buf[16] |= 0b10
	}

	if d.Conflicting {
		buf[16] |= 0b100
	}

	if d.Locked {
		buf[16] |= 0b1000
	}

	if d.InBlock {
		buf[16] |= 0b10000
	}

	if d.Creating {
		buf[16] |= 0b100000
	}

	if d.RollingBack {
		buf[16] |= 0b1000000
	}

	txInpointsBytes, err := d.TxInpoints.Serialize()
	if err != nil {
		return nil, err
	}

	buf = append(buf, txInpointsBytes...)

	// write the tx data
	if d.Tx != nil {
		buf = append(buf, d.Tx.ExtendedBytes()...)
	}

	// write a varint for the length and then all the block IDs
	var blockBytes [4]byte
	for _, blockID := range d.BlockIDs {
		binary.LittleEndian.PutUint32(blockBytes[:], blockID)
		buf = append(buf, blockBytes[:]...)
	}

	return buf, nil
}

// MetaBytes returns the Data object as a byte slice containing only metadata.
// Unlike Bytes(), this method does not include the transaction data or block IDs,
// making it more efficient when only metadata is needed.
//
// The binary format is as follows:
//   - [0:8]   - 8 bytes for Fee (uint64, little-endian)
//   - [8:16]  - 8 bytes for SizeInBytes (uint64, little-endian)
//   - [16]    - 1 byte for flags (bit 0: IsCoinbase, bit 1: Frozen, bit 2: Conflicting, bit 3: Locked, bit 4: InBlock, bit 5: Creating, bit 6: RollingBack)
//   - [17:21] - 4 bytes for number of ParentTxHashes (uint32, little-endian)
//   - [21+]   - 32 bytes for each ParentTxHash, then per parent a 4-byte
//     vout-count followed by 4 bytes per vout (uint32, little-endian)
//
// Returns:
//   - Byte slice containing the serialized metadata (without transaction or block IDs)
//
// Use this method when you need to efficiently store or transmit just the
// metadata portion of a transaction record.
func (d *Data) MetaBytes() ([]byte, error) {
	return d.MetaBytesInto(nil)
}

// MetaBytesInto is MetaBytes that serializes into the caller-provided buffer's
// backing array when it is large enough, reusing its capacity instead of
// allocating a fresh slice. The caller passes dst[:0] (any length is reset) and
// uses the returned slice; dst may be nil (equivalent to MetaBytes). This lets a
// hot caller — notably the txmetacache cache-repopulate path, which serializes
// one buffer per transaction and discards it after the cache copies it — recycle
// the buffer through a sync.Pool and avoid the per-tx outer-buffer allocation.
//
// The returned slice's length bounds exactly the bytes written, so stale
// capacity from a recycled buffer never leaks into the result.
func (d *Data) MetaBytesInto(dst []byte) ([]byte, error) {
	// Serialize the TxInpoints first so we can size the outer buffer exactly.
	// The previous fixed cap of 1024 over-allocated ~10x for the common case
	// (single-parent tx) and dominated allocator pressure on hot paths (profile
	// attributed several TB / 45 s to this function). Calling Serialize up
	// front also surfaces an inconsistent TxInpoints (e.g.
	// ErrParentTxHashesMismatch from test fixtures) without us having to walk
	// the packed vout layout ourselves and risk a bounds-check panic.
	txInpointsBytes, err := d.TxInpoints.Serialize()
	if err != nil {
		return nil, err
	}

	need := 17 + len(txInpointsBytes)

	buf := dst[:0]
	if cap(buf) < need {
		buf = make([]byte, 0, need)
	}

	buf = buf[:17]

	binary.LittleEndian.PutUint64(buf[:8], d.Fee)
	binary.LittleEndian.PutUint64(buf[8:16], d.SizeInBytes)

	// Reset the flags byte: a recycled buffer may carry stale bits here.
	buf[16] = 0

	if d.IsCoinbase {
		buf[16] |= 0b01
	}

	if d.Frozen {
		buf[16] |= 0b10
	}

	if d.Conflicting {
		buf[16] |= 0b100
	}

	if d.Locked {
		buf[16] |= 0b1000
	}

	if d.InBlock {
		buf[16] |= 0b10000
	}

	if d.Creating {
		buf[16] |= 0b100000
	}

	if d.RollingBack {
		buf[16] |= 0b1000000
	}

	buf = append(buf, txInpointsBytes...)

	return buf, nil
}

// String returns a human-readable representation of the Data object.
// This method implements the Stringer interface, providing a formatted
// string representation of the Data object's contents for debugging
// and logging purposes.
//
// The string includes all key metadata fields such as:
//   - Transaction ID (if transaction is available)
//   - Fee amount
//   - Size in bytes
//   - IsCoinbase flag
//   - BlockIDs where the transaction appears
//   - Parent transaction hashes
//   - Status flags (Frozen, Conflicting, Locked)
//
// Returns "nil" if the Data object is nil.
func (d *Data) String() string {
	if d == nil {
		return "nil"
	}

	return fmt.Sprintf("{TxID: %s, ParentTxHashes: %v, BlockIDs: %v, Fee: %d, SizeInBytes: %d, IsCoinbase: %t, IsFrozen: %t, IsConflicting: %t, IsLocked: %t, LockTime: %d}",
		func() string {
			if d.Tx == nil {
				return "nil"
			}

			return d.Tx.TxIDChainHash().String()
		}(),
		d.TxInpoints,
		d.BlockIDs,
		d.Fee,
		d.SizeInBytes,
		d.IsCoinbase,
		d.Frozen,
		d.Conflicting,
		d.Locked,
		d.LockTime)
}
