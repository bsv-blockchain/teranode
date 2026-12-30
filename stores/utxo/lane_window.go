package utxo

import (
	"context"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// LaneWindow is the stretch of records block assembly's restart reads: every record written since
// the window's start (the lanes design, "Job two: block assembly's restart"). At
// utxostore_laneMigration rows and lanes the reload loads the pool from it; at shadow the restart
// dry run reads it beside today's reload and only counts. Each store reads it by what it can bound a
// read with.
type LaneWindow struct {
	// From is the window's start: the cap grants' earliest hand-out (lane.CapGrant.HandedAt), before
	// or after the cap time, or the cap time (lane.Cap.Time), when the blockchain database first
	// stored a block at or above the cap height, when a lane is unknown or no grant has a hand-out
	// time. It is no later than the cap time when a lane is capped whole. Aerospike reads every record last updated at or after From.
	From time.Time

	// FromHeight is the window's start as a height: utxoset reads every tx_body row created at or
	// above it, and every row of tx_body_carry. Block assembly leaves it 0, every body still on disk.
	FromHeight uint32

	// Wants reports, from a record's own lane position, whether the reload may load it, so the store
	// decodes and returns its parents, reads an external transaction's file and, on utxoset, reads
	// the blocks it is mined in, only for such a record. The parents stored inline with a record are
	// fetched for every record. nil wants every record. It is not asked of a pagination record, a utxoset row with no
	// identity row, a conflict loser, a record mid create-first or a coinbase, which no reload loads.
	// It also returns the lane index's answer it decided by, which the store returns on the record
	// (LaneWindowRecord.Answer), so the reload judges the record by the one answer its parents were
	// read or left by.
	Wants func(position uint64) (want bool, answer lane.Answer)

	// SkipMissingExternal returns an external record whose file the external store does not have as
	// a Skip record carrying its hash, as utxo.MissingExternalSkipper's scan does, instead of failing
	// the read. Only Aerospike has external records.
	SkipMissingExternal bool

	// Only, when not empty, makes the store read just these transactions' records, by hash, instead
	// of the window. Each is built and returned as a window record is (Wants, SkipMissingExternal and
	// the parents included); a hash with no record comes back as a Missing record carrying its hash.
	// From and FromHeight are not read then.
	Only []chainhash.Hash
}

// LaneWindowRecord is one record a window read returned, with what the restart judges it by and,
// in Tx, what a reload loads from it.
type LaneWindowRecord struct {
	Hash chainhash.Hash
	// LanePosition is the record's own lane position, 0 for none.
	LanePosition uint64
	// CreatedAt is the record's creation time in Unix milliseconds, 0 if the store has none.
	CreatedAt int64
	// Conflicting is a record marked as having lost a double-spend.
	Conflicting bool
	// Coinbase is a coinbase record. Aerospike's reload skips every coinbase, and utxoset's returns one
	// off the main chain. In Phase 1 a coinbase usually takes a position no lane row lists; the dry
	// run counts such a coinbase apart, and judges one a row does take like any other record.
	Coinbase bool
	// Missing is a row of the window whose transaction has no record the reload would read:
	// utxoset's tx_body row with no tx_ident row, which the deep stamp deletes once a block is
	// settled, or whose transaction was first seen in a block.
	Missing bool
	// NotMaster is a record that is not a transaction's own: an Aerospike pagination record.
	NotMaster bool
	// Creating is an Aerospike record still mid create-first: its input spends are not confirmed, so
	// the unmined reload leaves it out until recovery finalizes it. Its parents are not read.
	Creating bool

	// Tx is the record as the unmined reload reads it, nil for a NotMaster or Missing record: its hash,
	// fee and size, creation time, lock flag, unmined_since (utxoset's off_chain_since), block IDs and
	// lane position. Its parents (TxInpoints) are read only when LaneWindow.Wants wants it and it is
	// neither a conflict loser nor a coinbase; otherwise TxInpoints is nil. Its Skip is set, with only
	// its hash, lane position, unmined_since and block IDs, for a record whose parents cannot be read
	// (an external record whose file is missing, with LaneWindow.SkipMissingExternal, or a record
	// stored without its inputs), as the unmined scan returns one.
	Tx *UnminedTransaction

	// ParentLanePositions is the record's copy of its parents' lane positions, one per distinct parent
	// in Tx.TxInpoints parent order, nil when the record has none.
	ParentLanePositions []uint64

	// ParentsNotCarried is set for a record whose parents were read and are more than the store
	// carries positions for (Aerospike's create leaves the parent position bin off above about
	// 116,500 distinct parents), so ParentLanePositions is nil by design rather than lost.
	ParentsNotCarried bool

	// Asked is set when the store asked LaneWindow.Wants about the record, and Answer is the lane
	// index's answer Wants gave.
	Asked  bool
	Answer lane.Answer
}

// LaneWindowStats is what a window read cost.
type LaneWindowStats struct {
	// Records is every record or row the read returned, Missing and NotMaster ones included.
	Records uint64
	// Bytes is the bytes of the values the read returned, as the store decoded them.
	Bytes uint64
	// External is Aerospike records whose inputs are in the external store, and ExternalRead those
	// of them whose file the read fetched: the ones LaneWindow.Wants wanted.
	External     uint64
	ExternalRead uint64
	// Duration is how long the read took.
	Duration time.Duration
}

// LaneLastUpdateReader is a store that can say when a record was last written, for the dry run's
// log lines about the records it disagrees on.
type LaneLastUpdateReader interface {
	LaneLastUpdate(ctx context.Context, hash chainhash.Hash) (time.Time, error)
}

// LaneWindowReader is a store that can read block assembly's restart window without a whole-store
// scan or a new index. fn is called with each batch from one goroutine at a time; it must not keep
// the slice. An error from fn stops the read and is returned. A record can come twice (utxoset, when a
// body partition drops during the read), so a caller that must not take one twice skips the repeat.
type LaneWindowReader interface {
	ReadLaneWindow(ctx context.Context, w LaneWindow, fn func([]LaneWindowRecord) error) (LaneWindowStats, error)
}
