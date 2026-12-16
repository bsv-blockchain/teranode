package utxoset

import (
	"context"
	"testing"
	"time"

	"github.com/bsv-blockchain/teranode/stores/utxo/pruner"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/stretchr/testify/require"
)

// The suite used to be opt-in behind UTXOSET_CONFORMANCE, because it failed while the store
// was incomplete and a permanently red package makes a real regression indistinguishable from
// the known gap. It passes now, so the gate is gone: it runs with everything else, and a
// failure means a regression rather than a to-do list.

// The store-agnostic conformance suite is this store's specification. The aerospike and sql
// stores are held to it, and the same invariants must hold here regardless of how radically the
// storage model differs underneath.
//
// Each subtest is named for the capability it pins, so a failure says what is missing rather
// than merely that something is. They all pass. This is a subset of what the sql store runs:
// the ConflictRecovery*, DeleteThenUnspend*, SetConflictingAfterCreate, AbsentRecordObservables
// and remaining SpendAndCreateMulti* suites take a plain utxo.Store but are not run against this
// store yet.
//
// Every subtest runs on a store whose network has NO chain checkpoints. The suite describes
// tip behaviour through the interface: it records and un-mines blocks at heights like 101 and
// 300, which the default mainnet parameters put at or below the highest checkpoint, where this
// store refuses an un-mine by design and writes the pair onto a block-carrying create's UTXOs
// at birth. With no checkpoint every height is the tip's regime, which is the one the suite is
// written for.
func TestConformance(t *testing.T) {
	parallelOnOwnDatabase(t)

	t.Run("Store", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)
		tests.Store(t, db)
	})

	t.Run("Spend", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)
		tests.Spend(t, db)
	})

	// AtomicSpends, not the PerInputSpends the sql and aerospike stores run: this store
	// spends all the inputs of one transaction in one database transaction, so a failed
	// spend leaves no partial spend and no dangling spender ref, and a replay of spends
	// already made answers success. tests.SpendModel gives the full reasoning; the
	// assertions differ in three subtests only.
	t.Run("PartialSpendRollback", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)
		tests.PartialSpendRollbackFor(t, db, tests.AtomicSpends)
	})

	t.Run("Freeze", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)
		tests.Freeze(t, db)
	})

	// Reassigning a frozen UTXO, the alert system's confiscation path. It is the one place a
	// UTXO's spending rules change under it, and this store holds the rules themselves rather
	// than a digest of them, so it needs hash_override to carry what the new output hashes to.
	t.Run("ReAssign", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)
		tests.ReAssign(t, db)
	})

	t.Run("SetMined", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)
		tests.SetMined(t, db)
		tests.SetMinedMissingRecord(t, db)
	})

	t.Run("Conflicting", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)
		tests.Conflicting(t, db)
	})

	t.Run("Restore", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)
		tests.Restore(t, db)
	})

	t.Run("UnspendIdempotent", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)
		tests.UnspendIdempotent(t, db)
	})

	t.Run("SetMinedWithSpent", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)
		tests.SetMinedWithSpent(t, db)
	})

	// The full round trip through the membership table: a longest-chain stamp settles the
	// transaction and moves it into tx_mined, MarkTransactionsOnLongestChain(false) moves it
	// back out with the mempool marker at the current tip, and (true) settles it again. It was
	// parked while only the outward move existed.
	t.Run("SetMinedUnminedSince", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)
		tests.SetMinedUnminedSince(t, db)
	})

	// The delete-at-height lifecycle: a transaction created unmined is recorded mined on the
	// longest chain, every output gets spent, and one Prune call at a far tip is expected to
	// make it unfindable. On this store that takes the stamp, which the pruner service drives
	// on its own worker through the Stamper interface, and which the shared case knows nothing
	// about. stampingPruner is the harness's stand-in for that worker: on Prune it drains every
	// stampable partition with a hand-built chain answer, moves the tip past stamped_at + undoMaxLife
	// and then runs the real Prune, which is how one call comes to satisfy a case whose drop
	// rule needs two conditions.
	t.Run("MinedThenSpendAllPrunes", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)

		svc, err := db.GetPrunerService()
		require.NoError(t, err)

		tests.MinedThenSpendAllPrunes(t, db, stampingPruner{Service: svc, store: db, t: t})
	})

	// The six SpendAndCreate entry points. The spec named them as ones this design should
	// enable, and they are the cross-store contract for the option C1's own-output UTXO guard
	// turns on: WithCreateOnly skips the spend phase, which is the path a mempool create takes
	// when the validator's CreateConflicting branch fires.
	//
	// The package's own spend_and_create_batch_test.go covers similar ground, but it is written
	// against this store's internals. These are written against the interface, which is what
	// makes them a contract rather than a second opinion.
	t.Run("SpendAndCreate", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)
		tests.SpendAndCreate(t, db)
	})

	t.Run("SpendAndCreateCreateOnly", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)
		tests.SpendAndCreateCreateOnly(t, db)
	})

	t.Run("CreateReturnsWrittenState", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)
		tests.CreateReturnsWrittenState(t, db)
	})

	t.Run("SpendAndCreateSpendOnly", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)
		tests.SpendAndCreateSpendOnly(t, db)
	})

	t.Run("SpendAndCreateTxExistsKeepsSpends", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)
		tests.SpendAndCreateTxExistsKeepsSpends(t, db)
	})

	t.Run("SpendAndCreateSpendErrorSurfacesPerInput", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)
		tests.SpendAndCreateSpendErrorSurfacesPerInput(t, db)
	})

	t.Run("SpendAndCreateInvalidOptions", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)
		tests.SpendAndCreateInvalidOptions(t, db)
	})

	// The conflict-resolution write-ahead log. Block assembly reads it once at startup and
	// replays whatever a crash left half-finished, so an intent that does not survive is a
	// conflict resolution that silently never completes.
	t.Run("ConflictWAL", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)
		tests.ConflictWAL(t, db)
	})

	// Crash recovery for that log: for each step boundary of the forward and reverse
	// conflict-resolution operations it rebuilds the on-disk state a SIGKILL would leave and
	// replays. It is the hardest suite here because the parent is MINED throughout, so every
	// read the driver makes on it -- its inputs, its spenders, its locked flag -- has to reach
	// tx_mined rather than the identity table.
	t.Run("ConflictWALCrashRecovery", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)
		tests.ConflictWALCrashRecovery(t, db)
	})

	// A reverse whose counter has no body keeps the winner, and does not demote it.
	t.Run("ReverseKeepsTheWinnerWhenTheCounterHasNoBody", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)
		tests.ReverseKeepsTheWinnerWhenTheCounterHasNoBody(t, db)
	})

	// The conflicting flag from the outside: GetSpend reports CONFLICTING on the UTXO, Get
	// reports it on the metadata, a spend of that UTXO fails with ErrTxConflicting, and the
	// contested parent names the child without becoming conflicting itself.
	t.Run("SetConflictingBehavior", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)
		tests.SetConflictingBehavior(t, db)
	})

	// The lock from the outside, and the round trip: OK, locked, a spend refused with
	// ErrTxLocked, unlocked, OK, and the same spend now accepted.
	t.Run("SetLockedBehavior", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)
		tests.SetLockedBehavior(t, db)
	})

	// The stuck-flag clear on the lock: left alone unmined, cleared once mined on the main chain,
	// and a move-back's lock written between the judgement and the clear is never undone.
	t.Run("StuckLockedFlag", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()

		tests.StuckLockedFlag(t, ctx, db)
	})

	t.Run("StuckLockedFlagByLaneRow", func(t *testing.T) {
		db, _ := newUncheckpointedLaneStore(t)

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()

		tests.StuckLockedFlagByLaneRow(t, ctx, db)
	})

	// Re-spending a UTXO with the SAME spending transaction is a no-op success, not a double
	// spend. Block validation replays a block it has already applied, and a store that raised
	// there could never re-apply one.
	t.Run("SpendIdempotent", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)
		tests.SpendIdempotent(t, db)
	})

	// The four ways a spend is refused, each with its own error, because the validator
	// behaves differently for each: a parent it has never seen, a claim about the UTXO that
	// does not match, a coinbase inside its maturity window, and a UTXO some other
	// transaction already took -- which must also name the transaction that took it.
	t.Run("SpendErrorTypes", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)
		tests.SpendErrorTypes(t, db)
	})

	// Not-found is a STATUS from GetSpend, never an error. A caller asking about an outpoint
	// the store does not hold is asking a legitimate question.
	t.Run("GetSpendNotFound", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)
		tests.GetSpendNotFound(t, db)
	})

	// Height zero is refused, because it is the unconfirmed sentinel throughout this store and
	// accepting it would make every maturity and retention test read true.
	t.Run("SetBlockHeightZero", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)
		tests.SetBlockHeightZero(t, db)
	})

	// The two halves of the block-state snapshot contract (issue 1443). The write side: one
	// SetBlockState and the snapshot and both single-field getters agree, because DAH and
	// maturity read the height directly and would otherwise freeze at a stale one. The read
	// side: a pair some single writer actually published, never one assembled from two loads,
	// which only shows up while a writer is mid-update.
	t.Run("SetBlockStateContract", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)
		tests.SetBlockStateContract(t, db)
	})

	t.Run("SetBlockStateSnapshotUnderConcurrency", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)
		tests.SetBlockStateSnapshotUnderConcurrency(t, db)
	})

	// Sanity used to be LEFT OUT everywhere: tests.go:739 built its spending transaction with
	// a zero-value bt.FeeQuote{}, which carries no fee types, so go-bt's ChangeToAddress
	// returned "feetype not found" and the require failed before any store was touched. Fixed
	// in the shared suite (bt.NewFeeQuote()), and this is the first store to turn it on.
	//
	// It covers a width nothing else here does: a thousand transactions created, each spent by
	// a child, and all thousand outpoints then asked about by name. That is the only scale in
	// the suite at which a statement whose cost is a function of the table rather than the
	// batch would show up as a stall rather than as a wrong answer.
	t.Run("Sanity", func(t *testing.T) {
		db, _ := newUncheckpointedStore(t)
		tests.Sanity(t, db)
	})
}

// stampingPruner is the harness's stand-in for the pruner service's stamp worker, for the
// shared MinedThenSpendAllPrunes case. It lives in the harness rather than as a hook in the
// shared test, because a hook there would put a stamp concept into a file that aerospike and
// sql also run, and neither has one.
//
// The chain answer names block 100 at height 1000, which is what the shared case records; every
// other height gets a filler id, which no row names.
type stampingPruner struct {
	pruner.Service

	store *Store
	t     *testing.T
}

func (p stampingPruner) Prune(ctx context.Context, _ uint32, hash string) (int64, error) {
	windows, err := p.store.listTxMinedWindows(ctx)
	require.NoError(p.t, err)
	require.NotEmpty(p.t, windows)

	tip := stampThrough(p.t, p.store, ctx, windows[len(windows)-1].window, map[uint32]uint32{1000: 100})

	dropAt := tip + p.store.stampMargin() + p.store.undoMaxLife()
	require.NoError(p.t, p.store.SetBlockHeight(dropAt))

	return p.Service.Prune(ctx, dropAt, hash)
}

// BenchmarkConformance is the shared suite's own benchmark: create, spend, unspend, delete,
// through the interface, one round per iteration.
//
// It is a benchmark rather than a test, so it needs its own top-level function -- t.Run cannot
// give it a *testing.B -- and `go test` without -bench does not run it at all. That is the
// -short skip the task asked for, provided by the toolchain rather than by a guard here, so
// nothing about it lengthens an ordinary run. Measured on the container instance at 3.0 ms per
// round, so it is cheap enough to keep.
func BenchmarkConformance(b *testing.B) {
	db, _ := benchStore(b)

	tests.Benchmark(b, db)
}
