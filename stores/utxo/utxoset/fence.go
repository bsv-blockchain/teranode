package utxoset

import (
	"context"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// THE FENCE. Below stamp_fence, containment is read-only: the stamp has raised the fence and
// deleted the partition's losing rows in one transaction, so from the moment a writer can see the
// raised fence, a row that exists below it is a winner and a row that does not exist is not
// (invariant I3). Nothing may add a row on the longest chain there, and nothing may delete one.
//
// Four writers take the fence lock SHARED before any containment write: the block-path create,
// record mined, the un-mine and Unspend. Record mined, the un-mine and Unspend take it as the
// first statement of their transaction. The block-path create, the below-checkpoint netted write
// included, takes its transaction locks first and the fence after them: a writer that held the
// fence while it waited on a transaction lock would deadlock with a writer that holds that lock
// and queues for the fence behind the stamp. Shared holders do not block each other.
//
// The stamp's first step takes it EXCLUSIVE for one short transaction, so once granted every
// earlier containment write has committed and its loser scan is exact. A transaction-level
// advisory lock is released at commit or rollback, so it cannot leak. The writer then reads the
// fence in a separate statement after the lock is granted: the store runs at read committed,
// under which a read folded into the lock statement would see the fence as it was before the
// lock was granted.
//
// Spends never take it. Neither does the unmined create, mark-on or mark-off: none of them
// writes containment.
//
// Every fenced decision below is judged after the lock is granted and the fence is read. The
// dropped test comes first: "dropped" means the height is below the dropped floor, "fenced"
// means at or above it and below the fence.

// fenceState is what a writer sees after taking the fence lock shared.
type fenceState struct {
	droppedFloor uint32 // a HEIGHT: 288 x the stored partition number
	fence        uint32 // a HEIGHT
}

// dropped reports whether height h is in a partition that has been dropped.
func (f fenceState) dropped(h uint32) bool { return h < f.droppedFloor }

// fenced reports whether height h is below the fence and not dropped.
func (f fenceState) fenced(h uint32) bool { return h >= f.droppedFloor && h < f.fence }

// takeFenceShared takes the fence lock shared, as its own statement, then reads the fence.
func (s *Store) takeFenceShared(ctx context.Context, dbTx pgx.Tx) (fenceState, error) {
	if _, err := dbTx.Exec(ctx, `SELECT pg_advisory_xact_lock_shared($1, $2)`, int32(fenceLockKey1), int32(fenceLockKey2)); err != nil {
		return fenceState{}, errors.NewStorageError("[utxoset][fence] take shared", err)
	}

	floors, err := readFloors(ctx, dbTx)
	if err != nil {
		return fenceState{}, err
	}

	return fenceState{droppedFloor: floors.DroppedFloor, fence: floors.StampFence}, nil
}

// fenceFor is the fence a containment write runs under: the one the caller holds, when it
// holds one, and otherwise the fence this transaction takes shared.
func (s *Store) fenceFor(ctx context.Context, dbTx pgx.Tx, held *fenceState) (fenceState, error) {
	if held != nil {
		return *held, nil
	}

	return s.takeFenceShared(ctx, dbTx)
}

// holdFence takes the fence lock shared in a transaction of its own and returns the fence it
// read and the release that ends that transaction. Its connection is held while the caller's
// other transactions run on other connections, so at most a quarter of the pool may be held this
// way at once (fenceHolderSlots), and those transactions never wait for a second connection.
// While the stamp is queued for the exclusive lock, other transactions waiting to take it shared
// can still fill the pool; the stamp's lock_timeout (fenceLockTimeout) ends that wait.
func (s *Store) holdFence(ctx context.Context) (fenceState, func(), error) {
	slots := s.fenceHolderSlots()

	select {
	case slots <- struct{}{}:
	case <-ctx.Done():
		return fenceState{}, nil, errors.NewStorageError("[utxoset][fence] wait to hold shared", ctx.Err())
	}

	dbTx, err := s.pool.Begin(ctx)
	if err != nil {
		<-slots

		return fenceState{}, nil, errors.NewStorageError("[utxoset][fence] begin hold", err)
	}

	fence, err := s.takeFenceShared(ctx, dbTx)
	if err != nil {
		endFenceHold(ctx, dbTx)
		<-slots

		return fenceState{}, nil, err
	}

	release := func() {
		endFenceHold(ctx, dbTx)
		<-slots
	}

	return fence, release, nil
}

// fenceReleaseTimeout bounds the rollback that ends a fence hold.
const fenceReleaseTimeout = 5 * time.Second

// endFenceHold rolls back a fence-holding transaction, even after the caller's context has ended,
// but for no longer than fenceReleaseTimeout. A rollback that fails closes the connection, which
// ends the transaction on the server.
func endFenceHold(ctx context.Context, dbTx pgx.Tx) {
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), fenceReleaseTimeout)
	defer cancel()

	_ = dbTx.Rollback(releaseCtx)
}

// fenceHolderSlots is the semaphore holdFence takes a slot of: a quarter of the pool, at least one.
func (s *Store) fenceHolderSlots() chan struct{} {
	s.fenceHoldersOnce.Do(func() {
		s.fenceHolders = make(chan struct{}, max(1, int(s.pool.Config().MaxConns)/4))
	})

	return s.fenceHolders
}

// fencedRowsSQL counts the caller's transaction ids that have a row for one block. The height
// is a scalar, so the planner reads one partition: a point read reached only by a replay or a
// deep fork block.
const fencedRowsSQL = `
SELECT count(*) FROM tx_mined m
 WHERE m.txid = ANY($1::bytea[])
   AND m.mined_height = $2::int
   AND m.block_id = $3::int`

// fencedRowCount is the one count the three fenced decisions come from. n distinct ids in the
// call: a count of n means every row exists, zero means none does, anything between is a mixed
// batch, which is always the boundary error. A mixed batch is never split into a part that
// succeeds and a part that fails, because a half-applied record-mined call is exactly the state
// the mined-status worker cannot recover from.
func fencedRowCount(ctx context.Context, q querier, txids [][]byte, height, blockID uint32) (int64, error) {
	var n int64

	if err := q.QueryRow(ctx, fencedRowsSQL, txids, int32(height), int32(blockID)).Scan(&n); err != nil { //nolint:gosec // heights and ids fit int32
		return 0, errors.NewStorageError("[utxoset][fence] count rows below the fence", err)
	}

	return n, nil
}

// boundaryError is the refusal of a containment write that would change a stamped partition.
// The design asks for one named error code that crosses gRPC so the receiver can tell it from
// a storage error and escalate; that code, and the escalation, belong with the cross-service
// half of the boundary and are not built here. Until then it is a storage error carrying a
// fixed token, counted by the site that raised it.
func boundaryError(site, format string, args ...any) error {
	boundaryRefusals.WithLabelValues(site).Inc()

	return errors.NewStorageError("[utxoset][boundary][%s] "+format, append([]any{site}, args...)...)
}

var (
	boundaryRefusals = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "utxoset_boundary_refusals_total",
		Help: "Containment writes refused because they would add or delete a row in a partition the stamp has fenced, by site",
	}, []string{"site"})

	// fenceNoops counts the quiet outcomes below the fence: an off-chain insert not made, an
	// un-mine of rows that do not exist, and a write skipped in a dropped partition. Each returns
	// success so that a deep fork block's mined status can settle instead of retrying for ever.
	fenceNoops = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "utxoset_fence_noops_total",
		Help: "Containment writes below the fence that were skipped and returned success, by kind",
	}, []string{"kind"})

	createAheadOfTip = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_create_ahead_of_tip_total",
		Help: "Block-path creates applying a block more than 287 heights above the store's height, which the partition drop rule assumes never happens",
	})

	unspendRepaired = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_unspend_repaired_total",
		Help: "UTXOs restored from a (0,0) undo copy with the pair of their one surviving containment row below the fence",
	})
	unspendRepairNoSource = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_unspend_repair_no_source_total",
		Help: "Unspend calls rolled back because a (0,0) undo copy had no containment row below the fence and no identity row",
	})
	unspendRepairAmbiguous = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_unspend_repair_ambiguous_total",
		Help: "Unspend calls rolled back because a (0,0) undo copy had more than one containment row below the fence",
	})

	lookupTier2Keys = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "utxoset_lookup_tier2_keys_total",
		Help: "Transactions sent to the second read tier, by the trigger that sent them",
	}, []string{"trigger"})
	lookupTier2Answered = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_lookup_tier2_answered_total",
		Help: "Transactions the second read tier answered with a containment row below the lookup floor",
	})
	lookupTier2Empty = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_lookup_tier2_empty_total",
		Help: "Transactions the second read tier found no containment row for",
	})
	lookupI1Violations = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_lookup_i1_violations_total",
		Help: "A UTXO or undo copy at (0,0) with no identity row and no containment row in one snapshot: nothing can ever stamp it",
	})

	preserveNoSource = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_preserve_no_source_total",
		Help: "Parents named for preservation with no containment row, no identity row, no live UTXO and no undo copy; the retention arithmetic has a hole",
	})
	preserveWaiting = promauto.NewCounter(prometheus.CounterOpts{
		Name: "utxoset_preserve_waiting_total",
		Help: "Parents named for preservation whose only containment row is in a partition the stamp has not completed, retried next cycle",
	})
)
