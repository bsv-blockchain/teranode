// Package sql implements the blockchain.Store interface using SQL database backends.
// It provides concrete SQL-based implementations for all blockchain operations
// defined in the interface, with support for different SQL engines.
//
// This file implements the StoreBlock method and its supporting functions, which
// handle the critical operation of persisting new blocks to the blockchain database.
// The implementation includes chain work calculation, block height validation,
// special handling for the genesis block, and maintenance of the blockchain state.
// It also manages caching to ensure optimal performance while maintaining data consistency.
package sql

import (
	"context"
	"database/sql"
	"reflect"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockchain/work"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/tracing"
	"github.com/bsv-blockchain/teranode/util/usql"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/lib/pq"
	"modernc.org/sqlite"
)

const errBlockAlreadyExistsInDB = "block already exists in the database: %s"

// StoreBlock persists a new block to the database and updates chain state.
// This implements the blockchain.Store.StoreBlock interface method.
//
// This method is the cornerstone of blockchain persistence in Teranode, serving as the
// critical path for extending the blockchain with new blocks. It's responsible for
// maintaining blockchain integrity and consensus while supporting high-throughput block
// processing in BSV's unlimited scaling architecture.
//
// The implementation follows a sophisticated multi-stage approach:
//
// 1. Concurrency Management:
//   - Uses a mutex to ensure thread-safety during block insertion
//   - Prevents race conditions that could compromise blockchain integrity
//   - Particularly important during chain reorganizations or parallel block processing
//
// 2. Block Validation and Positioning:
//   - Validates the block's structure and relationship to existing blocks
//   - Handles special cases like genesis blocks with zero previous values
//   - Enforces BIP34 compliance by validating coinbase height encoding
//   - Calculates the block's position in the blockchain (height)
//
// 3. Consensus Determination:
//   - Computes cumulative proof-of-work by adding block's work to previous total
//   - Uses the work calculator to derive work from difficulty bits (nBits)
//   - Maintains the chain with highest cumulative work as the valid blockchain
//
// 4. Database Persistence:
//   - Persists block data, transactions, and metadata atomically
//   - Uses database-specific optimizations for PostgreSQL and SQLite
//   - Handles constraint violations and other database errors gracefully
//   - Extracts miner information from coinbase transactions for analytics
//
// 5. Cache Management:
//   - Updates the in-memory caches for optimized future access
//   - Invalidates affected caches during chain reorganizations
//   - Maintains cache consistency with database state
//
// 6. Optional Processing:
//   - Supports functional options pattern for flexible behavior modification
//   - Handles flags for mined status and subtree processing
//
// In Teranode's high-throughput architecture, this method is designed to efficiently
// process blocks at scale while maintaining strict blockchain validation rules and
// ensuring consistent behavior across different database backends.
//
// This method is thread-safe and can be called concurrently from multiple goroutines.
// It uses database transactions to ensure atomicity of the block storage operation and
// maintains cache consistency through strategic invalidation when necessary.
//
// Parameters:
//   - ctx: Context for the database operation, allowing for cancellation and timeouts
//   - block: The complete block structure to be stored, including header and transactions
//   - peerID: Identifier of the peer that provided this block, used for tracking and diagnostics
//   - opts: Optional parameters using the functional options pattern to modify storage behavior,
//     such as marking blocks as mined or enabling subtree processing
//
// Returns:
//   - uint64: The unique database ID assigned to the stored block, used for referencing
//     the block in subsequent operations
//   - uint32: The height of the block in the blockchain
//   - error: Any error encountered during the operation, specifically:
//   - ValidationError for blocks that violate consensus rules (e.g., invalid coinbase height)
//   - BlockAlreadyExistsError for duplicate block submissions
//   - StorageError for database failures
//   - ProcessingError for internal processing failures
//
// On PostgreSQL a fork block that cannot get a row lock within forkLockTimeout gives up
// slowPathMu and tries again after forkLockRetryDelay, until ctx ends. See
// forkLockWaitError.
func (s *SQL) StoreBlock(ctx context.Context, block *model.Block, peerID string, opts ...options.StoreBlockOption) (uint64, uint32, error) {
	ctx, _, deferFn := tracing.Tracer("sql").Start(ctx, "sql:StoreBlock")
	defer deferFn()

	for attempt := 1; ; attempt++ {
		id, height, err := s.storeBlockAttempt(ctx, block, peerID, opts...)

		lockWait, waited := err.(*forkLockWaitError) //nolint:errorlint // storeBlockAttempt returns it unwrapped
		if !waited {
			return id, height, err
		}

		if attempt == 1 || attempt%forkLockWarnEvery == 0 {
			s.logger.Warnf("[StoreBlock][%s] fork block could not lock a row within %s on attempt %d, retrying in %s without slowPathMu: %v",
				block.Hash().String(), forkLockTimeout, attempt, forkLockRetryDelay, lockWait.cause)
		}

		select {
		case <-ctx.Done():
			return 0, height, errors.NewStorageError("[StoreBlock][%s] fork block gave up after %d attempts to lock its rows: %v", block.Hash().String(), attempt, lockWait.cause, ctx.Err())
		case <-time.After(forkLockRetryDelay):
		}
	}
}

const (
	// forkLockTimeout bounds each lock wait in the fork path's transaction on PostgreSQL.
	// Normal holders of those rows (another chain write, or an update of mined_set,
	// persisted_at or processed_at) hold them for milliseconds, so a longer wait is almost
	// always a walk without slowPathMu. PostgreSQL's deadlock_timeout defaults to 1 s, so
	// when the fork is the first of the two to wait, it gives up through this bound before
	// deadlock detection runs. When the walk waits first, PostgreSQL can still abort the
	// walk as the deadlock victim, and the walk's own retry runs it again.
	forkLockTimeout = 500 * time.Millisecond
	// forkLockRetryDelay is how long a fork block that gave up a lock wait leaves
	// slowPathMu free before it tries again. The fork holds the chain-write row for up to
	// forkLockTimeout of each round, so the longer this is the less often a walk meets it
	// at its chain-write check and rolls back.
	forkLockRetryDelay = time.Second
	// forkLockWarnEvery logs one retry in this many, about one line every 45 s.
	forkLockWarnEvery = 30
)

// forkLockTimeoutStatement sets forkLockTimeout for the rest of one transaction. It is a
// literal rather than formatted from forkLockTimeout so no SQL is built at run time;
// TestForkLockTimeoutStatementMatchesTheTimeout keeps the two in step.
const forkLockTimeoutStatement = `SET LOCAL lock_timeout = '500ms'`

// forkLockWaitError is the fork path's transaction giving up a lock wait after
// forkLockTimeout (55P03, lock_not_available).
//
// A full on_main_chain walk on PostgreSQL runs without slowPathMu and holds a row lock on
// every blocks row its UPDATEs change until it commits, up to migrationFullRebuildTimeout
// (30 min). A fork block's reconcile that reaches such a row would wait there while it
// holds slowPathMu, and every later StoreBlock, extends included, would wait behind it.
// With the bound, StoreBlock releases slowPathMu and runs the whole attempt again, so
// extends keep being stored while the fork block retries. It retries until it stores,
// fails with an error other than a lock wait, or its caller's context ends. Block
// validation's non-optimistic store gives AddBlock 30 s, so there a fork block that meets
// a longer walk fails and is stored when offered again. Callers that pass their own
// context (the optimistic add, quick validation's commit, block assembly's mined block)
// keep retrying until the walk commits, without slowPathMu. The invalid-block store takes
// no chain-write lock and runs no reconcile, so a walk never holds it.
//
// It neither unwraps to the driver error nor says "timeout" in its message, so RetryTx
// treats it as not retriable and returns at once rather than retrying under slowPathMu,
// and the pool's circuit breaker does not count it as a failure.
type forkLockWaitError struct {
	cause error
}

func (e *forkLockWaitError) Error() string {
	return "fork block gave up waiting for a row lock"
}

// isLockNotAvailable reports whether err is PostgreSQL's 55P03, lock_not_available.
func isLockNotAvailable(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == usql.PgErrLockNotAvailable
	}

	var pqErr *pq.Error
	if errors.As(err, &pqErr) {
		return string(pqErr.Code) == usql.PgErrLockNotAvailable
	}

	return false
}

// storeBlockAttempt is one StoreBlock attempt under slowPathMu. It returns a
// *forkLockWaitError, unwrapped, when the fork path gave up a lock wait and committed
// nothing.
func (s *SQL) storeBlockAttempt(ctx context.Context, block *model.Block, peerID string, opts ...options.StoreBlockOption) (uint64, uint32, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Apply options
	storeBlockOptions := options.StoreBlockOptions{}
	for _, opt := range opts {
		opt(&storeBlockOptions)
	}

	// Acquire slowPathMu for the duration of every StoreBlock attempt. An attempt that
	// releases it early has committed nothing (see forkLockWaitError). The cost is
	// one uncontended mutex acquire on the common path; the benefit is that
	// the read of preBestHash, the INSERT, the maxBlockID CAS, and any
	// post-INSERT classification all observe a serialized view of the chain.
	//
	// Without this lock, two concurrent same-parent extensions can both read
	// the same cached preBestHash, both compute onMainChain=true, both INSERT
	// rows with on_main_chain=true, and both succeed at the maxBlockID CAS in
	// sequence — leaving two flagged siblings at the same height. The CAS
	// only proves "I am at the head of the ID sequence", not "I have the
	// chain_work tiebreak best": canonical selection is by chain_work DESC,
	// id ASC, so a CAS-winning sibling can still be the loser.
	// Serializing forces the second writer to observe the first's row as the
	// new best, which makes its onMainChain calculation false (parent !=
	// preBestHash anymore), routes it through the slow-path classifier, and
	// reconciles correctly.
	s.slowPathMu.Lock()
	defer s.slowPathMu.Unlock()

	// Capture the best block hash before insert. Used for:
	//   1. Reorg detection after insert
	//   2. Determining whether to set on_main_chain = true directly in the INSERT
	//      (avoids a post-insert UPDATE for the common extend-chain case)
	// getBestBlockID is cached, so this is essentially free. The reorg-case
	// reconciliation does not depend on the caller's pre-best snapshot —
	// reconcileOnMainChain re-reads the actual best in the fork transaction,
	// in the same statement that applies the diff, so it cannot race a
	// concurrent fast-path insert.
	var preBestHash *chainhash.Hash
	{
		var preBestErr error
		_, preBestHash, preBestErr = s.getBestBlockID(ctx)
		if preBestErr != nil {
			s.logger.Warnf("StoreBlock: failed to get pre-insert best block ID: %v", preBestErr)
		}
	}

	// A block is on the main chain at insert time if it extends the current best block.
	// If preBestHash is nil (empty DB, or getBestBlockID failed) we insert as false and
	// let rebuildOnMainChainFlag correct it (genesis case, or startup recovery).
	// Invalid blocks are never on the main chain.
	onMainChain := !storeBlockOptions.Invalid &&
		preBestHash != nil &&
		block.Header.HashPrevBlock != nil &&
		*block.Header.HashPrevBlock == *preBestHash

	// Raise the guard before the INSERT and hold it for the whole attempt: always on a node
	// running the forked-set route, and only for a non-extend on every other node.
	//
	// On a forked-set node a common extend needs it too. The INSERT writes on_main_chain =
	// true atomically, which is true of the row and false of the classification: the INSERT
	// can write true for a block that the chain_work tiebreak below then places on a fork,
	// and a concurrent StoreBlock can advance maxBlockID past this id while that is being
	// decided. In that window the row exists, says true, sits at or below maxBlockID, and
	// is absent from the forked set, so the in-memory route answers "on the main chain" for
	// a fork block with no query. Absence from the forked set is positive proof on that
	// route, so a gap in the guard is a false positive rather than a wasted query.
	//
	// On every other node the guard stays where it was. mainChainRebuilding is not read
	// only by the forked-set route: checkBlockIsInCurrentChainSQL and the other
	// on_main_chain readers use it to choose between their indexed flag lookup and a
	// flag-free walk, which for CheckBlockIsInCurrentChain is a parent_id CTE from the tip
	// down to the queried id. Raising it on every extend would move those readers onto the
	// walk for the length of every StoreBlock, on nodes that gain nothing from it, because
	// the window it closes is only unsafe on the forked-set route. An SQL-route reader in
	// that window reads the same true flag it has always read, and slowPathMu is what keeps
	// that case from arising, per Case 1 below.
	//
	// The forked-set node does pay that cost on those other readers. That is the trade the
	// route asks for, and it is scoped to the nodes that opted into the route.
	guardWholeAttempt := s.useInMemoryChainCheck || !onMainChain
	if guardWholeAttempt {
		s.mainChainRebuilding.Add(1)
		defer s.mainChainRebuilding.Add(-1)
	}

	// A non-extend runs reconcileOnMainChain, which can move chain membership. A walk
	// running without slowPathMu may have read its rows before that commits, so note the
	// write, before slowPathMu drops, and let the walk run again. Only a reconcile that
	// changed a row and reached the commit is noted: a fork block that does not take the
	// tip, and an invalid record, which skips the reconcile, add a row the walk's snapshot
	// cannot see and change none it can. An extend's INSERT is the same. A transaction that
	// failed before its commit moved nothing, so a BEGIN failure, a duplicate INSERT, a
	// SQLITE_BUSY, a failed reconcile or a cancelled context is not noted. A failed commit
	// is, because a commit error does not prove nothing committed.
	//
	// The note carries the height just above the fork point of the old and new best
	// blocks, found by parent_id alone, or the lowest row the reconcile changed when that
	// is lower. The rows changed are not enough on their own: with stale flags the best
	// chain can have changed below all of them. A block that does not take the tip moves
	// no block's membership at all.
	var (
		membershipMoved bool
		movedFloor      int64
	)

	if !onMainChain {
		defer func() {
			if membershipMoved {
				s.noteOnMainChainWrite(movedFloor)
			}
		}()
	}

	// The fork path writes the row and repairs on_main_chain in ONE transaction, so a
	// failure between them cannot leave a committed block carrying a flag nothing will
	// revisit. The reconciliation walks at least reconcileMaxDepth blocks and on down to
	// the fork point, and a reorg adds the parent_id walk reorgForkFloor runs, so the
	// transaction grows with the fork's depth but not with the size of the blocks: it
	// touches block rows only, never transactions or coins.
	//
	// The common extend keeps its single auto-committed INSERT, which already writes the
	// correct flag and needs no repair. A block's lane map rows are not written here: block
	// validation's mined step inserts them after the block is stored.
	var (
		newBlockID    uint64
		parentID      uint64
		height        uint32
		storedInvalid bool
		reconcileErr  error
		err           error
	)

	if onMainChain {
		newBlockID, height, _, storedInvalid, parentID, err = s.storeBlock(ctx, s.db, block, peerID, storeBlockOptions, onMainChain)
		if err != nil {
			return 0, height, s.typedStoreBlockError(err, block)
		}
	} else {
		// Read the best block before the insert, so the new row cannot be its own best.
		// slowPathMu, held for the whole call, keeps this process from moving it before
		// the insert; reading inside the transaction while storeBlock reads its parent on
		// another connection deadlocks SQLite. Under chain write locking it is read again
		// in the transaction, for the other processes.
		var bestHeight uint32
		if !storeBlockOptions.Invalid {
			if bestErr := s.readBestValidHeight(ctx, s.db, &bestHeight); bestErr != nil {
				return 0, 0, errors.NewStorageError("[%s] failed to read the best block height for the checkpoint fork rule", block.Hash().String(), bestErr)
			}
		}

		if s.forkBestReadHook != nil {
			s.forkBestReadHook()
		}

		// RetryTx keeps the pool's retry and circuit-breaker behaviour, but retries
		// the whole transaction rather than one statement: a statement that fails
		// inside a PostgreSQL transaction aborts it, so only a fresh BEGIN can retry.
		//
		// The closure returns driver errors unwrapped. RetryTx classifies them by
		// concrete type (SQLSTATE, SQLite result code), and a teranode error keeps
		// only the message, so wrapping first would hide SQLITE_LOCKED or a 40001
		// from it. The errors are typed after RetryTx returns.
		forkTx := func(tx *sql.Tx) error {
			var storeErr error

			reconcileErr = nil

			// Bound every lock wait below, so a row held by a walk without slowPathMu
			// cannot keep this transaction, and slowPathMu with it, waiting; see
			// forkLockWaitError. It changes no data, so lockChainWrites below is still
			// the first statement a walk can see.
			if s.engine == util.Postgres {
				if _, storeErr = tx.ExecContext(ctx, forkLockTimeoutStatement); storeErr != nil {
					return storeErr
				}
			}

			// First, so a walk in any process sees the reconcile below; see
			// chainWriteStateKey. A block stored as invalid skips the reconcile and
			// moves no membership, so it takes no lock: otherwise a peer could keep
			// rolling the walk back with blocks that change nothing it can see.
			if !storeBlockOptions.Invalid {
				if storeErr = s.lockChainWrites(ctx, tx); storeErr != nil {
					return storeErr
				}

				// slowPathMu keeps this process's writes off the best block, but another
				// process can move it until this transaction holds the chain write lock. With
				// the lock, read it again here, under the lock and before the insert.
				if s.chainWriteLocking() {
					if storeErr = s.readBestValidHeight(ctx, tx, &bestHeight); storeErr != nil {
						return storeErr
					}
				}
			}

			newBlockID, height, _, storedInvalid, parentID, storeErr = s.storeBlock(ctx, tx, block, peerID, storeBlockOptions, onMainChain)
			if storeErr != nil {
				return storeErr
			}

			// An invalid row is written with on_main_chain=false and best_block only
			// selects valid rows, so the reconciliation can neither fix nor be fixed
			// by it. Skipping it keeps the invalid record from depending on a
			// statement that could only fail it.
			if storedInvalid {
				return nil
			}

			// Only a block that does not extend the best block can fork below a
			// checkpoint the best chain has passed; one that extends it sits above
			// every such checkpoint. Checked here, in the insert's transaction, so a
			// tip that passed the checkpoint while the block was being validated is
			// still seen.
			if forkErr := s.rejectForkBelowPassedCheckpoint(block.Hash(), height, bestHeight); forkErr != nil {
				return forkErr
			}

			reconcile := func() (bool, int64, error) {
				changed, floor, err := s.reconcileOnMainChainRows(ctx, tx)
				if err != nil || changed == 0 {
					return changed > 0, floor, err
				}

				// The rows the reconcile changed are not the whole of what moved: with stale
				// flags the best chain can have changed below the lowest of them. Note the
				// fork point too, whichever is lower.
				forkFloor, err := s.reorgForkFloor(ctx, tx, newBlockID)
				if err != nil {
					return true, noRepairFloor, err
				}

				if forkFloor == noRepairFloor {
					return true, noRepairFloor, nil
				}

				return true, lowerRepairFloor(floor, forkFloor), nil
			}

			if s.reconcileHook != nil {
				// A test's stand-in cannot say what it changed, so count it as a change that
				// cannot name a floor.
				reconcile = func() (bool, int64, error) { return true, noRepairFloor, s.reconcileHook() }
			}

			var (
				moved bool
				floor int64
			)

			moved, floor, reconcileErr = reconcile()
			if reconcileErr == nil && moved {
				// RetryTx commits next. Kept true if that commit fails, and across a retry
				// whose earlier commit may have landed before it reported the error. A retry
				// reaches this line only when the earlier attempt did not commit: if it had,
				// the retry's INSERT would fail on ux_blocks_hash first. So the latest floor
				// is the one that describes the committed rows.
				membershipMoved = true
				movedFloor = floor
			}

			return reconcileErr
		}

		err = s.db.RetryTx(ctx, nil, func(tx *sql.Tx) error {
			txErr := forkTx(tx)
			if isLockNotAvailable(txErr) {
				return &forkLockWaitError{cause: txErr}
			}

			return txErr
		})

		if lockWait, ok := err.(*forkLockWaitError); ok { //nolint:errorlint // RetryTx returns the closure's error unchanged
			return 0, height, lockWait
		}

		if err != nil {
			// Label the error as the reconciliation's only when it is the very value the
			// reconciliation returned. RetryTx hands back the closure's error unchanged, but
			// it can also fail after a failed reconciliation attempt and before the next one
			// runs: the next BEGIN can fail, or the context can be cancelled during the
			// backoff. A flag set before the reconciliation would still be set then, and
			// would send whoever chases a connection failure to the reconciliation query.
			if reconcileErr != nil && sameError(err, reconcileErr) {
				var typedErr *errors.Error
				if errors.As(err, &typedErr) {
					return 0, height, err
				}

				return 0, height, errors.NewStorageError("StoreBlock: reconcileOnMainChain", err)
			}

			return 0, height, s.typedStoreBlockError(err, block)
		}
	}

	// Cache the timestamp only once the row is committed. Doing it inside storeBlock
	// let a rolled-back fork attempt leave an entry with no row behind it, which the
	// next block's median-time-past would then read.
	if !storedInvalid {
		s.blockTimestampCache.Add(newBlockID, parentID, block.Header.Timestamp)
	}

	// Reset response cache to invalidate cached best block ID and headers
	s.ResetResponseCache()

	if s.storedHook != nil {
		s.storedHook()
	}

	// The block is now committed under newBlockID; drop any reservation so the
	// in-memory map does not grow and future AssignBlockID calls resolve via the
	// blocks table.
	s.blockIDReservations.Delete(*block.Hash())

	// Drop the durable reservation too (best-effort): the committed blocks row is
	// now authoritative, so AssignBlockID's committed-check (blockIDByHash) takes
	// priority over the reservations table regardless. A failure here is harmless —
	// the row is redundant and the age-based sweep will reclaim it — so log and do
	// not fail the (already-committed) StoreBlock.
	//
	// A block stored without an id has no reservation to drop: storeBlock refused it if one
	// existed (refuseUnfinishedQuickValidation), so that read takes this statement's place
	// and the path makes as many statements as before. A reservation taken between that read
	// and the commit lapses with the age-based sweep.
	if storeBlockOptions.ID != 0 || height == 0 {
		if _, err := s.db.ExecContext(ctx, `DELETE FROM block_id_reservations WHERE hash = $1`, block.Hash()[:]); err != nil {
			s.logger.Warnf("[StoreBlock][%s] failed to delete durable block-id reservation (harmless, sweep will reclaim): %v", block.Hash().String(), err)
		}
	}

	// Fast path: the block was inserted with onMainChain=true (its parent is the
	// pre-insert best block) AND we won the race for the highest ID. In this
	// case we can skip the post-insert getBestBlockID query entirely — the new
	// block is necessarily the new best (its chain_work is strictly greater
	// than its parent, which was the previous best). This halves the Postgres
	// round-trips per StoreBlock call during sequential seeding / catch-up.
	//
	// The maxBlockID.CompareAndSwap guards against a concurrent writer: if we
	// are not the highest ID, another StoreBlock inserted while we were mid-op
	// and we must fall through to the slow path for authoritative classification.
	//
	// We prime the getBestBlockID cache with our identity so the next caller's
	// pre-insert lookup is a cache hit (no DB round-trip). Begin() is called
	// after ResetResponseCache() so the captured generation matches current; a
	// concurrent invalidation between Begin and Set is still safe (the Set is a
	// no-op under generational tracking).
	if onMainChain && s.maxBlockID.CompareAndSwap(newBlockID-1, newBlockID) {
		// Defensive symmetry with slow-path Case 3 at line 218: the CAS above
		// already advanced maxBlockID from newBlockID-1 to newBlockID, so this
		// call is a no-op under the max-CAS loop in updateMaxBlockID. Kept
		// explicit so the intent ("the new tip is maxBlockID") is identical to
		// the slow path and survives future refactors of the race-detection gate.
		s.updateMaxBlockID(newBlockID)

		cacheID := chainhash.HashH([]byte("getBestBlockID"))
		cacheOp := s.responseCache.NewOp(cacheID)
		cacheOp.Set(bestBlockIDResult{id: uint32(newBlockID), hash: block.Hash()}, s.cacheTTL)

		return newBlockID, height, nil
	}

	// Slow path — classifier for fork/reorg/orphan insertions, or concurrent-
	// writer races where onMainChain was true but we lost the maxBlockID race.
	postBestCtx, postBestCancel := context.WithTimeout(context.Background(), rebuildOffChainSetTimeout)
	defer postBestCancel()
	postBestID, _, bestErr := s.getBestBlockID(postBestCtx)
	if bestErr != nil {
		s.logger.Errorf("StoreBlock: failed to get best block ID: %v", bestErr)

		// The row is committed whatever this query did. Falling off the end of the chain
		// here left maxBlockID below the id just written, and CheckBlockIsInCurrentChain
		// drops an id above that bound as allocated-but-uncommitted. That is a FALSE
		// NEGATIVE on a committed block, and checkOldBlockIDs escalates a negative into a
		// PERMANENT ValidateBlock invalidation; nothing undoes it until the two-minute
		// background refresh happens to run.
		//
		// Advancing the bound alone would trade that for the opposite defect. Without
		// postBestID we cannot tell which of Cases 1-3 applies, so the committed block may
		// be a fork block, and the installed forked set was read before this INSERT and
		// cannot contain it. An id at or below maxBlockID and absent from that set is read
		// as positive proof of main-chain membership, so the bound on its own would make a
		// fork block answer true with no query at all. The after-write rebuild is what
		// makes advancing it safe: it bumps chainStateEpoch before this call's deferred
		// guard release, so a reader either gets a set that observed this INSERT or, if the
		// rebuild cannot be made to observe it, a de-trusted set and the SQL route.
		//
		// The defensive on_main_chain clear Case 1 would have done is deliberately not
		// attempted. Which flag to write depends on the classification we could not read,
		// and the rebuild does not need the flag: mainChainRebuilding is still held for the
		// whole attempt, so rebuildOffChainSet takes its flag-free parent_id CTE branch. A
		// fork-path insert already reconciled the column inside its own transaction, so
		// only an extend can leave a stale flag here: its INSERT wrote true, and nothing
		// has confirmed it. Record that, with this block's height as the floor, so the
		// background repair's bounded walk settles the flag, rather than leaving it to the
		// next reconcile, invalidation or startup.
		if onMainChain {
			s.markOnMainChainDirty(false, int64(height), "store_block_best_lookup", bestErr)
		}

		s.updateMaxBlockID(newBlockID)

		if s.useInMemoryChainCheck {
			s.resetChainWalkCache()

			rebuildCtx, rebuildCancel := context.WithTimeout(context.Background(), rebuildOffChainSetTimeout)
			defer rebuildCancel()

			if rebuildErr := s.triggerRebuildOffChainSetAfterWrite(rebuildCtx); rebuildErr != nil {
				s.logger.Errorf("StoreBlock: %v", rebuildErr)
			} else {
				s.lastSuccessfulRebuild.Store(time.Now().Unix())
			}
		}
	} else if uint64(postBestID) != newBlockID {
		// Case 1: fork — new block is not the best. The INSERT wrote
		// on_main_chain=false when onMainChain was false at compute time, so
		// no clear is needed in that path. But if onMainChain was true and
		// the chain_work tiebreak nevertheless picked a sibling above us (a
		// scenario that slowPathMu serialization should prevent under
		// current code, but which the previous Case 1 comment glossed over),
		// the row is now flagged true on a fork. Clear it defensively, with
		// mainChainRebuilding bracketing so concurrent readers fall back to
		// the CTE for the brief inconsistency window. A fork-path insert
		// (onMainChain false) was already reconciled inside its transaction.
		//
		// On a forked-set node the guard is already held for the whole attempt, which is what
		// this clear and the rebuild below both need. On any other node it was not raised
		// for an extend and there is no rebuild to cover, so bracket just the UPDATE, as
		// this branch always did there.
		if onMainChain {
			if !guardWholeAttempt {
				s.mainChainRebuilding.Add(1)
			}

			// The row is committed with on_main_chain = true on a fork. If the clear fails,
			// record it before this bracket drops the guard, so readers keep walking and the
			// background repair clears it; the mark records this block's height, so the
			// bounded walk reaches it however far the tip moves before the repair lands.
			//
			// A clear that committed moves a row a walk without slowPathMu may already have
			// read, so it is noted. A failed one is marked instead, which owes its own repair.
			clearErr := s.db.RetryTx(postBestCtx, nil, func(tx *sql.Tx) error {
				if err := s.lockChainWrites(postBestCtx, tx); err != nil {
					return err
				}

				_, err := tx.ExecContext(postBestCtx, `UPDATE blocks SET on_main_chain = false WHERE id = $1`, newBlockID)

				return err
			})
			if clearErr != nil {
				s.logger.Errorf("StoreBlock: clear sibling-fork on_main_chain: %v", clearErr)
				s.markOnMainChainDirty(false, int64(height), "store_block_fork_clear", clearErr)
			} else {
				s.noteOnMainChainWrite(int64(height))
			}

			if !guardWholeAttempt {
				s.mainChainRebuilding.Add(-1)
			}
		}
		if s.useInMemoryChainCheck {
			s.updateMaxBlockID(newBlockID)
			rebuildCtx, rebuildCancel := context.WithTimeout(context.Background(), rebuildOffChainSetTimeout)
			defer rebuildCancel()
			if rebuildErr := s.triggerRebuildOffChainSetAfterWrite(rebuildCtx); rebuildErr != nil {
				s.logger.Errorf("StoreBlock: %v", rebuildErr)
			} else {
				s.lastSuccessfulRebuild.Store(time.Now().Unix())
			}
		}
	} else if preBestHash == nil || *block.Header.HashPrevBlock != *preBestHash {
		// Case 2: new block is the best but doesn't extend the old best (reorg),
		// or preBestHash was unavailable. The mainChainRebuilding guard and
		// slowPathMu are already held from the !onMainChain branch above —
		// they cover the full window from before the INSERT through reconcile.
		rebuildCtx, rebuildCancel := context.WithTimeout(context.Background(), rebuildOffChainSetTimeout)
		defer rebuildCancel()
		if s.useInMemoryChainCheck {
			s.updateMaxBlockID(newBlockID)
			s.resetChainWalkCache()
		}
		// on_main_chain needs no repair here. Case 2 is only reachable when
		// onMainChain was false, and that path ran reconcileOnMainChain in
		// the same transaction as the INSERT, against the chain_work best read
		// inside that transaction.
		if s.useInMemoryChainCheck {
			if rebuildErr := s.triggerRebuildOffChainSetAfterWrite(rebuildCtx); rebuildErr != nil {
				s.logger.Errorf("StoreBlock: %v", rebuildErr)
			} else {
				s.lastSuccessfulRebuild.Store(time.Now().Unix())
			}
		}
	} else if s.useInMemoryChainCheck {
		// Case 3: normal extend — update maxBlockID for the in-memory upper-bound check.
		s.updateMaxBlockID(newBlockID)
	}

	return newBlockID, height, nil
}

// getPreviousBlockInfo retrieves essential information about a block's parent.
// The function first attempts to retrieve this information from the in-memory cache,
// falling back to the database if necessary.
//
// Parameters:
//   - ctx: Context for the database operation
//   - prevBlockHash: Hash of the previous (parent) block
//
// Returns:
//   - id: Database ID of the previous block
//   - chainWork: Cumulative proof-of-work for the previous block
//   - height: Blockchain height of the previous block
//   - invalid: Whether the previous block is marked as invalid
//   - err: Any error encountered during retrieval
func (s *SQL) getPreviousBlockInfo(ctx context.Context, prevBlockHash chainhash.Hash) (id uint64, chainWork []byte, height uint32, invalid bool, err error) {
	// Query database for previous block info
	q := `
		SELECT
		 b.id
		,b.chain_work
		,b.height
		,b.invalid
		FROM blocks b
		WHERE b.hash = $1
	`
	err = s.db.QueryRowContext(ctx, q, prevBlockHash[:]).Scan(
		&id,
		&chainWork,
		&height,
		&invalid,
	)

	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			// Wrap the error for context
			return 0, nil, 0, false, errors.NewStorageError("previous block %s not found", prevBlockHash.String(), err)
		}
		// Return other DB errors directly
		return 0, nil, 0, false, err
	}

	return id, chainWork, height, invalid, nil
}

// bestValidHeightQuery reads the height of the best valid block, ordered as getBestBlockID orders.
const bestValidHeightQuery = `
	SELECT height
	FROM blocks
	WHERE invalid = false
	ORDER BY chain_work DESC, id ASC
	LIMIT 1
`

// readBestValidHeight sets bestHeight to the height of the best valid block, or leaves it
// at 0 on an empty store. It reads nothing when no checkpoints are configured, since the
// checkpoint fork rule is its only user.
func (s *SQL) readBestValidHeight(ctx context.Context, exec execQuerier, bestHeight *uint32) error {
	if s.chainParams == nil || len(s.chainParams.Checkpoints) == 0 {
		return nil
	}

	if err := exec.QueryRowContext(ctx, bestValidHeightQuery).Scan(bestHeight); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}

	return nil
}

// rejectForkBelowPassedCheckpoint returns a BlockInvalid error when a block at height
// is below a checkpoint the best valid block (at bestHeight) has reached: bitcoin-sv's
// bad-fork-prior-to-checkpoint. Callers read bestHeight under slowPathMu, and again under the
// chain write lock where other processes write the chain, so no writer that takes that lock can
// move the best block between the read and their write. A main-chain extend inserts without it;
// a single block-validation instance, the documented deployment, holds slowPathMu for both.
func (s *SQL) rejectForkBelowPassedCheckpoint(hash *chainhash.Hash, height, bestHeight uint32) error {
	if s.chainParams == nil || !model.ForkBelowCheckpoint(s.chainParams.Checkpoints, height, bestHeight) {
		return nil
	}

	return errors.NewBlockInvalidError("[%s] bad-fork-prior-to-checkpoint: block height %d is below a checkpoint the best block (height %d) has passed", hash.String(), height, bestHeight)
}

// execQuerier is the subset of database calls storeBlock needs. Both *usql.DB and
// *sql.Tx satisfy it, so the INSERT can run on the pool (fast path) or inside a
// transaction that also carries the on_main_chain reconciliation (fork path).
type execQuerier interface {
	QueryContext(ctx context.Context, query string, args ...interface{}) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...interface{}) *sql.Row
	ExecContext(ctx context.Context, query string, args ...interface{}) (sql.Result, error)
}

// storeBlock is the internal implementation that performs the actual database operations
// to persist a block. It handles both genesis and regular blocks differently, with special
// processing for the initial block in the chain.
//
// This function is the core implementation of block persistence in Teranode, responsible for
// maintaining the blockchain's structural integrity and consensus rules during block insertion.
// It's designed to handle the complexities of blockchain state management while optimizing for
// high-throughput performance in BSV's unlimited scaling architecture.
//
// The implementation follows a systematic approach to block processing:
//
// 1. Block Positioning and Validation:
//   - Determines if this is a genesis block or a regular block
//   - For regular blocks, retrieves and validates previous block data
//   - Establishes the block's height by incrementing the previous block's height
//   - Validates the block height encoded in the coinbase transaction (BIP34 compliance)
//   - Inherits validity status from the previous block (invalid parents create invalid children)
//
// 2. Consensus Calculation:
//   - Calculates cumulative chain work by adding the block's work to the previous total
//   - Uses the work calculator to derive work from difficulty bits (nBits)
//   - Maintains the chain with highest cumulative work as the valid blockchain
//
// 3. Block Data Preparation:
//   - Extracts and formats all required fields for database storage
//   - Prepares block hash, version, timestamp, and transaction information
//   - Extracts miner information from coinbase transaction when available
//   - Handles special fields like chainwork representation and parent references
//
// 4. Database Persistence:
//   - Executes optimized SQL insert statements with database-specific adaptations
//   - Uses prepared statements and batching for efficient transaction processing
//   - Handles constraint violations and other database errors with appropriate domain translation
//   - Applies optional flags for mined status and subtree processing
//
// This function is critical to blockchain integrity as it maintains the chain's
// continuity and ensures that all blocks are properly linked with correct heights
// and cumulative work calculations, forming the foundation of Bitcoin's consensus mechanism.
//
// Parameters:
//   - ctx: Context for the database operation, allowing for cancellation and timeouts
//   - block: The complete block structure to be stored, including header and transactions
//   - peerID: Identifier of the peer that provided this block, used for tracking
//   - storeBlockOptions: Configuration options using the functional options pattern
//
// Returns:
//   - uint64: The unique database ID assigned to the stored block
//   - uint32: The height of the block in the blockchain
//   - []byte: The calculated cumulative chain work for this block as a byte array
//   - bool: Whether the row was written invalid, by request or inherited from an invalid parent
//   - uint64: The parent block's database ID, which StoreBlock records with the new block in the
//     median-time cache once the row is committed
//   - error: Any error encountered during the operation, including validation failures. A
//     failed INSERT returns the driver's error unwrapped; StoreBlock types it
func (s *SQL) storeBlock(ctx context.Context, exec execQuerier, block *model.Block, peerID string, storeBlockOptions options.StoreBlockOptions, onMainChain bool) (uint64, uint32, []byte, bool, uint64, error) {
	var coinbaseTxID string

	if block.CoinbaseTx != nil {
		coinbaseTxID = block.CoinbaseTx.TxID()
	}

	genesis, height, previousBlockID, previousChainWork, previousBlockInvalid, err := s.getPreviousBlockData(ctx, coinbaseTxID, block)
	if err != nil {
		s.logger.Errorf("[StoreBlock] Failed to get previous block data for block %s: %v", block.Hash().String(), err)
		return 0, 0, nil, false, 0, err
	}

	return s.storeBlockOnParent(ctx, exec, block, peerID, storeBlockOptions, onMainChain, storeBlockParent{
		genesis: genesis, height: height, id: previousBlockID, chainWork: previousChainWork, invalid: previousBlockInvalid,
	}, false)
}

// storeBlockParent is what storeBlock reads about a block's parent (getPreviousBlockData): whether the
// block is the genesis block, the block's own height, and the parent's ID, chain work and invalid flag.
type storeBlockParent struct {
	genesis   bool
	height    uint32
	id        uint64
	chainWork []byte
	invalid   bool
}

// storeBlockOnParent is storeBlock from the point where the parent's facts are known: it validates
// the block against them and writes the row. A run of blocks that extend one another
// (StoreSeedHeaders) carries each parent's facts over from the block before and so makes no read
// for them. skipReservationCheck leaves out the check for a reservation of the block's hash
// (refuseUnfinishedQuickValidation), for a caller that has made it for every block already. The
// results are storeBlock's.
func (s *SQL) storeBlockOnParent(ctx context.Context, exec execQuerier, block *model.Block, peerID string, storeBlockOptions options.StoreBlockOptions, onMainChain bool, parent storeBlockParent, skipReservationCheck bool) (uint64, uint32, []byte, bool, uint64, error) {
	var q string

	genesis, height, previousBlockID, previousChainWork, previousBlockInvalid := parent.genesis, parent.height, parent.id, parent.chainWork, parent.invalid

	storeAsInvalid := previousBlockInvalid || storeBlockOptions.Invalid

	// BIP34 coinbase-height guard. Deliberately NOT applied when the block is being stored as
	// invalid: storing invalid=true IS the record that the block failed a consensus rule, so
	// re-deriving that same rule as a precondition on the write makes the failure unrecordable.
	// BIP34 is the case where the two collide exactly — the validator's bad-cb-height verdict and
	// this guard test the identical condition — and without this gate the invalid write fails, the
	// error is swallowed by the caller, and the block is re-validated at full cost on every
	// re-announcement instead of being remembered (bitcoin-sv/teranode#4692). The same reasoning
	// covers a block stored invalid because its parent is invalid. Any future consensus-shaped
	// guard added to this insert path belongs on this side of the gate.
	//
	// validateCoinbaseHeight returns nil for height 0, so hoisting the call out of the non-genesis
	// branch of getPreviousBlockData does not start enforcing anything on genesis.
	if !storeAsInvalid {
		if err := s.validateCoinbaseHeight(block, height); err != nil {
			return 0, 0, nil, false, 0, err
		}
	}

	// Genesis is always on the main chain (it IS the chain). Override the caller's
	// value, which may be false when the DB was empty and getBestBlockID returned nothing.
	if genesis {
		onMainChain = !storeAsInvalid
	}

	// Determine if we should use a custom ID or auto-increment
	// ID=0 is special: it means "not set" for regular blocks, but "use ID=0" for genesis
	useCustomID := storeBlockOptions.ID != 0

	// Genesis blocks cannot have custom IDs (except during initialization with ID=0)
	if genesis && storeBlockOptions.ID > 0 {
		return 0, 0, nil, false, 0, errors.NewInvalidArgumentError("genesis block cannot have custom ID")
	}

	// A caller-chosen id must be the one reserved for this hash, because the
	// block's transactions may already carry it in the UTXO store. See
	// checkCallerSuppliedBlockID for the rules and the swept-reservation case.
	if useCustomID && !genesis {
		alreadyStored, err := s.checkCallerSuppliedBlockID(ctx, block.Hash(), storeBlockOptions.ID)
		if err != nil {
			return 0, 0, nil, false, 0, err
		}

		// A hash that is already stored goes on to the INSERT, which returns
		// "block already exists". Callers that retry an AddBlock whose first
		// attempt landed treat that as success, so a late caller still holding a
		// refused id must not get the id-order refusal, nor drop a reservation.
		//
		// Checked before the INSERT, because the extend path auto-commits it. This runs for a block stored invalid too, unlike the BIP34
		// guard above: the rule is about the row's place in the parent_id graph, which
		// the ancestry walks follow whatever the invalid flag says, not about the
		// block's validity.
		if err := checkBlockIDAboveParent(block, storeBlockOptions.ID, previousBlockID); err != nil && !alreadyStored {
			// The reservation is stale. Drop it so the caller's next AssignBlockID
			// takes a fresh id above the parent, rather than being refused with the
			// same id for good: the sweep keeps a reservation of a block not stored. A fallback that reuses
			// the same *model.Block keeps its block.ID and is refused again; the
			// fresh id comes on an attempt that decodes the block anew, such as the
			// legacy park's retry.
			s.dropBlockIDReservation(ctx, block.Hash(), storeBlockOptions.ID)

			return 0, 0, nil, false, 0, err
		}
	}

	// A block stored without an id while a reservation for its hash is visible and the block is not
	// stored is refused, valid or invalid, at a height quick validation runs at. Above it no quick
	// validation took the reservation. See refuseUnfinishedQuickValidation.
	if !useCustomID && !genesis && !skipReservationCheck && height <= s.quickValidationTopHeight() {
		if err := s.refuseUnfinishedQuickValidation(ctx, block.Hash()); err != nil {
			return 0, 0, nil, false, 0, err
		}
	}

	if genesis {
		// genesis block - use ID=0 if specified, otherwise auto-increment
		if storeBlockOptions.ID == 0 {
			// Genesis initialization with explicit ID=0
			useCustomID = true
			q = `
INSERT INTO blocks (
	id
	,parent_id
	,version
	,hash
	,previous_hash
	,merkle_root
	,block_time
	,n_bits
	,nonce
	,height
	,chain_work
	,tx_count
	,size_in_bytes
	,subtree_count
	,subtrees
	,peer_id
	,coinbase_tx
	,median_time_past
	,invalid
	,mined_set
	,subtrees_set
	,persisted_at
	,coinbase_bump
	,on_main_chain
) VALUES ($1, $2, $3 ,$4 ,$5 ,$6 ,$7 ,$8 ,$9 ,$10 ,$11 ,$12 ,$13 ,$14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24)
RETURNING id
			`
		} else {
			// Genesis without explicit ID - use auto-increment
			q = `
INSERT INTO blocks (
	parent_id
	,version
	,hash
	,previous_hash
	,merkle_root
	,block_time
	,n_bits
	,nonce
	,height
	,chain_work
	,tx_count
	,size_in_bytes
	,subtree_count
	,subtrees
	,peer_id
	,coinbase_tx
	,median_time_past
	,invalid
	,mined_set
	,subtrees_set
	,persisted_at
	,coinbase_bump
	,on_main_chain
) VALUES ($1, $2 ,$3 ,$4 ,$5 ,$6 ,$7 ,$8 ,$9 ,$10 ,$11 ,$12 ,$13 ,$14, $15, $16, $17, $18, $19, $20, $21, $22, $23)
RETURNING id
			`
		}
	} else {
		if useCustomID {
			// non-genesis block with custom ID
			q = `
INSERT INTO blocks (
	id
	,parent_id
	,version
	,hash
	,previous_hash
	,merkle_root
	,block_time
	,n_bits
	,nonce
	,height
	,chain_work
	,tx_count
	,size_in_bytes
	,subtree_count
	,subtrees
	,peer_id
	,coinbase_tx
	,median_time_past
	,invalid
	,mined_set
	,subtrees_set
	,persisted_at
	,coinbase_bump
	,on_main_chain
) VALUES ($1, $2, $3 ,$4 ,$5 ,$6 ,$7 ,$8 ,$9 ,$10 ,$11 ,$12 ,$13 ,$14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24)
RETURNING id
			`
		} else {
			// non-genesis block with auto-increment
			q = `
INSERT INTO blocks (
	parent_id
	,version
	,hash
	,previous_hash
	,merkle_root
	,block_time
	,n_bits
	,nonce
	,height
	,chain_work
	,tx_count
	,size_in_bytes
	,subtree_count
	,subtrees
	,peer_id
	,coinbase_tx
	,median_time_past
	,invalid
	,mined_set
	,subtrees_set
	,persisted_at
	,coinbase_bump
	,on_main_chain
) VALUES ($1, $2 ,$3 ,$4 ,$5 ,$6 ,$7 ,$8 ,$9 ,$10 ,$11 ,$12 ,$13 ,$14, $15, $16, $17, $18, $19, $20, $21, $22, $23)
RETURNING id
			`
		}
	}

	cumulativeChainWorkBytes, err := calculateAndPrepareChainWork(previousChainWork, block)
	if err != nil {
		return 0, 0, nil, false, 0, err // Return error from calculation
	}

	// Calculate Median Time Past (MTP) for this block
	medianTimePast, err := s.calculateMedianTimePastForHeight(ctx, height, previousBlockID)
	if err != nil {
		s.logger.Errorf("[StoreBlock] Failed to calculate MTP for height %d (CSVHeight=%d): %v", height, s.chainParams.CSVHeight, err)
		return 0, 0, nil, false, 0, err
	}

	subtreeBytes, err := block.SubTreeBytes()
	if err != nil {
		return 0, 0, nil, false, 0, errors.NewStorageError("failed to get subtree bytes", err)
	}

	coinbaseBytes := []byte{}
	if block.CoinbaseTx != nil {
		coinbaseBytes = block.CoinbaseTx.Bytes()
	}

	var rows *sql.Rows

	// persisted_at is either NULL or set to the current timestamp
	var persistedAt interface{}

	if storeBlockOptions.PersistedAt {
		now := time.Now()
		if s.engine == util.Postgres {
			persistedAt = now
		} else {
			// SQLite stores timestamps as TEXT - format as "YYYY-MM-DD HH:MM:SS"
			persistedAt = now.UTC().Format("2006-01-02 15:04:05")
		}
	}

	// coinbaseBump is nil for blocks without a proof (e.g., peer-received or pre-migration)
	var coinbaseBump []byte
	if len(block.CoinbaseBUMP) > 0 {
		coinbaseBump = block.CoinbaseBUMP
	}

	if useCustomID {
		// When using custom ID, the ID is the first parameter
		rows, err = exec.QueryContext(ctx, q,
			storeBlockOptions.ID,
			previousBlockID,
			block.Header.Version,
			block.Hash().CloneBytes(),
			block.Header.HashPrevBlock.CloneBytes(),
			block.Header.HashMerkleRoot.CloneBytes(),
			block.Header.Timestamp,
			block.Header.Bits.CloneBytes(),
			block.Header.Nonce,
			height,
			cumulativeChainWorkBytes,
			block.TransactionCount,
			block.SizeInBytes,
			len(block.Subtrees),
			subtreeBytes,
			peerID,
			coinbaseBytes,
			medianTimePast,
			storeAsInvalid,
			storeBlockOptions.MinedSet,
			storeBlockOptions.SubtreesSet,
			persistedAt,
			coinbaseBump,
			onMainChain,
		)
	} else {
		// When using auto-increment, no ID parameter is needed
		rows, err = exec.QueryContext(ctx, q,
			previousBlockID,
			block.Header.Version,
			block.Hash().CloneBytes(),
			block.Header.HashPrevBlock.CloneBytes(),
			block.Header.HashMerkleRoot.CloneBytes(),
			block.Header.Timestamp,
			block.Header.Bits.CloneBytes(),
			block.Header.Nonce,
			height,
			cumulativeChainWorkBytes,
			block.TransactionCount,
			block.SizeInBytes,
			len(block.Subtrees),
			subtreeBytes,
			peerID,
			coinbaseBytes,
			medianTimePast,
			storeAsInvalid,
			storeBlockOptions.MinedSet,
			storeBlockOptions.SubtreesSet,
			persistedAt,
			coinbaseBump,
			onMainChain,
		)
	}

	if err != nil {
		// Returned raw: the fork path runs this inside RetryTx, which classifies a
		// driver error by its concrete type. StoreBlock types it afterwards through
		// typedStoreBlockError.
		return 0, 0, nil, false, 0, err
	}

	defer rows.Close()

	rowFound := rows.Next()
	if !rowFound {
		return 0, 0, nil, false, 0, errors.NewBlockExistsError("block already exists: %s", block.Hash())
	}

	var newBlockID uint64
	if err = rows.Scan(&newBlockID); err != nil {
		return 0, 0, nil, false, 0, errors.NewStorageError("failed to scan new block id", err)
	}

	// The MTP timestamp cache is updated by StoreBlock once the row has committed,
	// never here: on the fork path this runs inside a transaction that may still
	// roll back.

	return newBlockID, height, cumulativeChainWorkBytes, storeAsInvalid, previousBlockID, nil
}

// reservationCheckLockWait bounds refuseUnfinishedQuickValidation's wait on a reservation row
// another session holds locked, as laneMapRowsLockTimeout bounds the lane rows' insert.
const reservationCheckLockWait = 2 * time.Second

// refuseUnfinishedQuickValidation refuses a block stored without an id while a reservation for its
// hash is visible and the block is not stored. The reservation may be one quick validation took, or
// one the blockchain AssignBlockID RPC took for any hash it was sent. Quick validation writes every
// record of the block, tagged with the reserved id, before it stores the block
// under that id, which drops the reservation. So a reservation taken by quick validation means a
// quick validation of this block started and has not committed, and it may have stopped part way, as a shutdown or a crash
// leaves it. Its records then look like any other existing record: full validation skips the
// transactions it finds and never spends the inputs a cut run left unspent, and it trusts a
// .subtree file the run wrote before its creates finished. Storing the block that way left
// mainnet records that were never created and inputs that were never spent. Quick validation
// spends again and skips what exists, so it alone can finish the block, and this refusal leaves
// the block to it. An invalid verdict is refused too: when quick validation took the reservation, the
// block's headers were proved to a checkpoint, so the verdict comes from what the cut run left,
// such as a .subtree file whose fees it wrote as 0.
//
// Free in normal running: the in-memory reservation is checked first, then the durable one, and
// that statement replaces the reservation delete this path used to make after the insert.
func (s *SQL) refuseUnfinishedQuickValidation(ctx context.Context, blockHash *chainhash.Hash) error {
	reserved := s.blockIDReservations.Get(*blockHash) != nil

	if !reserved {
		// An UPDATE that changes nothing, so the check costs what the delete it replaces cost: one
		// statement that reads no row back. It counts the durable reservation, which outlives the
		// in-memory one across a restart. StoreBlock holds slowPathMu here, so a wait on a row
		// another session holds locked is bounded: the store fails and is retried instead.
		checkCtx, cancel := context.WithTimeout(ctx, reservationCheckLockWait)
		res, err := s.db.ExecContext(checkCtx, `UPDATE block_id_reservations SET block_id = block_id WHERE hash = $1`, blockHash[:])

		cancel()
		if err != nil {
			return errors.NewStorageError("[StoreBlock][%s] failed to look up durable block-id reservation", blockHash.String(), err)
		}

		n, err := res.RowsAffected()
		if err != nil {
			return errors.NewStorageError("[StoreBlock][%s] failed to look up durable block-id reservation", blockHash.String(), err)
		}

		reserved = n > 0
	}

	if !reserved {
		return nil
	}

	// A reservation left beside a stored block, by a race between AssignBlockID and a store of
	// the same hash, says nothing about this attempt: the insert answers "block already exists" as
	// it always has. Read only on this path, so the normal path pays nothing for it.
	if _, stored, err := s.blockIDByHash(ctx, blockHash); err != nil {
		return err
	} else if stored {
		return nil
	}

	return errors.NewBlockQuickValidationUnfinishedError("[StoreBlock][%s] an id reservation for this block is held and the block is not stored", blockHash.String())
}

// checkBlockIDAboveParent refuses a block whose id is not above its parent's id.
//
// Ids come from one sequence that only grows, and a child's id is reserved only
// after its parent is stored, so a child always sits above its parent. The ancestry
// queries depend on that: CheckBlockIsAncestorOfBlock and CheckBlockIsInCurrentChain
// bound their parent_id walk by the gap between two ids, so a child stored below its
// parent would make them answer "not an ancestor" for a true ancestor. The one known
// way to break the rule is a reservation that outlives a rewind: the parent is
// deleted and stored again under a new, higher id, while the child keeps the lower
// id it reserved before. Genesis has no parent and is never checked.
func checkBlockIDAboveParent(block *model.Block, id, parentID uint64) error {
	if id > parentID {
		return nil
	}

	return errors.NewBlockIDOrderError("[StoreBlock][%s] refusing block id %d: its parent %s is stored under id %d, and a block's id must be above its parent's", block.Hash().String(), id, block.Header.HashPrevBlock.String(), parentID)
}

// typedStoreBlockError turns an error from storeBlock, or from the BEGIN and COMMIT
// around it, into the typed error StoreBlock returns. Errors storeBlock already typed
// (block exists, invalid argument, storage) pass through; a raw driver error goes
// through parseSQLError, so a unique violation still surfaces as BlockExists.
func (s *SQL) typedStoreBlockError(err error, block *model.Block) error {
	var typedErr *errors.Error
	if errors.As(err, &typedErr) {
		return err
	}

	return s.parseSQLError(err, block)
}

// parseSQLError unwraps and translates SQL-specific errors into domain-specific errors.
// This helper function detects database constraint violations from different SQL backends
// (PostgreSQL and SQLite) and converts them into appropriate application errors.
//
// The function provides database engine abstraction by handling the different error
// formats and codes returned by PostgreSQL and SQLite. It specifically looks for:
// - Unique constraint violations (duplicate blocks)
// - Foreign key constraint violations (missing referenced blocks)
// - Other database-specific errors
//
// This abstraction is crucial for maintaining a consistent error handling approach
// across different database backends, allowing the application code to work with
// domain-specific errors rather than database-specific ones.
//
// Parameters:
//   - err: The original SQL error to parse, which may be a wrapped error from the database driver
//   - block: The block being processed, used for providing context in the error message
//     and for extracting the block hash for error identification
//
// Returns:
//   - error: A domain-specific error with appropriate context, typically wrapped as
//     a BlockAlreadyExistsError for duplicates or a more general StorageError for other issues
func (*SQL) parseSQLError(err error, block *model.Block) error {
	// check whether this is a postgres exists constraint error (pgx driver)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == usql.PgErrUniqueViolation {
		return errors.NewBlockExistsError(errBlockAlreadyExistsInDB, block.Hash().String(), err)
	}

	// check whether this is a postgres exists constraint error (lib/pq fallback)
	var pqErr *pq.Error
	if errors.As(err, &pqErr) && pqErr.Code == usql.PgErrUniqueViolation {
		return errors.NewBlockExistsError(errBlockAlreadyExistsInDB, block.Hash().String(), err)
	}

	// check whether this is a sqlite exists constraint error
	var sqliteErr *sqlite.Error
	if errors.As(err, &sqliteErr) && (sqliteErr.Code()&0xff) == SQLITE_CONSTRAINT {
		return errors.NewBlockExistsError(errBlockAlreadyExistsInDB, block.Hash().String(), err)
	}

	// otherwise, return the generic error
	return errors.NewStorageError("failed to store block", err)
}

// getPreviousBlockData determines if this is a genesis block and retrieves information
// about the previous block necessary for storing a new block.
//
// This function is a critical component in Teranode's blockchain construction process,
// responsible for establishing the correct position of a new block in the blockchain graph.
// It handles the special case of the genesis block (the first block in the chain) and
// ensures proper linking between blocks to maintain the blockchain's integrity.
//
// In BSV's UTXO-based design, each block must correctly reference its parent block,
// and this function validates this relationship while retrieving essential metadata
// needed for consensus rules and chain organization.
//
// The implementation handles two distinct scenarios:
//
// 1. Genesis Block Processing:
//   - Identifies genesis blocks based on network parameters or previous hash value
//   - Initializes previous values with defaults (zero height, empty chain work, etc.)
//   - Sets up the foundation for the entire blockchain
//
// 2. Regular Block Processing:
//   - Retrieves the previous block's data from the database using its hash
//   - Validates that the previous block exists in the database
//   - Establishes the correct block height by incrementing the previous block's height
//   - Retrieves the cumulative chain work to be extended by the new block
//   - Determines validity inheritance (invalid parents create invalid children)
//
// This function is essential for maintaining blockchain continuity and implementing
// the core consensus rules of Bitcoin, particularly the requirement that blocks form
// an unbroken chain of references back to the genesis block. It also supports Teranode's
// high-throughput architecture by efficiently retrieving only the necessary data for
// block positioning and validation.
//
// Parameters:
//   - ctx: Context for database operations, allowing for cancellation and timeouts
//   - coinbaseTxID: Transaction ID of the coinbase transaction, used for error reporting
//   - block: The block being processed, containing the previous block hash reference
//
// Returns:
//   - genesis: Boolean flag indicating whether this is the genesis block
//   - height: Height of the current block in the blockchain
//   - previousBlockID: Database ID of the previous block for referential integrity
//   - previousChainWork: Cumulative proof-of-work for previous block to be extended
//   - previousBlockInvalid: Whether the previous block is marked as invalid, which
//     affects validation status of the current block
//   - err: Any error encountered during processing, including database errors or
//     if the previous block cannot be found
func (s *SQL) getPreviousBlockData(
	ctx context.Context,
	coinbaseTxID string,
	block *model.Block,
) (
	genesis bool,
	height uint32,
	previousBlockID uint64,
	previousChainWork []byte,
	previousBlockInvalid bool,
	err error,
) {
	if coinbaseTxID == s.chainParams.GenesisBlock.Transactions[0].TxHash().String() {
		// genesis block
		genesis = true
		height = 0
		previousBlockID = 0
		previousChainWork = make([]byte, 32)
	} else {
		// Handle Non-Genesis Block
		var previousHeight uint32

		previousBlockID, previousChainWork, previousHeight, previousBlockInvalid, err = s.getPreviousBlockInfo(ctx, *block.Header.HashPrevBlock)
		if err != nil {
			// Check specifically for the ErrNoRows error from the database query
			if errors.Is(err, sql.ErrNoRows) {
				// Rewrap the error with context about the *current* block being stored
				return false, 0, 0, nil, false, errors.NewStorageError("error storing block %s: previous block %s not found", block.Hash().String(), block.Header.HashPrevBlock.String(), err)
			}
			// Return other errors from getPreviousBlockInfo (which might include its own StorageError wrapping)
			return false, 0, 0, nil, false, err
		}

		height = previousHeight + 1
	}

	return genesis, height, previousBlockID, previousChainWork, previousBlockInvalid, nil
}

// calculateAndPrepareChainWork computes the cumulative proof-of-work for a new block.
// It converts the previous chain work bytes to a hash, calculates the new cumulative
// chain work by adding the block's work, and returns the result in byte format.
//
// This function implements a core component of Bitcoin's Nakamoto consensus mechanism,
// which determines the canonical blockchain based on cumulative proof-of-work rather than
// simple block height. In BSV's blockchain design, the chain with the highest cumulative
// work represents the most computationally expensive chain to produce and is therefore
// considered the valid blockchain.
//
// The cumulative chain work calculation is particularly important for:
//   - Determining the "best chain" during reorganizations
//   - Providing an objective measure of blockchain security
//   - Enabling nodes to agree on the canonical chain without central coordination
//   - Quantifying the economic cost of attacking the blockchain
//
// In Teranode's high-throughput architecture, this calculation must be both precise
// and efficient, as it's performed for every block added to the chain and directly
// impacts consensus decisions. The implementation uses optimized big integer operations
// to handle the potentially very large numbers involved in work calculations for
// long blockchains.
//
// The calculation process involves:
// 1. Converting the previous chain work from byte format to a chainhash.Hash
// 2. Calling getCumulativeChainWork to add the new block's work to the previous total
// 3. Converting the resulting hash back to bytes for database storage
//
// Parameters:
//   - previousChainWorkBytes: The byte representation of the previous block's cumulative work
//     (for genesis block, this will be empty/zeros)
//   - block: The block being processed, containing difficulty bits used to calculate work
//
// Returns:
//   - []byte: The byte representation of the new cumulative chain work for efficient storage
//   - error: Any error encountered during the calculation process
func calculateAndPrepareChainWork(previousChainWorkBytes []byte, block *model.Block) ([]byte, error) {
	prevChainWorkHash, err := chainhash.NewHash(bt.ReverseBytes(previousChainWorkBytes))
	if err != nil {
		return nil, errors.NewProcessingError("failed to convert previous chain work bytes to hash for block %s", block.Hash().String(), err)
	}

	cumulativeChainWorkHash, err := getCumulativeChainWork(prevChainWorkHash, block)
	if err != nil {
		return nil, errors.NewProcessingError("failed to calculate cumulative chain work for block %s", block.Hash().String(), err)
	}

	cumulativeChainWorkBytes := bt.ReverseBytes(cumulativeChainWorkHash.CloneBytes())

	return cumulativeChainWorkBytes, nil
}

// validateCoinbaseHeight ensures that blocks comply with BIP34 requirements.
// BIP34 requires that the coinbase transaction must include the correct block height
// in its first input script for all blocks at or after the network's BIP34 activation height.
//
// This function implements an important Bitcoin consensus rule defined in BIP34
// (Bitcoin Improvement Proposal 34), which activates per network at the height carried on the
// chain parameters (s.chainParams.BIP0034Height). The rule requires miners to include the block
// height in the coinbase transaction's input script, providing several important benefits:
//
//  1. Prevents coinbase transaction hash collisions that could occur when miners
//     used identical coinbase transactions in different blocks
//  2. Enhances blockchain analysis by making it easier to identify which block
//     a coinbase transaction belongs to
//  3. Provides an additional integrity check for block validation
//  4. Enables certain scripting capabilities that rely on knowing the current height
//
// The implementation performs a systematic validation process:
//
// 1. Applicability Check:
//   - Determines if BIP34 validation applies based on the block height
//   - For blocks before the network's BIP34 activation height, validation is skipped
//     (below-floor versions are already rejected by the block-version check)
//
// 2. Height Extraction (only performed at or after BIP34 activation):
//   - Accesses the coinbase transaction (first transaction in the block)
//   - Examines the first input's script for the encoded height value
//   - Uses Bitcoin's script parsing rules to extract the height as a number
//
// 3. Validation:
//   - Compares the extracted height with the expected block height
//   - Returns a ValidationError if heights don't match or extraction fails
//
// In Teranode's implementation of the BSV protocol, this validation is particularly
// important for maintaining consensus compatibility with other Bitcoin implementations
// and ensuring the integrity of the blockchain during high-throughput block processing.
//
// Parameters:
//   - block: The block being validated, containing the coinbase transaction
//   - currentHeight: The calculated height for this block based on its position in the chain
//
// Returns:
//   - error: ValidationError if the coinbase height doesn't match or can't be extracted,
//     or nil if validation passes or isn't required for this block
func (s *SQL) validateCoinbaseHeight(block *model.Block, currentHeight uint32) error {
	// Enforce the BIP34 coinbase-height rule for every block at or after the network's BIP34
	// activation height, taken from chaincfg (mirroring bitcoin-sv ContextualCheckBlock). Below-floor
	// versions are rejected earlier by the block-version floor, so there is no version sub-condition
	// here. A negative activation height (should not occur) is treated as "never active".
	//
	// The currentHeight > 0 guard mirrors model/Block.go Block.Valid and is MANDATORY on networks
	// with BIP0034Height == 0 (teratestnet/tstn): there height 0 is at/after activation, so without
	// the guard a genesis (height-0) block routed here would attempt extraction, contradicting the
	// genesis exemption. svnode never runs this check on genesis.
	if block.CoinbaseTx == nil {
		return nil
	}

	bip34Height := s.chainParams.BIP0034Height
	postBIP34 := currentHeight > 0 && bip34Height >= 0 && currentHeight >= uint32(bip34Height)
	if !postBIP34 {
		// Below BIP34 activation the coinbase need not encode the height, and svnode never inspects it
		// here (ContextualCheckBlock, validation.cpp:6039). Skip the per-block extraction that would
		// otherwise run for every pre-activation block during a from-genesis IBD (most well-formed early
		// coinbases succeed silently; warnings came from first byte > 8 or empty/too-short scripts).
		return nil
	}

	blockHeight, err := block.ExtractCoinbaseHeight()
	if err != nil {
		return errors.NewStorageError("failed to extract coinbase height for block %s (height %d)", block.Hash().String(), currentHeight, err)
	}

	if blockHeight != currentHeight {
		return errors.NewStorageError("coinbase transaction height (%d) does not match block height (%d) for block %s", blockHeight, currentHeight, block.Hash().String())
	}

	return nil
}

// calculateMedianTimePastForHeight calculates the Median Time Past (MTP) for a given block height.
// MTP is defined as the median of the timestamps of the previous 11 blocks (BIP113).
//
// BIP113 (Median Time Past) was activated as part of the CSV softfork at a specific block height
// on each network (mainnet: 419328, testnet3: 770112, etc.). Before this activation height,
// MTP was not used and this function returns 0.
//
// Parameters:
//   - ctx: Context for the database operation
//   - height: The block height to calculate MTP for
//   - parentBlockID: The database ID of the parent block, used to walk the correct chain
//
// Returns:
//   - uint32: The MTP value as Unix timestamp, or 0 if height < CSVHeight or height < 11
//   - error: Error if block timestamps cannot be retrieved
func (s *SQL) calculateMedianTimePastForHeight(ctx context.Context, height uint32, parentBlockID uint64) (uint32, error) {
	// BIP113 is only active from CSVHeight onwards
	// Before CSVHeight, MTP was not used
	if height < s.chainParams.CSVHeight {
		return 0, nil
	}

	// MTP requires at least 11 previous blocks
	// For early blocks (height < 11), return 0
	// MTP of block N is the median of timestamps from blocks [N-11, N-1] (previous 11 blocks)
	// The span is the consensus constant (svnode CBlockIndex::nMedianTimeSpan), declared once in
	// settings so this store, model.medianTimeBlocks and the header-count floor cannot drift.
	const medianTimeBlocks = settings.MedianTimeSpan
	if height < medianTimeBlocks {
		return 0, nil
	}

	// Fast path: follow the parent block's own parent links through the in-memory cache.
	if cached := s.blockTimestampCache.Ancestors(parentBlockID, medianTimeBlocks); cached != nil {
		return calculateMTPFromTimestamps(cached)
	}

	// Slow path: walk back through the parent chain from the parent block in SQL, which also
	// fills the cache. Like the fast path, it only reads the chain being extended, never fork
	// blocks that happen to share the same heights.
	timestamps, err := s.fetchBlockTimestampsByParentChain(ctx, parentBlockID, medianTimeBlocks)
	if err != nil {
		return 0, err
	}

	return calculateMTPFromTimestamps(timestamps)
}

// fetchBlockTimestampsByParentChain retrieves block timestamps by walking back through
// the parent_id chain starting from the given block. This correctly handles forks by
// only following the chain that the current block is being built on, rather than
// querying by height range which can return timestamps from competing fork blocks.
func (s *SQL) fetchBlockTimestampsByParentChain(ctx context.Context, startBlockID uint64, count int) ([]uint32, error) {
	rows, err := s.fetchBlockTimestampRows(ctx, startBlockID, count)
	if err != nil {
		return nil, err
	}

	timestamps := make([]uint32, len(rows))

	for i, r := range rows {
		// These rows are committed ancestors of the block being stored, so caching them is safe
		// whether or not that block's own write commits.
		s.blockTimestampCache.Add(r.id, r.parentID, r.blockTime)
		timestamps[i] = r.blockTime
	}

	return timestamps, nil
}

// timestampRow is one block of fetchBlockTimestampRows.
type timestampRow struct {
	id, parentID uint64
	blockTime    uint32
}

// fetchBlockTimestampRows walks back through the parent_id chain from startBlockID for count blocks
// and returns each block's ID, parent ID and timestamp, oldest first. It does not touch the cache.
func (s *SQL) fetchBlockTimestampRows(ctx context.Context, startBlockID uint64, count int) ([]timestampRow, error) {
	q := `
		WITH RECURSIVE chain AS (
			SELECT id, block_time, parent_id, 1 AS depth
			FROM blocks WHERE id = $1
			UNION ALL
			SELECT b.id, b.block_time, b.parent_id, c.depth + 1
			FROM blocks b
			JOIN chain c ON b.id = c.parent_id
			WHERE c.depth < $2
		)
		SELECT id, COALESCE(parent_id, 0), block_time FROM chain ORDER BY depth DESC
	`
	s.parentWalkQueries.Add(1)

	rows, err := s.db.QueryContext(ctx, q, startBlockID, count)
	if err != nil {
		return nil, errors.NewStorageError("failed to walk parent chain from block ID %d for %d blocks", startBlockID, count, err)
	}
	defer rows.Close()

	out := make([]timestampRow, 0, count)

	for rows.Next() {
		var r timestampRow

		if err := rows.Scan(&r.id, &r.parentID, &r.blockTime); err != nil {
			return nil, errors.NewStorageError("failed to scan block timestamp", err)
		}

		out = append(out, r)
	}

	if err := rows.Err(); err != nil {
		return nil, errors.NewStorageError("error iterating block timestamps", err)
	}

	if len(out) != count {
		return nil, errors.NewStorageError("expected %d timestamps walking parent chain from block ID %d, got %d", count, startBlockID, len(out))
	}

	return out, nil
}

// calculateMTPFromTimestamps computes the Median Time Past from a slice of
// block timestamps (expected to be in ascending height order).
func calculateMTPFromTimestamps(timestamps []uint32) (uint32, error) {
	times := make([]time.Time, len(timestamps))
	for i, ts := range timestamps {
		times[i] = time.Unix(int64(ts), 0)
	}

	medianTime, err := model.CalculateMedianTimestamp(times)
	if err != nil {
		return 0, errors.NewStorageError("failed to calculate median timestamp", err)
	}

	return uint32(medianTime.Unix()), nil
}

// getCumulativeChainWork calculates the total proof-of-work up to and including this block.
// It delegates to the work calculator to add the current block's work to the previous
// cumulative chain work value.
//
// This function implements a fundamental component of Bitcoin's Nakamoto consensus mechanism,
// which uses proof-of-work as an objective measure to determine the canonical blockchain.
// In BSV's blockchain design, the cumulative chain work serves as the primary metric for
// identifying the valid chain, superseding simple block height as the determinant of the
// "best chain."
//
// The implementation follows Bitcoin's established proof-of-work calculation methodology:
//
//  1. Each block's individual work is derived from its difficulty target (nBits field)
//     using the formula: work = 2^256 / (target+1), representing the expected number
//     of hash operations required to find a block at that difficulty
//
//  2. The cumulative chain work is the sum of all individual block work values in the chain,
//     stored as a large integer (represented as a hash) to handle the potentially enormous
//     values that accumulate over time
//
//  3. The work calculator component handles the mathematical operations efficiently,
//     including the conversion between different representations of the work values
//
// This calculation is critical for several aspects of blockchain operation:
//
//   - Consensus Formation: Enables nodes to objectively identify the canonical blockchain
//     without central coordination
//
//   - Chain Selection: During reorganizations, the chain with the most cumulative work
//     is automatically selected as the valid chain
//
//   - Security Quantification: Provides a measure of the blockchain's security by
//     quantifying the computational resources required to rewrite history
//
//   - Network Analysis: Allows for estimation of the network's total computational power
//     and mining difficulty adjustments
//
// In Teranode's high-throughput architecture for BSV, maintaining accurate chain work
// calculations is essential for ensuring consensus compatibility with other Bitcoin
// implementations while supporting the unlimited scaling vision of the protocol.
//
// Parameters:
//   - chainWork: The cumulative proof-of-work hash up to the previous block
//   - block: The block whose work should be added to the cumulative total,
//     containing the nBits field used to calculate the block's individual work
//
// Returns:
//   - *chainhash.Hash: The new cumulative chain work hash, representing the total
//     computational effort expended to create the blockchain up to this block
//   - error: Any error encountered during calculation, typically related to
//     difficulty target parsing or arithmetic operations
func getCumulativeChainWork(chainWork *chainhash.Hash, block *model.Block) (*chainhash.Hash, error) {
	newWork, err := work.CalculateWork(chainWork, block.Header.Bits)
	if err != nil {
		return nil, err
	}

	return newWork, nil
}

// sameError reports whether a and b are the same error value. It is an identity check,
// not errors.Is: a teranode error matches every other error sharing its code, which
// would make any storage error look like the reconciliation's. The dynamic types are
// compared first because == on two values of one uncomparable type panics.
func sameError(a, b error) bool {
	ta := reflect.TypeOf(a)
	if ta != reflect.TypeOf(b) || !ta.Comparable() {
		return false
	}

	return a == b
}
