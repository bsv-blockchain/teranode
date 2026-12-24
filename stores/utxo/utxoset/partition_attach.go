package utxoset

import (
	"context"
	"fmt"
	"hash/fnv"
	"strings"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/usql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// partitionSpec describes one range partition the block path may need to add to a
// partitioned parent while the node runs.
type partitionSpec struct {
	parent string   // the partitioned table
	child  string   // the partition's name
	key    string   // the column the parent is ranged on
	lo, hi int64    // the partition's range, lo inclusive and hi exclusive
	with   string   // storage parameters for the child, without the WITH keyword; may be empty
	after  []string // statements run on the standalone child before it is attached

	// hashWays above 1 makes the child itself HASH partitioned on hashKey into that many
	// sub-partitions, named <child>_h<i>, each with the storage parameters in with. Every
	// row the child takes then lands in one of hashWays relations instead of one, so that
	// many backends can grow the child at once: each relation has its own extension lock.
	// The child is still one range partition of the parent, so DETACH and DROP of it take
	// its sub-partitions with it in the same statement.
	hashKey     string
	hashWays    int
	minedWindow *uint32 // when set, skip creation at or below the stamp-complete floor
	// below, when set, holds a tx_below partition to its lane's dropped mark.
	below *belowEnsure
}

// partitionStateSQL reports whether the named table exists and, if so, whether it is an
// attached partition of the parent and whether a detach of it is still pending.
//
// It joins pg_inherits on the parent, so a standalone table that merely shares the name is
// reported as existing but not a partition, which is the state a crash between DETACH and
// DROP leaves behind.
const partitionStateSQL = `
SELECT c.relispartition,
       COALESCE(i.inhdetachpending, false)
  FROM pg_class c
  LEFT JOIN pg_inherits i
         ON i.inhrelid = c.oid AND i.inhparent = $1::regclass
 WHERE c.oid = to_regclass($2)`

// createPartitionsAhead attempts to prepare range N+1 while height is in range N. It skips a
// tx_mined range already passed by the stamp; previously prepared higher ranges can remain after a
// rewind. It returns the number of tables prepared or safely skipped.
//
// Without it the first write at a height in a new range creates the range, on the write path. That
// write holds its store's mutex for the DDL while every other write into the range waits behind it,
// and the other stores wait on the advisory lock for it. MEASURED on developers-env at height 288
// with 27 stores: the creating store's partition creation took 0.26 to 0.51 s.
//
// It runs from the prune pass, so the stores do not each do it. A range is created once per
// process; an attempt that fails is retried on the next pass. The write paths keep
// their on-demand creation for a jump of more than one range: catch-up, when the pruner service does
// not run, a fresh start, and a reorg across a boundary.
func (s *Store) createPartitionsAhead(ctx context.Context, height uint32) (int, error) {
	done := 0

	if leaf := height/s.widths.SpendJournal + 1; s.aheadJournal.Load() != leaf+1 {
		if err := s.ensureJournalLeafPartitions(ctx, leaf); err != nil {
			return done, err
		}

		s.aheadJournal.Store(leaf + 1)
		done += 2
	}

	if window := height/s.widths.TxBody + 1; s.aheadBody.Load() != window+1 {
		if err := s.ensureTxBodyWindowPartition(ctx, window); err != nil {
			return done, err
		}

		s.aheadBody.Store(window + 1)
		done++
	}

	// At utxostore_laneMigration lanes nothing above the checkpoint writes tx_mined, and a create
	// below it makes its partition on demand. Below lanes a rewind can put this height behind the
	// stamp-complete floor.
	if window := height/s.widths.TxMined + 1; !s.stopsMinedWrites() && s.aheadMined.Load() != window+1 {
		if err := s.ensureTxMinedWindowAhead(ctx, window); err != nil {
			return done, err
		}

		s.aheadMined.Store(window + 1)
		done++
	}

	return done, nil
}

// partitionWaitLogThreshold is the elapsed advisory-lock call time above which an attached
// partition's lock acquisition is logged. It includes the database round trip.
const partitionWaitLogThreshold = 50 * time.Millisecond

// ensureAttachedPartition adds spec's partition to its parent without ever taking the
// parent's strongest lock, and does nothing if the partition is already attached.
//
// CREATE TABLE ... PARTITION OF takes ACCESS EXCLUSIVE on the parent. That waits for every
// reader of the parent to finish, and every new reader then waits behind it. On the block
// path that is a stall of however long the longest concurrent read of the parent takes:
// MEASURED on mainnet, 939 to 1,004 ms per partition boundary while the pruner's stamp held a
// multi-second read on tx_mined.
//
// ATTACH PARTITION takes SHARE UPDATE EXCLUSIVE instead, which neither readers nor ordinary
// writers conflict with. So the child is built as a standalone table shaped like the parent,
// given a CHECK constraint matching its range so the attach can skip scanning it, attached,
// and relieved of the helper constraint. The parent's indexes are recreated on the child by
// INCLUDING INDEXES.
//
// All of it is one transaction, so a crash leaves either nothing or an attached partition.
//
// A table of the child's name that exists but is not an attached partition is refused. Only
// the pruner leaves that state, between detaching a partition and dropping it, and its rows are
// a partition the pruner has already retired. Adopting them would resurrect a dropped partition.
//
// Two stores on one database race here: block assembly and block validation each open their
// own, and their per-table mutexes only keep apart ensures within one store. So the transaction
// first takes an advisory lock on the partition's name, as its own statement, and only then reads
// the state. A second caller waits for the first to commit, and its state read, a new statement
// under read committed, then sees the attached partition and returns nil.
//
// A peer that does not take the lock, an older binary during a rolling upgrade, can still create
// the table between this state read and the CREATE. PostgreSQL reports that as a unique violation
// on a catalog index (23505), as duplicate_table (42P07), or as duplicate_object (42710) when the
// table's row type is found before the table. Each is treated as "maybe already created": the
// transaction is rolled back, the state is read again, and an attached partition is success.
// Anything else, a standalone table of the name included, returns the original error.
func (s *Store) ensureAttachedPartition(ctx context.Context, spec partitionSpec) error {
	started := time.Now()

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return errors.NewStorageError("[utxoset] begin partition attach of %s", spec.child, err)
	}

	defer func() { _ = tx.Rollback(ctx) }()

	// A drop of any mined partition can advance the floor past this one.
	if spec.minedWindow != nil {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock_shared($1, $2)`, int32(floorLockKey1), int32(floorLockKey2)); err != nil {
			return errors.NewStorageError("[utxoset] lock tx_mined floor", err)
		}
	}

	lockStarted := time.Now()
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, $2)`, int32(partitionLockKey1), partitionLockKey2(spec.child)); err != nil {
		return errors.NewStorageError("[utxoset] lock partition attach of %s", spec.child, err)
	}
	lockElapsed := time.Since(lockStarted)

	if spec.minedWindow != nil {
		var complete uint32
		if err := tx.QueryRow(ctx, `SELECT stamp_complete_floor FROM tx_mined_floor WHERE id = 0`).Scan(&complete); err != nil {
			return errors.NewStorageError("[utxoset] read tx_mined stamp-complete floor", err)
		}
		if spec.hi <= int64(complete) {
			return nil
		}
	}

	// Read under the partition's lock, which the drop holds while it records itself. The mark is
	// judged whether or not the partition is there.
	if spec.below != nil {
		l := spec.below.partition.lane

		var mark int64
		if err := tx.QueryRow(ctx, belowDroppedSQL, int16(l)).Scan(&mark); err != nil {
			return errors.NewStorageError("[utxoset] read the dropped mark for %s", spec.child, err)
		}

		if dropped := uint64(mark); spec.below.at < dropped { //nolint:gosec // an in-lane position
			return errors.NewProcessingError("[utxoset] refusing position %d of %s: lane %d has dropped every position below %d",
				spec.below.at, spec.child, l, dropped)
		} else if dropped > spec.below.from {
			spec.below.from = dropped
			spec.lo = lane.ToSigned(lane.Pack(l, dropped))
		}
	}

	var (
		isPartition   bool
		detachPending bool
	)

	err = tx.QueryRow(ctx, partitionStateSQL, spec.parent, spec.child).Scan(&isPartition, &detachPending)

	switch {
	case err == nil && isPartition && !detachPending:
		if lockElapsed > partitionWaitLogThreshold {
			s.logger.Infof("[utxoset] partition advisory lock for %s of %s took %s",
				spec.child, spec.parent, lockElapsed.Round(time.Microsecond))
		}

		return nil

	case err == nil:
		return errors.NewProcessingError("[utxoset] refusing to adopt %s: it exists but is not an attached partition of %s (detach pending: %v)",
			spec.child, spec.parent, detachPending)

	case !errors.Is(err, pgx.ErrNoRows):
		return errors.NewStorageError("[utxoset] read partition state of %s", spec.child, err)
	}

	with := ""
	if spec.with != "" {
		with = " WITH (" + spec.with + ")"
	}

	rangeConstraint := spec.child + "_range"

	statements := make([]string, 0, len(spec.after)+spec.hashWays+4)

	if spec.hashWays > 1 {
		// A partitioned table takes no storage parameters, so they go on each sub-partition.
		// The child is not attached yet, so creating its sub-partitions locks nothing anyone
		// else is using.
		statements = append(statements,
			fmt.Sprintf(`CREATE TABLE %s (LIKE %s INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING INDEXES) PARTITION BY HASH (%s)`,
				spec.child, spec.parent, spec.hashKey))

		for i := 0; i < spec.hashWays; i++ {
			statements = append(statements,
				fmt.Sprintf(`CREATE TABLE %s_h%d PARTITION OF %s FOR VALUES WITH (MODULUS %d, REMAINDER %d)%s`,
					spec.child, i, spec.child, spec.hashWays, i, with))
		}
	} else {
		statements = append(statements,
			fmt.Sprintf(`CREATE TABLE %s (LIKE %s INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING INDEXES)%s`,
				spec.child, spec.parent, with))
	}

	statements = append(statements, spec.after...)
	statements = append(statements,
		fmt.Sprintf(`ALTER TABLE %s ADD CONSTRAINT %s CHECK (%s >= %d AND %s < %d)`,
			spec.child, rangeConstraint, spec.key, spec.lo, spec.key, spec.hi),
		fmt.Sprintf(`ALTER TABLE %s ATTACH PARTITION %s FOR VALUES FROM (%d) TO (%d)`,
			spec.parent, spec.child, spec.lo, spec.hi),
		fmt.Sprintf(`ALTER TABLE %s DROP CONSTRAINT %s`, spec.child, rangeConstraint),
	)

	if _, err := tx.Exec(ctx, strings.Join(statements, ";\n")); err != nil {
		if isConcurrentCreate(err) {
			// Roll back before reading again: the re-read takes a pool connection of its own,
			// and holding this one while it waits for that is a nested acquire.
			_ = tx.Rollback(ctx)

			if s.partitionAttached(ctx, spec) {
				return nil
			}
		}

		return errors.NewStorageError("[utxoset] create and attach partition %s of %s", spec.child, spec.parent, err)
	}

	if spec.minedWindow != nil {
		// Every stamper, including an older binary, holds this lock while deciding whether
		// a window is missing. Do not wait with the partition DDL locks held.
		var locked bool
		if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock($1, $2)`, int32(stampSessionLockKey1), int32(stampSessionLockKey2)).Scan(&locked); err != nil {
			return errors.NewStorageError("[utxoset] lock tx_mined stamp session", err)
		}
		if !locked {
			return errors.NewProcessingError("[utxoset] stamp is active; retry partition %s next pass", spec.child)
		}

		// Recheck after DDL: old pruners do not take the floor advisory lock. The
		// stamp-complete floor also bounds the dropped floor by a schema constraint.
		var complete uint32
		if err := tx.QueryRow(ctx, `SELECT stamp_complete_floor FROM tx_mined_floor WHERE id = 0 FOR SHARE NOWAIT`).Scan(&complete); err != nil {
			return errors.NewStorageError("[utxoset] recheck tx_mined stamp-complete floor", err)
		}
		if spec.hi <= int64(complete) {
			return nil // rollback removes the partition created above
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return errors.NewStorageError("[utxoset] commit partition attach of %s", spec.child, err)
	}

	s.logger.Infof("[utxoset] created and attached partition %s of %s (%d leaf relations) in %s, including pool and lock waits",
		spec.child, spec.parent, max(spec.hashWays, 1), time.Since(started).Round(time.Microsecond))

	return nil
}

// partitionLockKey2 is the second key of the advisory lock that serialises creating the named
// partition: the name's 32-bit FNV-1a hash. Computed here rather than with hashtext, whose
// output PostgreSQL does not promise to keep across versions. Two names that hash alike only
// make their creations wait for each other.
func partitionLockKey2(child string) int32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(child))

	return int32(h.Sum32()) //nolint:gosec // the lock key is the hash's bits, reinterpreted
}

// isConcurrentCreate reports whether err is what a CREATE reports when another transaction
// created a relation or type of the same name first: a unique violation on a catalog index,
// duplicate_table, or duplicate_object.
func isConcurrentCreate(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}

	switch pgErr.Code {
	case usql.PgErrUniqueViolation, usql.PgErrDuplicateTable, usql.PgErrDuplicateObject:
		return true
	default:
		return false
	}
}

// isCheckViolation reports whether err is a row no constraint or partition accepts: a write into a
// closed tx_below partition, or into one that is gone. The message is checked too, because a storage
// error keeps the message of the *pgconn.PgError it wraps and not the value (see isDeadlock).
func isCheckViolation(err error) bool {
	if err == nil {
		return false
	}

	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23514" {
		return true
	}

	return strings.Contains(err.Error(), "(SQLSTATE 23514)")
}

// partitionAttached reports whether spec's partition is attached to its parent with no detach
// pending. A failed read reports false, so the caller returns the error it already has.
func (s *Store) partitionAttached(ctx context.Context, spec partitionSpec) bool {
	var isPartition, detachPending bool
	if err := s.pool.QueryRow(ctx, partitionStateSQL, spec.parent, spec.child).Scan(&isPartition, &detachPending); err != nil {
		return false
	}

	return isPartition && !detachPending
}
