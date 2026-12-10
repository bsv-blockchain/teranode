package sql

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/usql"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/lib/pq"
)

// laneHandoutLockID is the Postgres advisory lock that serialises lane
// hand-outs across blockchain service pods. It must stay unique among the
// advisory lock ids used on this database and stable across releases.
const laneHandoutLockID int64 = 7_265_726_102

// laneHandoutMu serialises hand-outs on SQLite, where one process owns the file.
var laneHandoutMu sync.Mutex

// openLeaseAttemptHook and renewLeaseAttemptHook, when set, run at the end of each OpenLaneLease
// or granting RenewLaneLease attempt, inside its transaction. They are nil in production. Tests set
// them to make an attempt commit and then report a retriable error, as a lost COMMIT reply would.
var openLeaseAttemptHook, renewLeaseAttemptHook func(tx *sql.Tx) error

// laneState is the latest hand-out in one lane.
type laneState struct {
	used      bool
	first     uint64
	last      uint64
	handedAt  time.Time
	exhausted bool
	// leaseID is the hand-out's lease as the database returns it: the UUID's text on Postgres, its
	// 16 bytes on SQLite. Empty for a hand-out from before the lease.
	leaseID []byte
}

// grantableLanes is the number of lanes a lease can take: 0 to 253. Lane 254 is the coinbase lane
// and 255 the backfill lane, and neither is ever leased.
const grantableLanes = 254

// Close kinds recorded in lane_close.
const (
	closeClean  = "clean"
	closeLapsed = "lapsed"
)

// The lease, in the blockchain database.
//
// A lease is one process's claim on one lane. lane_lease holds one row per lane, updated in place:
// the lane's current lease or its last one, with its times and no positions. lane_handout gets one
// row per grant, and lane_close one insert-only row per ended lease. Each grant in a lane starts one
// above the lane's newest hand-out, whoever held it, so two leases on one lane can never hand out
// the same position, even when one outlives its close. One case starts lower, the handover: a lease
// that closed by a release reporting its last taken position, with no lease on its lane since, is
// continued by the lane's next lease right after that position, and its rows above it, grants it
// never took from, are deleted in the same transaction (handover). Either way a lane's rows rise in
// order of first by time, and a row's positions from its first to one below the next row's first
// (its effective range) are given out, if at all, under that row's lease, which LaneCap's choice of
// cap grant relies on (lane.CapGrant).
//
// A grant request names the last position of the holder's current grant. When the lane's newest
// hand-out is the requesting lease's own and starts right after that position, the request is a
// repeat of one whose reply was lost, and it gets that hand-out back instead of a new one
// (repeatedGrant). So a lost reply leaves no hand-out nobody uses, and a holder's rows follow one
// another with no gap. lane_handout's settles columns and lane_close.settles_first are no longer
// written; a handover writes its release's last taken position to lane_close.settles_last_taken
// (handoverLastTaken).
//
// Times are on the database clock, so a sweep run from any blockchain pod judges every lease by
// the same clock. Closing is one conditional UPDATE from open to closed, and only the caller whose
// UPDATE changed the row writes the close row, so a release and a sweep racing write one.
//
// Open, a renewal that asks for a grant, and the sweep take the hand-out lock, which serialises every
// grant and every sweep.
// On SQLite every lease call takes it, because one process owns the file and concurrent writers on
// a shared cache fail with a table lock instead of waiting.

// OpenLaneLease closes stale leases, then takes a free lane. The holder's own closed lane comes
// first, the most recently closed of them, unless that lease closed clean having taken nothing and
// without a handover; then a lane with no lease row and no hand-out, lowest
// number first; after that the lane closed longest ago, where a lane that has hand-outs but no lease
// row counts as closed at its newest hand-out. Its first grant targets GrantMin positions, or the
// size of the lane's newest hand-out when that is larger, capped by settings.MaxLaneGrant and the
// positions remaining in the lane, and starts right after the last taken position of a lease that
// handed the lane over (handover), or else above the lane's newest hand-out. With no lane free it
// returns a service error, and the caller retries.
// lapsed is how many stale leases it closed first, for the same metric the sweep feeds.
func (s *SQL) OpenLaneLease(ctx context.Context, req options.LaneLeaseOpen) (lane.LeaseID, lane.Grant, int, error) {
	if req.Holder == "" {
		return lane.LeaseID{}, lane.Grant{}, 0, errors.NewInvalidArgumentError("lane lease holder must not be empty")
	}

	if req.GrantMin == 0 {
		return lane.LeaseID{}, lane.Grant{}, 0, errors.NewInvalidArgumentError("lane grant size must be at least 1")
	}

	if req.CloseAfter <= 0 {
		return lane.LeaseID{}, lane.Grant{}, 0, errors.NewInvalidArgumentError("lane lease close time must be positive")
	}

	var (
		id     lane.LeaseID
		grant  lane.Grant
		lapsed int
	)

	err := s.leaseTx(ctx, true, func(tx *sql.Tx) error {
		var err error

		// RetryTx may run this more than once; only the run that commits counts. Each run makes its
		// own lease id: an attempt can commit and still report a retriable error (a lost COMMIT
		// reply), and a retry that reused the id would leave two lane_lease rows under one id. Their
		// lapsed closes would then collide on lane_close's primary key and fail every sweep and open.
		if id, err = lane.NewLeaseID(); err != nil {
			return errors.NewProcessingError("could not make a lane lease id", err)
		}

		if lapsed, err = s.closeStale(ctx, tx, req.CloseAfter); err != nil {
			return err
		}

		chosen, err := s.chooseLeaseLane(ctx, tx, req.Holder)
		if err != nil {
			return err
		}

		from, size, err := s.handover(ctx, tx, chosen, req.GrantMin)
		if err != nil {
			return err
		}

		grant, _, err = s.recordGrant(ctx, tx, id, chosen, size, req.Holder, req.Height, 0, from)
		if err != nil {
			return err
		}

		if _, err = s.laneExec(ctx, tx, openLeaseSQL,
			int(chosen), s.leaseParam(id), req.Holder,
		); err != nil {
			return errors.NewStorageError("could not record the lane lease", err)
		}

		if openLeaseAttemptHook != nil {
			return openLeaseAttemptHook(tx)
		}

		return nil
	})
	if err != nil {
		return lane.LeaseID{}, lane.Grant{}, 0, leaseError("could not open a lane lease", err)
	}

	return id, grant, lapsed, nil
}

// RenewLaneLease records a renewal at the database's now. With WantGrant it also records the next
// grant, targeting Rate × GrantDuration and at least GrantMin, capped by settings.MaxLaneGrant and
// the positions remaining in the lane, or returns the one a lost reply never delivered
// (repeatedGrant). recorded is true when this call wrote the grant, even if a retry of its
// transaction only found that row again, and false when an earlier call wrote it. A lease that is
// closed, or is not the lane's current one, gets closed = true and nothing is written.
func (s *SQL) RenewLaneLease(ctx context.Context, req options.LaneLeaseRenew) (grant lane.Grant, granted, recorded, closed bool, err error) {
	if req.WantGrant && req.GrantMin == 0 {
		return lane.Grant{}, false, false, false, errors.NewInvalidArgumentError("lane grant size must be at least 1")
	}

	err = s.leaseTx(ctx, req.WantGrant, func(tx *sql.Tx) error {
		res, err := s.laneExec(ctx, tx, renewLeaseSQL,
			int(req.Lane), s.leaseParam(req.Lease),
		)
		if err != nil {
			return errors.NewStorageError("could not renew the lane lease", err)
		}

		if n, err := res.RowsAffected(); err != nil {
			return errors.NewStorageError("could not renew the lane lease", err)
		} else if n == 0 {
			// An earlier attempt of this call that rolled back wrote nothing, so keep nothing it set.
			grant, granted, recorded, closed = lane.Grant{}, false, false, true
			return nil
		}

		if !req.WantGrant {
			return nil
		}

		var wrote bool

		grant, wrote, err = s.recordGrant(ctx, tx, req.Lease, req.Lane, grantSize(req.Rate, req.GrantDuration, req.GrantMin), "", req.Height, req.CurrentLast, 0)
		if err != nil {
			return err
		}

		// A retry after a commit whose reply was lost repeats the row this call already wrote.
		granted, recorded = true, recorded || wrote

		if renewLeaseAttemptHook != nil {
			return renewLeaseAttemptHook(tx)
		}

		return nil
	})
	if err != nil {
		return lane.Grant{}, false, false, false, leaseError("could not renew a lane lease", err)
	}

	return grant, granted, recorded, closed, nil
}

// ReleaseLaneLease closes a lease cleanly and records the highest position its holder gave out. A
// release with Handover also records that position in settles_last_taken, where the lane's next
// lease reads it to start right after it (handover). It reports alreadyClosed when the lease was
// closed before, and then writes nothing, so a release repeated after a lost reply, with any
// LastTaken, changes nothing.
func (s *SQL) ReleaseLaneLease(ctx context.Context, req options.LaneLeaseRelease) (alreadyClosed bool, err error) {
	err = s.leaseTx(ctx, false, func(tx *sql.Tx) error {
		res, err := s.laneExec(ctx, tx, releaseLeaseSQL,
			int(req.Lane), s.leaseParam(req.Lease))
		if err != nil {
			return errors.NewStorageError("could not close the lane lease", err)
		}

		if n, err := res.RowsAffected(); err != nil {
			return errors.NewStorageError("could not close the lane lease", err)
		} else if n == 0 {
			alreadyClosed = true
			return nil
		}

		if _, err = s.laneExec(ctx, tx, cleanCloseSQL,
			s.leaseParam(req.Lease), int(req.Lane), closeClean, lane.ToSigned(req.LastTaken), handoverLastTaken(req),
		); err != nil {
			return errors.NewStorageError("could not record the lane lease close", err)
		}

		return nil
	})
	if err != nil {
		return false, leaseError("could not release a lane lease", err)
	}

	return alreadyClosed, nil
}

// CloseStaleLaneLeases closes every open lease whose last renewal is closeAfter or more old on the
// database clock, and records each as lapsed. It returns how many it closed. It takes the hand-out
// lock, as an open does before its own sweep: one UPDATE locks many rows in the order it meets them,
// and a row an update has moved is met in another order by a scan that starts later, so two sweeps
// running at once can deadlock. The conditional close still makes each lease close once.
func (s *SQL) CloseStaleLaneLeases(ctx context.Context, closeAfter time.Duration) (int, error) {
	var closed int

	err := s.leaseTx(ctx, true, func(tx *sql.Tx) error {
		var err error

		closed, err = s.closeStale(ctx, tx, closeAfter)

		return err
	})
	if err != nil {
		return 0, leaseError("could not close stale lane leases", err)
	}

	return closed, nil
}

// leaseTx runs fn in a transaction. With grants true it holds the hand-out lock. On SQLite it
// always holds it; see the comment at the top of this file.
func (s *SQL) leaseTx(ctx context.Context, grants bool, fn func(tx *sql.Tx) error) error {
	if s.engine != util.Postgres {
		laneHandoutMu.Lock()
		defer laneHandoutMu.Unlock()
	}

	return s.db.RetryTx(ctx, &sql.TxOptions{}, func(tx *sql.Tx) error {
		if grants && s.engine == util.Postgres {
			if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, laneHandoutLockID); err != nil {
				return errors.NewStorageError("could not take the lane hand-out lock", err)
			}
		}

		return fn(tx)
	})
}

// closeStale is the sweep's statement. The staleness test sits in the UPDATE itself, so a renewal
// that commits while the sweep waits for the row is seen, and that lease stays open. A lapsed close
// records the lease's newest hand-out as its last position.
func (s *SQL) closeStale(ctx context.Context, tx *sql.Tx, closeAfter time.Duration) (int, error) {
	var (
		rows *sql.Rows
		err  error
	)

	if s.engine == util.Postgres {
		rows, err = tx.QueryContext(ctx, closeStaleSQL.postgres, closeAfter.Microseconds())
	} else {
		rows, err = tx.QueryContext(ctx, closeStaleSQL.sqlite, sqliteOffset(-closeAfter))
	}

	if err != nil {
		return 0, errors.NewStorageError("could not close stale lane leases", err)
	}

	type lapsed struct {
		id   any
		lane int
	}

	var closed []lapsed

	for rows.Next() {
		var (
			l  lapsed
			id []byte
		)

		if err = rows.Scan(&id, &l.lane); err != nil {
			_ = rows.Close()
			return 0, errors.NewStorageError("could not read a stale lane lease", err)
		}

		if s.engine == util.Postgres {
			l.id = string(id)
		} else {
			l.id = id
		}

		closed = append(closed, l)
	}

	if err = rows.Close(); err != nil {
		return 0, errors.NewStorageError("could not read the stale lane leases", err)
	}

	if err = rows.Err(); err != nil {
		return 0, errors.NewStorageError("could not read the stale lane leases", err)
	}

	for _, l := range closed {
		if _, err = s.laneExec(ctx, tx, lapsedCloseSQL,
			l.id, l.lane, closeLapsed,
		); err != nil {
			return 0, errors.NewStorageError("could not record a lapsed lane lease", err)
		}
	}

	return len(closed), nil
}

// chooseLeaseLane applies the lane choice rule. It runs under the hand-out lock. A lane whose last
// lease was holder's own, closed and with positions left, comes first, the most recently closed of
// them, so a process that restarts gets its lane back and, after a clean release, continues it. A
// clean close that took nothing and did not hand over does not count: this build releases that way
// only a lease whose first grant it refused, and the same lane would grant just above it again.
func (s *SQL) chooseLeaseLane(ctx context.Context, tx *sql.Tx, holder string) (uint8, error) {
	leases := make(map[int]sql.NullTime, grantableLanes)

	var (
		own      []int
		ownSince = map[int]time.Time{}
	)

	rows, err := tx.QueryContext(ctx,
		`SELECT l.lane, l.closed_at, l.holder, c.kind, c.last, c.settles_last_taken FROM lane_lease l LEFT JOIN lane_close c ON c.lease_id = l.lease_id`)
	if err != nil {
		return 0, errors.NewStorageError("could not read the lane leases", err)
	}

	for rows.Next() {
		var (
			l               int
			closedAt        sql.NullTime
			h               string
			kind            sql.NullString
			last, lastTaken sql.NullInt64
		)

		if err = rows.Scan(&l, &closedAt, &h, &kind, &last, &lastTaken); err != nil {
			_ = rows.Close()
			return 0, errors.NewStorageError("could not read a lane lease", err)
		}

		leases[l] = closedAt

		refused := kind.String == closeClean && !lastTaken.Valid && last.Int64 == 0

		if h == holder && closedAt.Valid && !refused && l < grantableLanes {
			own = append(own, l)
			ownSince[l] = closedAt.Time
		}
	}

	if err = rows.Close(); err != nil {
		return 0, errors.NewStorageError("could not read the lane leases", err)
	}

	if err = rows.Err(); err != nil {
		return 0, errors.NewStorageError("could not read the lane leases", err)
	}

	sort.SliceStable(own, func(a, b int) bool { return ownSince[own[a]].After(ownSince[own[b]]) })

	for _, l := range own {
		st, err := readLaneState(ctx, tx, uint8(l)) //nolint:gosec // l is below 254
		if err != nil {
			return 0, err
		}

		if !st.exhausted {
			return uint8(l), nil //nolint:gosec // l is below 254
		}
	}

	type candidate struct {
		lane   int
		since  time.Time
		leased bool
	}

	var candidates []candidate

	for l := 0; l < grantableLanes; l++ {
		closedAt, leased := leases[l]
		if leased {
			if closedAt.Valid {
				candidates = append(candidates, candidate{lane: l, since: closedAt.Time, leased: true})
			}

			continue // an open lease holds it
		}

		// A lane with no lease row may still have hand-outs from before the lease.
		st, err := readLaneState(ctx, tx, uint8(l)) //nolint:gosec // l is below 254
		if err != nil {
			return 0, err
		}

		if !st.used {
			// A lane never used comes first, lowest number first.
			return uint8(l), nil //nolint:gosec // l is below 254
		}

		if !st.exhausted {
			candidates = append(candidates, candidate{lane: l, since: st.handedAt})
		}
	}

	sort.SliceStable(candidates, func(a, b int) bool { return candidates[a].since.Before(candidates[b].since) })

	// A closed lane is checked for positions left only once it is the one to choose, so an open
	// reads one hand-out per lane only while lanes without a lease row remain.
	for _, c := range candidates {
		if c.leased {
			st, err := readLaneState(ctx, tx, uint8(c.lane)) //nolint:gosec // c.lane is below 254
			if err != nil {
				return 0, err
			}

			if st.exhausted {
				continue
			}
		}

		return uint8(c.lane), nil //nolint:gosec // c.lane is below 254
	}

	return 0, errors.NewServiceError("no free lane: all %d lanes hold an open lease or are exhausted", grantableLanes)
}

// recordGrant records the lane's next grant: size positions starting one above the lane's newest
// hand-out, or at from when it is not 0 (a handover, which has already deleted the rows at and
// above from). A request repeated after a lost reply gets the hand-out that reply carried instead
// (repeatedGrant); an open passes currentLast 0, which never repeats. recorded reports whether it
// wrote a row, which a repeat does not. It runs under the hand-out lock.
func (s *SQL) recordGrant(ctx context.Context, tx *sql.Tx, id lane.LeaseID, l uint8, size uint64, holder string, height uint32, currentLast, from uint64) (grant lane.Grant, recorded bool, err error) {
	st, err := readLaneState(ctx, tx, l)
	if err != nil {
		return lane.Grant{}, false, err
	}

	if s.repeatedGrant(st, id, currentLast) {
		return lane.Grant{Lane: l, First: st.first, Last: st.last}, false, nil
	}

	first := lane.FirstPosition

	switch {
	case from != 0:
		first = from
	case st.used:
		if st.exhausted {
			return lane.Grant{}, false, errors.NewServiceError("lane %d has no positions left", l)
		}

		first = st.last + 1
	}

	last := lane.MaxPosition
	if size-1 < lane.MaxPosition-first {
		last = first + size - 1
	}

	if holder == "" {
		if err = tx.QueryRowContext(ctx, `SELECT holder FROM lane_lease WHERE lane = $1`, int(l)).Scan(&holder); err != nil {
			return lane.Grant{}, false, errors.NewStorageError("could not read the lane lease holder", err)
		}
	}

	if _, err = s.laneExec(ctx, tx, recordGrantSQL,
		int(l), lane.ToSigned(first), lane.ToSigned(last), holder, int64(height), s.leaseParam(id),
	); err != nil {
		return lane.Grant{}, false, errors.NewStorageError("could not record the lane grant", err)
	}

	return lane.Grant{Lane: l, First: first, Last: last}, true, nil
}

// repeatedGrant reports whether a grant request repeats one that already recorded its grant: the
// lane's newest hand-out is the requesting lease's own and starts right after currentLast, the last
// position of the holder's current grant. A holder has one grant request in flight and asks only
// while it holds no spare, so such a hand-out is one whose reply it never got: a retry after a lost
// reply, or RetryTx running the transaction again after a commit whose reply was lost. Take a holder
// on grant 1 to 500 whose request committed 501 to 1,000 and lost the reply: the retry gets 501 to
// 1,000 again, not 1,001 to 1,500.
func (s *SQL) repeatedGrant(st laneState, id lane.LeaseID, currentLast uint64) bool {
	// A lane with no hand-out has first 0, which no currentLast + 1 is, and no lease.
	return currentLast != 0 && st.first == currentLast+1 && s.heldBy(st, id)
}

// handoverEmptyWalk bounds how many of a lease's rows handoverFrom walks down to find the first of
// a lease that took nothing. Such a lease asked for no grant after its first, so it has one row.
const handoverEmptyWalk = 16

// handover returns where a new lease on lane l starts and the size of its first grant. The size is
// the size of the lane's newest hand-out, the last grant of the lane's previous lease, sized from
// that lease's rate, or grantMin when that is larger or the lane has none, capped by
// settings.MaxLaneGrant. So a process that restarts onto its lane starts with a grant sized to its
// own rate, not the minimum, and no create waits for the next one. The start is 0, which appends
// above the lane's newest hand-out, unless the lane's previous lease handed over (handoverFrom).
// Then the new lease starts right after that lease's last taken position, and the rows at and above
// it, that lease's untaken grants, are deleted: the new lease's grant replaces them. So the lane's
// rows still rise by first in the order they were recorded, and the newest hand-out is still the
// row with the highest first, which the next grant appends above.
func (s *SQL) handover(ctx context.Context, tx *sql.Tx, l uint8, grantMin uint64) (from, size uint64, err error) {
	st, err := readLaneState(ctx, tx, l)
	if err != nil {
		return 0, 0, err
	}

	size = min(grantMin, settings.MaxLaneGrant)
	if st.used {
		size = max(size, min(st.last-st.first+1, settings.MaxLaneGrant))
	}

	if from, err = s.handoverFrom(ctx, tx, l, st); err != nil || from == 0 {
		return 0, size, err
	}

	if replaced, err := s.replaceUntaken(ctx, tx, l, from); err != nil || !replaced {
		return 0, size, err
	}

	return from, size, nil
}

// replaceUntaken deletes lane l's hand-out rows at and above from. A database role granted only
// SELECT and INSERT on lane_handout, as lane_handout needed before the handover, may not delete: on
// Postgres the delete runs under a savepoint, and a refusal rolls back to it and reports false, so
// the open appends as before instead of failing every start. It is logged, since every restart of
// that node then leaves a gap.
func (s *SQL) replaceUntaken(ctx context.Context, tx *sql.Tx, l uint8, from uint64) (bool, error) {
	const replace = `DELETE FROM lane_handout WHERE lane = $1 AND first >= $2`

	if s.engine != util.Postgres {
		if _, err := tx.ExecContext(ctx, replace, int(l), lane.ToSigned(from)); err != nil {
			return false, errors.NewStorageError("could not replace the untaken grants of lane %d", l, err)
		}

		return true, nil
	}

	if _, err := tx.ExecContext(ctx, `SAVEPOINT lane_handover`); err != nil {
		return false, errors.NewStorageError("could not set the savepoint for lane %d's handover", l, err)
	}

	_, err := tx.ExecContext(ctx, replace, int(l), lane.ToSigned(from))

	switch {
	case err == nil:
		return true, nil
	case !isInsufficientPrivilege(err):
		return false, errors.NewStorageError("could not replace the untaken grants of lane %d", l, err)
	}

	if _, rbErr := tx.ExecContext(ctx, `ROLLBACK TO SAVEPOINT lane_handover`); rbErr != nil {
		return false, errors.NewStorageError("could not roll back lane %d's refused handover", l, rbErr)
	}

	s.logger.Warnf("[lane] lane %d's new lease starts above its newest grant, not at %d, because this database role may not DELETE from lane_handout; grant DELETE on lane_handout so a restart continues its lane: %v", l, from, err)

	return false, nil
}

// isInsufficientPrivilege reports whether err is PostgreSQL's 42501, insufficient_privilege.
func isInsufficientPrivilege(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == usql.PgErrInsufficientPriv
	}

	var pqErr *pq.Error
	if errors.As(err, &pqErr) {
		return string(pqErr.Code) == usql.PgErrInsufficientPriv
	}

	return false
}

// handoverFrom returns the position a new lease on lane l starts at when the lane's previous lease
// handed over, and 0 when it did not. It handed over when all of these hold:
//   - its close is clean and carries a last taken position in settles_last_taken with no
//     settles_first. A build from before the handover wrote settles_last_taken only beside
//     settles_first, as a grant's settles pair, which is no handover; a release with no Handover
//     writes neither; a lapsed close writes neither;
//   - it is the lane's newest lease: lane_lease holds one row per lane, the newest;
//   - the reported position lies in one of its own rows, at most the lane's newest row's last, so
//     the row holding it is its own;
//   - every row at or above the start is its own. With the check before it, that also means no
//     row of a later lease, nor one from before the lease, lies above the reported position.
//
// The start is that position plus one, or, for a lease that took nothing (0), its own first
// position: never position 1, and never a position below the lease's first, which an older lease
// may have given out. Above the start, the lease gave out nothing, and every older lease of the lane
// gave out nothing above the lease's first, because each lease starts above everything given out
// before it. So no position the handover gives out again was ever given out.
func (s *SQL) handoverFrom(ctx context.Context, tx *sql.Tx, l uint8, newest laneState) (uint64, error) {
	var (
		closed                  []byte
		kind                    string
		settlesFirst, lastTaken sql.NullInt64
	)

	err := tx.QueryRowContext(ctx,
		`SELECT c.lease_id, c.kind, c.settles_first, c.settles_last_taken FROM lane_lease l JOIN lane_close c ON c.lease_id = l.lease_id WHERE l.lane = $1 AND l.closed_at IS NOT NULL`,
		int(l),
	).Scan(&closed, &kind, &settlesFirst, &lastTaken)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}

	if err != nil {
		return 0, errors.NewStorageError("could not read the close of lane %d's last lease", l, err)
	}

	if kind != closeClean || settlesFirst.Valid || !lastTaken.Valid || !newest.used {
		return 0, nil
	}

	var from uint64

	switch taken := lane.FromSigned(lastTaken.Int64); {
	case taken == 0:
		cur := newest

		for range handoverEmptyWalk {
			below, err := readHandoutBelow(ctx, tx, l, cur.first)
			if err != nil {
				return 0, err
			}

			if !below.used || !bytes.Equal(below.leaseID, closed) {
				from = cur.first
				break
			}

			cur = below
		}

		if from == 0 {
			return 0, nil
		}
	case taken > newest.last || taken >= lane.MaxPosition:
		return 0, nil
	default:
		row, err := readHandoutBelow(ctx, tx, l, taken+1)
		if err != nil {
			return 0, err
		}

		if !row.used || !bytes.Equal(row.leaseID, closed) {
			return 0, nil
		}

		from = taken + 1
	}

	var others int

	if err = tx.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM lane_handout WHERE lane = $1 AND first >= $2 AND (lease_id IS NULL OR lease_id <> $3)`,
		int(l), lane.ToSigned(from), s.scannedLeaseParam(closed),
	).Scan(&others); err != nil {
		return 0, errors.NewStorageError("could not check the rows above lane %d's handover", l, err)
	}

	if others != 0 {
		return 0, nil
	}

	return from, nil
}

// heldBy reports whether the hand-out went to lease id.
func (s *SQL) heldBy(st laneState, id lane.LeaseID) bool {
	if s.engine == util.Postgres {
		return string(st.leaseID) == id.String()
	}

	return bytes.Equal(st.leaseID, id[:])
}

// grantSize targets two minutes of the reported rate, by default, and at least the minimum, capped
// by settings.MaxLaneGrant. It sizes on whole seconds of d, so a positive d under one second gives
// the capped minimum. recordGrant also caps the result at the positions remaining in the lane.
func grantSize(rate uint64, d time.Duration, minimum uint64) uint64 {
	minimum = min(minimum, settings.MaxLaneGrant)

	secs := uint64(d / time.Second)
	if secs == 0 || rate == 0 {
		return minimum
	}

	if rate > settings.MaxLaneGrant/secs {
		return settings.MaxLaneGrant
	}

	return max(minimum, rate*secs)
}

// laneExec runs a lease statement in the form for this database's engine. It passes the constant
// itself to ExecContext, not a string a function returned, so no query is built at run time.
func (s *SQL) laneExec(ctx context.Context, tx *sql.Tx, q engineSQL, args ...any) (sql.Result, error) {
	if s.engine == util.Postgres {
		return tx.ExecContext(ctx, q.postgres, args...)
	}

	return tx.ExecContext(ctx, q.sqlite, args...)
}

// engineSQL is one lease statement written out for each engine. They differ only in how they read
// the database clock: clock_timestamp() on Postgres, strftime on SQLite. Postgres uses
// clock_timestamp, not now, so a grant recorded after waiting for the hand-out lock is stamped after
// the grant it waited for. Each is a constant, so no
// statement is built from pieces at run time.
type engineSQL struct {
	postgres string
	sqlite   string
}

var (
	openLeaseSQL = engineSQL{
		postgres: `
			INSERT INTO lane_lease (lane, lease_id, holder, opened_at, renewed_at, closed_at)
			VALUES ($1, $2, $3, clock_timestamp(), clock_timestamp(), NULL)
			ON CONFLICT (lane) DO UPDATE SET
				lease_id = EXCLUDED.lease_id, holder = EXCLUDED.holder, opened_at = EXCLUDED.opened_at,
				renewed_at = EXCLUDED.renewed_at, closed_at = NULL`,
		sqlite: `
			INSERT INTO lane_lease (lane, lease_id, holder, opened_at, renewed_at, closed_at)
			VALUES ($1, $2, $3, strftime('%Y-%m-%d %H:%M:%f', 'now'), strftime('%Y-%m-%d %H:%M:%f', 'now'), NULL)
			ON CONFLICT (lane) DO UPDATE SET
				lease_id = EXCLUDED.lease_id, holder = EXCLUDED.holder, opened_at = EXCLUDED.opened_at,
				renewed_at = EXCLUDED.renewed_at, closed_at = NULL`,
	}
	renewLeaseSQL = engineSQL{
		postgres: `UPDATE lane_lease SET renewed_at = clock_timestamp() WHERE lane = $1 AND lease_id = $2 AND closed_at IS NULL`,
		sqlite:   `UPDATE lane_lease SET renewed_at = strftime('%Y-%m-%d %H:%M:%f', 'now') WHERE lane = $1 AND lease_id = $2 AND closed_at IS NULL`,
	}
	releaseLeaseSQL = engineSQL{
		postgres: `UPDATE lane_lease SET closed_at = clock_timestamp() WHERE lane = $1 AND lease_id = $2 AND closed_at IS NULL`,
		sqlite:   `UPDATE lane_lease SET closed_at = strftime('%Y-%m-%d %H:%M:%f', 'now') WHERE lane = $1 AND lease_id = $2 AND closed_at IS NULL`,
	}
	cleanCloseSQL = engineSQL{
		postgres: `
			INSERT INTO lane_close (lease_id, lane, kind, last, settles_last_taken, closed_at)
			VALUES ($1, $2, $3, $4, $5, clock_timestamp())`,
		sqlite: `
			INSERT INTO lane_close (lease_id, lane, kind, last, settles_last_taken, closed_at)
			VALUES ($1, $2, $3, $4, $5, strftime('%Y-%m-%d %H:%M:%f', 'now'))`,
	}
	// closeStaleSQL takes the close time as $1: microseconds on Postgres, an SQLite date modifier
	// on SQLite.
	closeStaleSQL = engineSQL{
		postgres: `
			UPDATE lane_lease SET closed_at = clock_timestamp()
			WHERE closed_at IS NULL AND renewed_at <= clock_timestamp() - $1::bigint * interval '1 microsecond'
			RETURNING lease_id, lane`,
		sqlite: `
			UPDATE lane_lease SET closed_at = strftime('%Y-%m-%d %H:%M:%f', 'now')
			WHERE closed_at IS NULL AND renewed_at <= strftime('%Y-%m-%d %H:%M:%f', 'now', $1)
			RETURNING lease_id, lane`,
	}
	lapsedCloseSQL = engineSQL{
		postgres: `
			INSERT INTO lane_close (lease_id, lane, kind, last, settles_first, settles_last_taken, closed_at)
			SELECT $1, $2, $3, h.last, NULL, NULL, clock_timestamp()
			FROM lane_handout h WHERE h.lane = $2 AND h.lease_id = $1
			ORDER BY h.first DESC LIMIT 1`,
		sqlite: `
			INSERT INTO lane_close (lease_id, lane, kind, last, settles_first, settles_last_taken, closed_at)
			SELECT $1, $2, $3, h.last, NULL, NULL, strftime('%Y-%m-%d %H:%M:%f', 'now')
			FROM lane_handout h WHERE h.lane = $2 AND h.lease_id = $1
			ORDER BY h.first DESC LIMIT 1`,
	}
	recordGrantSQL = engineSQL{
		postgres: `
			INSERT INTO lane_handout (lane, first, last, holder, height, handed_at, lease_id)
			VALUES ($1, $2, $3, $4, $5, clock_timestamp(), $6)`,
		sqlite: `
			INSERT INTO lane_handout (lane, first, last, holder, height, handed_at, lease_id)
			VALUES ($1, $2, $3, $4, $5, strftime('%Y-%m-%d %H:%M:%f', 'now'), $6)`,
	}
)

// scannedLeaseParam passes back a lease ID as a query scanned it: the UUID's text on Postgres, its
// 16 bytes on SQLite.
func (s *SQL) scannedLeaseParam(id []byte) any {
	if s.engine == util.Postgres {
		return string(id)
	}

	return id
}

// handoverLastTaken is what a clean close writes to lane_close.settles_last_taken: the release's
// last taken position when it hands over, and NULL when it does not. The column is named for the
// settles pairs an older build wrote there, always beside settles_first; handoverFrom tells the two
// apart by settles_first, which a handover leaves NULL. Renaming it would take DDL on a table every
// node has, which a current schema otherwise never runs.
func handoverLastTaken(req options.LaneLeaseRelease) sql.NullInt64 {
	return sql.NullInt64{Int64: lane.ToSigned(req.LastTaken), Valid: req.Handover}
}

// leaseParam is a lease ID in the form the database keeps: a UUID string on Postgres, 16 bytes on SQLite.
func (s *SQL) leaseParam(id lane.LeaseID) any {
	if s.engine == util.Postgres {
		return id.String()
	}

	return id[:]
}

// sqliteOffset is an SQLite date modifier that moves a time by d, to the millisecond.
func sqliteOffset(d time.Duration) string {
	return fmt.Sprintf("%+.3f seconds", d.Seconds())
}

func leaseError(msg string, err error) error {
	if errors.Is(err, errors.ErrStorageError) || errors.Is(err, errors.ErrServiceError) || errors.Is(err, errors.ErrInvalidArgument) {
		return err
	}

	return errors.NewStorageError(msg, err)
}

// readLaneState reads the latest hand-out in a lane through the primary key.
func readLaneState(ctx context.Context, tx *sql.Tx, l uint8) (laneState, error) {
	return readHandoutBelow(ctx, tx, l, math.MaxInt64)
}

// readHandoutBelow reads the lane's hand-out with the highest first below before, through the
// primary key.
func readHandoutBelow(ctx context.Context, tx *sql.Tx, l uint8, before uint64) (laneState, error) {
	var (
		first, last int64
		handedAt    time.Time
		leaseID     []byte
	)

	err := tx.QueryRowContext(ctx,
		`SELECT first, last, handed_at, lease_id FROM lane_handout WHERE lane = $1 AND first < $2 ORDER BY first DESC LIMIT 1`,
		int(l), lane.ToSigned(before),
	).Scan(&first, &last, &handedAt, &leaseID)
	if errors.Is(err, sql.ErrNoRows) {
		return laneState{}, nil
	}

	if err != nil {
		return laneState{}, errors.NewStorageError("could not read the latest lane hand-out", err)
	}

	lastPos := lane.FromSigned(last)

	return laneState{used: true, first: lane.FromSigned(first), last: lastPos, handedAt: handedAt, exhausted: lastPos >= lane.MaxPosition, leaseID: leaseID}, nil
}
