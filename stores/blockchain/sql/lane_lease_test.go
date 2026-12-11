package sql

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand/v2"
	"net/url"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/test/utils/postgres"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/usql"
	"github.com/stretchr/testify/require"
)

const leaseTestGrantMin = 10_000

// leasableLanes is lanes 0 to 253, written out so a change to the store's own count is caught.
const leasableLanes = 254

// runLaneHandoutTests runs fn against SQLite in memory and, unless -short, Postgres.
func runLaneHandoutTests(t *testing.T, name string, fn func(t *testing.T, s *SQL)) {
	t.Helper()

	t.Run(name+"/sqlite", func(t *testing.T) {
		storeURL, err := url.Parse("sqlitememory:///")
		require.NoError(t, err)

		s, err := New(ulogger.TestLogger{}, storeURL, test.CreateBaseTestSettings(t))
		require.NoError(t, err)

		fn(t, s)
	})

	t.Run(name+"/postgres", func(t *testing.T) {
		if testing.Short() {
			t.Skip("skipping postgres-backed test in -short mode")
		}

		s, cleanup := setupLanePostgresStore(t)
		defer cleanup()

		fn(t, s)
	})
}

func setupLanePostgresStore(t *testing.T) (*SQL, func()) {
	t.Helper()

	connStr, teardown, err := postgres.SetupTestPostgresContainer()
	if err != nil {
		t.Skipf("PostgreSQL container not available: %v", err)
	}

	storeURL, err := url.Parse(connStr)
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, test.CreateBaseTestSettings(t))
	require.NoError(t, err)

	return s, func() { _ = teardown() }
}

func leaseOpen(holder string) options.LaneLeaseOpen {
	return options.LaneLeaseOpen{Holder: holder, Height: 7, GrantMin: leaseTestGrantMin, CloseAfter: 3 * time.Minute}
}

func leaseRenew(id lane.LeaseID, g lane.Grant) options.LaneLeaseRenew {
	return options.LaneLeaseRenew{Lease: id, Lane: g.Lane, Height: 7, GrantMin: leaseTestGrantMin, GrantDuration: 2 * time.Minute}
}

func countRows(t *testing.T, s *SQL, query string, args ...any) int {
	t.Helper()

	var n int
	require.NoError(t, s.db.QueryRowContext(t.Context(), query, args...).Scan(&n))

	return n
}

// ageLeases moves every lease's renewed_at back by d, as if no renewal had come for that long.
func ageLeases(t *testing.T, s *SQL, d time.Duration) {
	t.Helper()

	var err error
	if s.engine == util.Postgres {
		_, err = s.db.ExecContext(t.Context(), `UPDATE lane_lease SET renewed_at = renewed_at - $1::bigint * interval '1 microsecond'`, d.Microseconds())
	} else {
		_, err = s.db.ExecContext(t.Context(), `UPDATE lane_lease SET renewed_at = strftime('%Y-%m-%d %H:%M:%f', renewed_at, $1)`, sqliteOffset(-d))
	}

	require.NoError(t, err)
}

func TestOpenLaneLeaseGrantsTheMinimumOnAFreshLane(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "fresh lane", func(t *testing.T, s *SQL) {
		id, g, _, err := s.OpenLaneLease(t.Context(), leaseOpen("a"))
		require.NoError(t, err)
		require.False(t, id.IsZero())
		require.Equal(t, lane.Grant{Lane: 0, First: 1, Last: leaseTestGrantMin}, g)

		require.Equal(t, 1, countRows(t, s, `SELECT COUNT(*) FROM lane_handout WHERE lease_id = $1`, s.leaseParam(id)))
		require.Equal(t, 1, countRows(t, s, `SELECT COUNT(*) FROM lane_lease WHERE lane = 0 AND lease_id = $1 AND closed_at IS NULL`, s.leaseParam(id)))
	})
}

func TestOpenLaneLeaseStartsAboveTheOldRanges(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "old ranges", func(t *testing.T, s *SQL) {
		base := time.Date(2026, 11, 7, 0, 0, 0, 0, time.UTC)

		// Lane n's old range ends at (n+1) × 10,000,000 and was handed out at a scrambled time, so
		// the two oldest are not the two lowest lanes.
		handedAt := make(map[uint8]time.Time, 254)

		for n := 0; n < 254; n++ {
			at := base.Add(time.Duration((n*37)%254) * time.Minute)
			handedAt[uint8(n)] = at //nolint:gosec // n is below 254

			_, err := s.db.ExecContext(t.Context(),
				`INSERT INTO lane_handout (lane, first, last, holder, height, handed_at) VALUES ($1, $2, $3, 'old', 1, $4)`,
				n, int64(n)*10_000_000+1, int64(n+1)*10_000_000, at)
			require.NoError(t, err)
		}

		lanes := make([]uint8, 0, 254)
		for l := range handedAt {
			lanes = append(lanes, l)
		}

		sort.Slice(lanes, func(i, j int) bool { return handedAt[lanes[i]].Before(handedAt[lanes[j]]) })

		for i := 0; i < 2; i++ {
			_, g, _, err := s.OpenLaneLease(t.Context(), leaseOpen("new"))
			require.NoError(t, err)
			require.Equal(t, lanes[i], g.Lane, "open %d takes the lane idle longest", i)
			require.Equal(t, uint64(g.Lane+1)*10_000_000+1, g.First, "the grant starts one above the lane's old range")
		}
	})
}

func TestOpenLaneLeaseNeverGrantsLanes254And255(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "254 and 255", func(t *testing.T, s *SQL) {
		for i := 0; i < 254; i++ {
			_, g, _, err := s.OpenLaneLease(t.Context(), leaseOpen("a"))
			require.NoError(t, err)
			require.Less(t, int(g.Lane), 254)
		}

		_, _, _, err := s.OpenLaneLease(t.Context(), leaseOpen("a"))
		require.Error(t, err)

		require.Equal(t, 254, countRows(t, s, `SELECT COUNT(DISTINCT lane) FROM lane_lease`))
	})
}

func TestRenewLaneLeaseSizesTheGrantByRate(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "rate", func(t *testing.T, s *SQL) {
		id, g, _, err := s.OpenLaneLease(t.Context(), leaseOpen("a"))
		require.NoError(t, err)

		r := leaseRenew(id, g)
		r.Rate, r.WantGrant = 90_000, true

		g2, granted, _, closed, err := s.RenewLaneLease(t.Context(), r)
		require.NoError(t, err)
		require.True(t, granted)
		require.False(t, closed)
		require.Equal(t, lane.Grant{Lane: g.Lane, First: g.Last + 1, Last: g.Last + 10_800_000}, g2)

		r.Rate = 50

		g3, granted, _, _, err := s.RenewLaneLease(t.Context(), r)
		require.NoError(t, err)
		require.True(t, granted)
		require.Equal(t, uint64(leaseTestGrantMin), g3.Len())
		require.Equal(t, g2.Last+1, g3.First)
	})
}

func TestRenewLaneLeaseWithoutAGrantWritesNoHandoutRow(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "no grant", func(t *testing.T, s *SQL) {
		id, g, _, err := s.OpenLaneLease(t.Context(), leaseOpen("a"))
		require.NoError(t, err)

		r := leaseRenew(id, g)
		r.Rate = 100

		_, granted, _, closed, err := s.RenewLaneLease(t.Context(), r)
		require.NoError(t, err)
		require.False(t, granted)
		require.False(t, closed)
		require.Equal(t, 1, countRows(t, s, `SELECT COUNT(*) FROM lane_handout`))
	})
}

// A grant request that names the last position of the holder's current grant, repeated after a lost
// reply, gets the grant the first one recorded, adds no hand-out row and reports none recorded.
func TestRenewLaneLeaseRepeatsAGrantWhoseReplyWasLost(t *testing.T) {
	runLaneHandoutTests(t, "repeat", func(t *testing.T, s *SQL) {
		id, g, _, err := s.OpenLaneLease(t.Context(), leaseOpen("a"))
		require.NoError(t, err)

		r := leaseRenew(id, g)
		r.WantGrant, r.CurrentLast = true, g.Last

		first, granted, recorded, closed, err := s.RenewLaneLease(t.Context(), r)
		require.NoError(t, err)
		require.True(t, granted)
		require.True(t, recorded)
		require.False(t, closed)
		require.Equal(t, g.Last+1, first.First)
		require.Equal(t, 2, countRows(t, s, `SELECT COUNT(*) FROM lane_handout WHERE lane = $1`, int(g.Lane)))

		again, granted, recorded, closed, err := s.RenewLaneLease(t.Context(), r)
		require.NoError(t, err)
		require.True(t, granted)
		require.False(t, recorded, "a repeat writes no row")
		require.False(t, closed)
		require.Equal(t, first, again, "the repeat gets the grant the lost reply carried")
		require.Equal(t, 2, countRows(t, s, `SELECT COUNT(*) FROM lane_handout WHERE lane = $1`, int(g.Lane)))

		r.CurrentLast = first.Last

		next, _, _, _, err := s.RenewLaneLease(t.Context(), r)
		require.NoError(t, err)
		require.Equal(t, first.Last+1, next.First, "a request for the grant after the repeated one is a new grant")
		require.Equal(t, 3, countRows(t, s, `SELECT COUNT(*) FROM lane_handout WHERE lane = $1`, int(g.Lane)))

		checkLaneInvariants(t, s)
	})
}

// A request with no current last, or one the newest hand-out does not follow, is a new grant above
// the newest hand-out, even when that hand-out is the holder's own.
func TestRenewLaneLeaseAppendsWhenNothingIsRepeated(t *testing.T) {
	for _, c := range []struct {
		name        string
		currentLast func(g, newest lane.Grant) uint64
	}{
		{"no current last", func(lane.Grant, lane.Grant) uint64 { return 0 }},
		{"the newest's own last", func(_, newest lane.Grant) uint64 { return newest.Last }},
		{"below the newest's first", func(g, _ lane.Grant) uint64 { return g.Last - 1 }},
		{"far above the newest", func(_, newest lane.Grant) uint64 { return newest.Last + 5 }},
	} {
		runLaneHandoutTests(t, c.name, func(t *testing.T, s *SQL) {
			id, g, _, err := s.OpenLaneLease(t.Context(), leaseOpen("a"))
			require.NoError(t, err)

			r := leaseRenew(id, g)
			r.WantGrant, r.CurrentLast = true, g.Last

			newest, _, _, _, err := s.RenewLaneLease(t.Context(), r)
			require.NoError(t, err)

			r.CurrentLast = c.currentLast(g, newest)

			got, granted, _, _, err := s.RenewLaneLease(t.Context(), r)
			require.NoError(t, err)
			require.True(t, granted)
			require.Equal(t, newest.Last+1, got.First, "the grant starts above the newest hand-out")
			require.Equal(t, uint64(leaseTestGrantMin), got.Len())
			require.Equal(t, 3, countRows(t, s, `SELECT COUNT(*) FROM lane_handout WHERE lane = $1`, int(g.Lane)))

			checkLaneInvariants(t, s)
		})
	}
}

// RetryTx running a grant request again after a commit whose reply was lost returns one grant and
// leaves one new hand-out row. After a commit that rolled back and a close, it returns only the close.
func TestRenewLaneLeaseRetryAfterALostCommitReturnsOneGrant(t *testing.T) {
	for _, tc := range []struct {
		name string
		// first ends the first attempt's transaction and does what happens before the retry.
		first  func(t *testing.T, s *SQL, tx *sql.Tx, l uint8)
		closed bool
		rows   int
	}{
		{"lost commit", func(t *testing.T, _ *SQL, tx *sql.Tx, _ uint8) { require.NoError(t, tx.Commit()) }, false, 2},
		{"rolled back, then closed", func(t *testing.T, s *SQL, tx *sql.Tx, l uint8) {
			require.NoError(t, tx.Rollback())

			_, err := s.db.ExecContext(t.Context(), `UPDATE lane_lease SET closed_at = renewed_at WHERE lane = $1`, int(l))
			require.NoError(t, err)
		}, true, 1},
	} {
		runLaneHandoutTests(t, tc.name, func(t *testing.T, s *SQL) {
			// Postgres retries are off unless postgres_retryEnabled is set; this is the retrying case.
			s.db.SetRetryConfig(usql.RetryConfig{MaxAttempts: 3, BaseDelay: time.Millisecond, Enabled: true})

			id, g, _, err := s.OpenLaneLease(t.Context(), leaseOpen("a"))
			require.NoError(t, err)

			attempts := 0
			renewLeaseAttemptHook = func(tx *sql.Tx) error {
				attempts++
				if attempts > 1 {
					return nil
				}

				tc.first(t, s, tx, g.Lane)

				return errors.NewServiceError("connection reset by peer")
			}

			defer func() { renewLeaseAttemptHook = nil }()

			r := leaseRenew(id, g)
			r.WantGrant, r.CurrentLast = true, g.Last

			got, granted, recorded, closed, err := s.RenewLaneLease(t.Context(), r)
			require.NoError(t, err)
			require.Equal(t, tc.closed, closed)
			require.Equal(t, !tc.closed, granted)
			require.Equal(t, !tc.closed, recorded, "the row is this call's, though the retry found it already written")
			require.Equal(t, tc.rows, countRows(t, s, `SELECT COUNT(*) FROM lane_handout WHERE lane = $1`, int(g.Lane)), "the retry added no row")

			if tc.closed {
				// The test closed the lease without its close row, so the invariants do not hold.
				require.Equal(t, lane.Grant{}, got, "nothing from the attempt that rolled back")

				return
			}

			require.Equal(t, 2, attempts, "the lost commit must be retried")
			require.Equal(t, g.Last+1, got.First)
			checkLaneInvariants(t, s)
		})
	}
}

// A repeat never returns another lease's hand-out, nor one from before the lease system, even when
// currentLast + 1 is the newest row's first.
func TestRecordGrantNeverRepeatsAnotherLeasesHandout(t *testing.T) {
	runLaneHandoutTests(t, "another lease", func(t *testing.T, s *SQL) {
		mine, g, _, err := s.OpenLaneLease(t.Context(), leaseOpen("a"))
		require.NoError(t, err)

		r := leaseRenew(mine, g)
		r.WantGrant = true

		newest, _, _, _, err := s.RenewLaneLease(t.Context(), r)
		require.NoError(t, err)

		theirs, err := lane.NewLeaseID()
		require.NoError(t, err)

		record := func(id lane.LeaseID, currentLast uint64) lane.Grant {
			tx, err := s.db.BeginTx(t.Context(), nil)
			require.NoError(t, err)

			got, _, err := s.recordGrant(t.Context(), tx, id, g.Lane, 50, "b", 7, currentLast, 0)
			require.NoError(t, err)
			require.NoError(t, tx.Commit())

			return got
		}

		other := record(theirs, g.Last)
		require.Equal(t, newest.Last+1, other.First, "a grant above the newest row, not that row")
		require.Equal(t, 3, countRows(t, s, `SELECT COUNT(*) FROM lane_handout WHERE lane = $1`, int(g.Lane)))

		// The newest row is now theirs, so my own repeat of the one before it is not a repeat either.
		again := record(mine, newest.Last)
		require.Equal(t, other.Last+1, again.First)

		// A row from before the lease system has no lease at all.
		recordTestGrant(t, s, g.Lane, again.Last+1, again.Last+100, 7)

		old := record(mine, again.Last)
		require.Equal(t, again.Last+101, old.First)
		require.Equal(t, 6, countRows(t, s, `SELECT COUNT(*) FROM lane_handout WHERE lane = $1`, int(g.Lane)))

		checkLaneInvariants(t, s)
	})
}

func TestSweepRecordsTheNewestHandoutOnALapsedClose(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "lapsed", func(t *testing.T, s *SQL) {
		id, g, _, err := s.OpenLaneLease(t.Context(), leaseOpen("a"))
		require.NoError(t, err)

		r := leaseRenew(id, g)
		r.WantGrant = true

		g2, _, _, _, err := s.RenewLaneLease(t.Context(), r)
		require.NoError(t, err)

		// A second lease on another lane takes a grant after this one, so "newest" must mean this
		// lease's newest hand-out, not the table's.
		_, _, _, err = s.OpenLaneLease(t.Context(), leaseOpen("b"))
		require.NoError(t, err)

		ageLeases(t, s, time.Hour)

		n, err := s.CloseStaleLaneLeases(t.Context(), 30*time.Minute)
		require.NoError(t, err)
		require.Equal(t, 2, n)

		var (
			kind string
			last int64
		)

		require.NoError(t, s.db.QueryRowContext(t.Context(),
			`SELECT kind, last FROM lane_close WHERE lease_id = $1`, s.leaseParam(id)).Scan(&kind, &last))
		require.Equal(t, "lapsed", kind)
		require.Equal(t, int64(g2.Last), last, "the lease's newest hand-out") //nolint:gosec // test positions are small
	})
}

// An open closes stale leases before it chooses a lane, and reports how many, so the service can
// count them with the sweep's lapsed closes.
func TestOpenReportsTheStaleLeasesItCloses(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "open-lapsed", func(t *testing.T, s *SQL) {
		for _, holder := range []string{"a", "b"} {
			_, _, _, err := s.OpenLaneLease(t.Context(), leaseOpen(holder))
			require.NoError(t, err)
		}

		ageLeases(t, s, time.Hour)

		open := leaseOpen("c")
		open.CloseAfter = 30 * time.Minute

		_, _, lapsed, err := s.OpenLaneLease(t.Context(), open)
		require.NoError(t, err)
		require.Equal(t, 2, lapsed)
		require.Equal(t, 2, countRows(t, s, `SELECT COUNT(*) FROM lane_close WHERE kind = 'lapsed'`))
	})
}

// An open whose first attempt commits but reports a retriable error (a lost COMMIT reply) is
// retried by RetryTx. The retry must take a new lease id, or the two committed leases share one id
// and, once both lapse, their two lapsed closes collide on lane_close's primary key: the sweep, and
// every open that sweeps first, would then fail for good.
func TestOpenLaneLeaseRetryAfterALostCommitTakesANewID(t *testing.T) {
	runLaneHandoutTests(t, "lost commit", func(t *testing.T, s *SQL) {
		// Postgres retries are off unless postgres_retryEnabled is set; this is the retrying case.
		s.db.SetRetryConfig(usql.RetryConfig{MaxAttempts: 3, BaseDelay: time.Millisecond, Enabled: true})

		attempts := 0
		openLeaseAttemptHook = func(tx *sql.Tx) error {
			attempts++
			if attempts > 1 {
				return nil
			}

			require.NoError(t, tx.Commit())

			return errors.NewServiceError("connection reset by peer")
		}

		defer func() { openLeaseAttemptHook = nil }()

		id, _, _, err := s.OpenLaneLease(t.Context(), leaseOpen("a"))
		require.NoError(t, err)
		require.Equal(t, 2, attempts, "the lost commit must be retried")

		openLeaseAttemptHook = nil

		require.Equal(t, 2, countRows(t, s, `SELECT COUNT(*) FROM lane_lease WHERE closed_at IS NULL`))
		require.Equal(t, 2, countRows(t, s, `SELECT COUNT(DISTINCT lease_id) FROM lane_lease`), "each attempt takes its own lease id")
		require.Equal(t, 1, countRows(t, s, `SELECT COUNT(*) FROM lane_lease WHERE lease_id = $1`, s.leaseParam(id)), "the returned id is the committed retry's")

		ageLeases(t, s, time.Hour)

		closed, err := s.CloseStaleLaneLeases(t.Context(), 30*time.Minute)
		require.NoError(t, err)
		require.Equal(t, 2, closed)

		_, _, _, err = s.OpenLaneLease(t.Context(), leaseOpen("b"))
		require.NoError(t, err)
	})
}

func TestRenewAndReleaseOfAClosedLeaseAreRefused(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "closed", func(t *testing.T, s *SQL) {
		id, g, _, err := s.OpenLaneLease(t.Context(), leaseOpen("a"))
		require.NoError(t, err)

		already, err := s.ReleaseLaneLease(t.Context(), options.LaneLeaseRelease{Lease: id, Lane: g.Lane, LastTaken: g.First})
		require.NoError(t, err)
		require.False(t, already)

		r := leaseRenew(id, g)
		r.WantGrant = true

		_, granted, _, closed, err := s.RenewLaneLease(t.Context(), r)
		require.NoError(t, err)
		require.True(t, closed)
		require.False(t, granted)
		require.Equal(t, 1, countRows(t, s, `SELECT COUNT(*) FROM lane_handout`), "a closed lease gets no grant")

		r.WantGrant = false

		_, _, _, closed, err = s.RenewLaneLease(t.Context(), r)
		require.NoError(t, err)
		require.True(t, closed)

		already, err = s.ReleaseLaneLease(t.Context(), options.LaneLeaseRelease{Lease: id, Lane: g.Lane})
		require.NoError(t, err)
		require.True(t, already)
		require.Equal(t, 1, countRows(t, s, `SELECT COUNT(*) FROM lane_close WHERE lease_id = $1`, s.leaseParam(id)))
	})
}

func TestReleaseAndSweepRaceWriteOneCloseRow(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "race", func(t *testing.T, s *SQL) {
		for i := 0; i < 50; i++ {
			id, g, _, err := s.OpenLaneLease(t.Context(), leaseOpen("a"))
			require.NoError(t, err)

			var (
				wg       sync.WaitGroup
				already  bool
				swept    int
				relErr   error
				sweepErr error
			)

			wg.Add(2)

			go func() {
				defer wg.Done()

				already, relErr = s.ReleaseLaneLease(context.Background(), options.LaneLeaseRelease{Lease: id, Lane: g.Lane, LastTaken: g.First})
			}()

			go func() {
				defer wg.Done()

				swept, sweepErr = s.CloseStaleLaneLeases(context.Background(), 0)
			}()

			wg.Wait()
			require.NoError(t, relErr)
			require.NoError(t, sweepErr)
			require.Equal(t, 1, countRows(t, s, `SELECT COUNT(*) FROM lane_close WHERE lease_id = $1`, s.leaseParam(id)))

			var kind string
			require.NoError(t, s.db.QueryRowContext(t.Context(), `SELECT kind FROM lane_close WHERE lease_id = $1`, s.leaseParam(id)).Scan(&kind))

			if already {
				require.Equal(t, "lapsed", kind)
				require.Equal(t, 1, swept)
			} else {
				require.Equal(t, "clean", kind)
				require.Equal(t, 0, swept)
			}
		}
	})
}

// TestTwoLeasesOnOneLaneNeverSharePosition is the end-state test of the store: leases open, take
// grants, release or lapse and lanes pass between them, and no two hand-outs in a lane ever overlap.
func TestTwoLeasesOnOneLaneNeverSharePosition(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "end state", func(t *testing.T, s *SQL) {
		const (
			workers = 8
			loops   = 200
		)

		var wg sync.WaitGroup

		errs := make(chan error, workers)

		for w := 0; w < workers; w++ {
			wg.Add(1)

			go func(seed uint64) {
				defer wg.Done()

				rng := rand.New(rand.NewPCG(seed, seed)) //nolint:gosec // test randomness
				ctx := context.Background()

				for i := 0; i < loops; i++ {
					id, g, _, err := s.OpenLaneLease(ctx, leaseOpen("w"))
					if err != nil {
						errs <- err
						return
					}

					taken := g.First
					cur := g

					for k := 0; k < 2+rng.IntN(2); k++ {
						r := leaseRenew(id, cur)
						r.WantGrant, r.Rate = true, 100
						r.CurrentLast = cur.Last

						next, granted, _, closed, err := s.RenewLaneLease(ctx, r)
						if err != nil {
							errs <- err
							return
						}

						if closed {
							break
						}

						if granted {
							cur = next
							taken = next.First
						}
					}

					switch rng.IntN(3) {
					case 0:
						if _, err := s.CloseStaleLaneLeases(ctx, 0); err != nil {
							errs <- err
							return
						}
					default:
						if _, err := s.ReleaseLaneLease(ctx, options.LaneLeaseRelease{Lease: id, Lane: cur.Lane, LastTaken: taken}); err != nil {
							errs <- err
							return
						}
					}
				}
			}(uint64(w + 1)) //nolint:gosec // w is small
		}

		wg.Wait()
		close(errs)

		for err := range errs {
			require.NoError(t, err)
		}

		require.Greater(t, countRows(t, s, `SELECT COUNT(*) FROM lane_handout`), workers*loops)
		require.Positive(t, countRows(t, s, `SELECT COUNT(*) FROM lane_close`))
		checkLaneInvariants(t, s)
	})
}

func TestSweepClosesOnlyLeasesPastTheCloseTime(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "close time", func(t *testing.T, s *SQL) {
		for i := 0; i < 2; i++ {
			_, _, _, err := s.OpenLaneLease(t.Context(), leaseOpen("old"))
			require.NoError(t, err)
		}

		ageLeases(t, s, 10*time.Minute)

		// This open's own sweep must close nothing, so the sweep below is the one under test.
		open := leaseOpen("new")
		open.CloseAfter = time.Hour

		fresh, _, lapsed, err := s.OpenLaneLease(t.Context(), open)
		require.NoError(t, err)
		require.Zero(t, lapsed)

		closed, err := s.CloseStaleLaneLeases(t.Context(), 3*time.Minute)
		require.NoError(t, err)
		require.Equal(t, 2, closed)
		require.Equal(t, 1, countRows(t, s, `SELECT COUNT(*) FROM lane_lease WHERE lease_id = $1 AND closed_at IS NULL`, s.leaseParam(fresh)))
	})
}

func TestLaneLeaseDDLIsANoOpOnACurrentSchema(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	if testing.Short() {
		t.Skip("skipping postgres-backed test in -short mode")
	}

	dbURL, db := newSchemaTestDB(t)

	s, err := New(ulogger.TestLogger{}, dbURL, test.CreateBaseTestSettings(t))
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	// A database a soak of the range hand-out left behind: lane_handout without the lease columns,
	// and no lease or close table. The schema setup must bring it up to date.
	for _, stmt := range []string{
		`DROP TABLE lane_lease`,
		`DROP TABLE lane_close`,
		`ALTER TABLE lane_handout DROP COLUMN lease_id`,
		`ALTER TABLE lane_handout DROP COLUMN settles_first`,
		`ALTER TABLE lane_handout DROP COLUMN settles_last_taken`,
	} {
		_, err = db.Exec(stmt)
		require.NoError(t, err, stmt)
	}

	require.NoError(t, createPostgresSchema(ulogger.TestLogger{}, db, true))

	var n int
	require.NoError(t, db.QueryRow(`SELECT COUNT(*) FROM information_schema.columns WHERE table_name = 'lane_handout' AND column_name IN ('lease_id', 'settles_first', 'settles_last_taken')`).Scan(&n))
	require.Equal(t, 3, n)

	for _, table := range []string{"lane_lease", "lane_close"} {
		var exists bool
		require.NoError(t, db.QueryRow(`SELECT to_regclass($1) IS NOT NULL`, table).Scan(&exists))
		require.True(t, exists, table)
	}

	// With everything in place, a role without CREATE runs no DDL at all.
	role := testRoleName("lease_no_ddl", dbURL)
	for _, stmt := range []string{
		"CREATE ROLE " + role + " LOGIN PASSWORD '" + role + "'",
		`REVOKE CREATE ON SCHEMA public FROM PUBLIC`,
		"GRANT USAGE ON SCHEMA public TO " + role,
		"GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO " + role,
	} {
		_, err = db.Exec(stmt)
		require.NoError(t, err, stmt)
	}

	nodeURL := *dbURL
	nodeURL.User = url.UserPassword(role, role)

	nodeDB, err := usql.Open("postgres", nodeURL.String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = nodeDB.Close() })

	_, err = nodeDB.Exec(`ALTER TABLE lane_handout ADD COLUMN IF NOT EXISTS lease_id UUID`)
	require.Error(t, err, "the role must not own the table for this test to mean anything")

	require.NoError(t, createPostgresSchema(ulogger.TestLogger{}, nodeDB, true))
}

// An exhausted lane, one whose last hand-out reached the last position, is never chosen, even when it
// is the lane closed longest ago.
func TestOpenLaneLeaseSkipsAnExhaustedLane(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "exhausted", func(t *testing.T, s *SQL) {
		id, g, _, err := s.OpenLaneLease(t.Context(), leaseOpen("a"))
		require.NoError(t, err)
		require.Equal(t, uint8(0), g.Lane)

		// No one grant can use up a lane (settings.MaxLaneGrant), so an older hand-out takes lane 0
		// to within ten positions of its end, and the next grant takes the rest.
		_, err = s.db.ExecContext(t.Context(),
			`INSERT INTO lane_handout (lane, first, last, holder, height, handed_at) VALUES (0, $1, $2, 'a', 1, $3)`,
			lane.ToSigned(g.Last+1), lane.ToSigned(lane.MaxPosition-10), time.Now())
		require.NoError(t, err)

		r := leaseRenew(id, g)
		r.WantGrant, r.Rate = true, lane.MaxPosition

		last, _, _, _, err := s.RenewLaneLease(t.Context(), r)
		require.NoError(t, err)
		require.Equal(t, lane.MaxPosition-9, last.First)
		require.Equal(t, lane.MaxPosition, last.Last, "a grant is capped at the last position")

		// With no position left, the next grant request is refused and records nothing.
		rows := countRows(t, s, `SELECT COUNT(*) FROM lane_handout WHERE lane = 0`)
		r.CurrentLast = last.Last
		_, _, _, _, err = s.RenewLaneLease(t.Context(), r)
		require.ErrorIs(t, err, errors.ErrServiceError)
		require.Equal(t, rows, countRows(t, s, `SELECT COUNT(*) FROM lane_handout WHERE lane = 0`))

		_, err = s.ReleaseLaneLease(t.Context(), options.LaneLeaseRelease{Lease: id, Lane: g.Lane, LastTaken: g.First})
		require.NoError(t, err)

		// Every other lane has a hand-out from after lane 0 closed, so lane 0 is the one closed
		// longest ago.
		for l := 1; l < 254; l++ {
			_, err = s.db.ExecContext(t.Context(),
				`INSERT INTO lane_handout (lane, first, last, holder, height, handed_at) VALUES ($1, 1, 10, 'old', 1, $2)`,
				l, time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC))
			require.NoError(t, err)
		}

		_, g2, _, err := s.OpenLaneLease(t.Context(), leaseOpen("b"))
		require.NoError(t, err)
		require.NotEqual(t, uint8(0), g2.Lane, "the exhausted lane is skipped")
		require.Equal(t, uint64(11), g2.First)
	})
}

// A lane with no lease row can be exhausted by hand-outs from before the lease. However long ago
// its last hand-out, an open skips it.
func TestOpenLaneLeaseSkipsAnExhaustedLaneWithNoLease(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "exhausted without lease", func(t *testing.T, s *SQL) {
		_, err := s.db.ExecContext(t.Context(),
			`INSERT INTO lane_handout (lane, first, last, holder, height, handed_at) VALUES (0, 1, $1, 'old', 1, $2)`,
			int64(lane.MaxPosition), time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC))
		require.NoError(t, err)

		useUpLanesFrom(t, s, 1)

		_, g, _, err := s.OpenLaneLease(t.Context(), leaseOpen("a"))
		require.NoError(t, err)
		require.Equal(t, uint8(1), g.Lane, "the exhausted lane 0 is skipped although its hand-out is the oldest")
		require.Equal(t, uint64(20_000_001), g.First)
	})
}

// useUpLanesFrom inserts one hand-out in each lane from first to 253, stamped a day ahead, so
// none of them is never-used and each is a later pick than any lease closed now.
func useUpLanesFrom(t *testing.T, s *SQL, first int) {
	t.Helper()

	at := time.Now().Add(24 * time.Hour)

	for n := first; n < grantableLanes; n++ {
		_, err := s.db.ExecContext(t.Context(),
			`INSERT INTO lane_handout (lane, first, last, holder, height, handed_at) VALUES ($1, $2, $3, 'old', 1, $4)`,
			n, int64(n)*10_000_000+1, int64(n+1)*10_000_000, at)
		require.NoError(t, err)
	}
}

func TestRenewAndReleaseOfAnOldLeaseLeaveTheLaneNewLeaseAlone(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "old lease on reused lane", func(t *testing.T, s *SQL) {
		oldID, oldGrant, _, err := s.OpenLaneLease(t.Context(), leaseOpen("old"))
		require.NoError(t, err)
		require.Equal(t, uint8(0), oldGrant.Lane)

		// Lane 0 is the only closed lane and every other lane has been used, so the next open
		// must reuse lane 0.
		useUpLanesFrom(t, s, 1)
		ageLeases(t, s, 10*time.Minute)

		closed, err := s.CloseStaleLaneLeases(t.Context(), 3*time.Minute)
		require.NoError(t, err)
		require.Equal(t, 1, closed)

		newID, newGrant, _, err := s.OpenLaneLease(t.Context(), leaseOpen("new"))
		require.NoError(t, err)
		require.Equal(t, uint8(0), newGrant.Lane, "the new lease reuses the lane")
		require.NotEqual(t, oldID, newID)

		handouts := countRows(t, s, `SELECT COUNT(*) FROM lane_handout WHERE lane = 0`)

		r := leaseRenew(oldID, oldGrant)
		r.WantGrant = true

		_, granted, _, closedLease, err := s.RenewLaneLease(t.Context(), r)
		require.NoError(t, err)
		require.True(t, closedLease, "the old lease is not the lane's current one")
		require.False(t, granted)
		require.Equal(t, handouts, countRows(t, s, `SELECT COUNT(*) FROM lane_handout WHERE lane = 0`), "no grant for the old lease")

		already, err := s.ReleaseLaneLease(t.Context(), options.LaneLeaseRelease{Lease: oldID, Lane: oldGrant.Lane, LastTaken: oldGrant.First})
		require.NoError(t, err)
		require.True(t, already)

		require.Equal(t, 1, countRows(t, s, `SELECT COUNT(*) FROM lane_lease WHERE lane = 0 AND lease_id = $1 AND closed_at IS NULL`, s.leaseParam(newID)),
			"the new lease is still open")
		require.Equal(t, 0, countRows(t, s, `SELECT COUNT(*) FROM lane_close WHERE lease_id = $1 AND kind = $2`, s.leaseParam(newID), closeClean))
	})
}

func TestOpenLaneLeaseTakesTheLaneClosedLongestAgo(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "closed longest ago", func(t *testing.T, s *SQL) {
		ids := make([]lane.LeaseID, 3)
		grants := make([]lane.Grant, 3)

		for i := range ids {
			var err error

			ids[i], grants[i], _, err = s.OpenLaneLease(t.Context(), leaseOpen("a"))
			require.NoError(t, err)
			require.Equal(t, uint8(i), grants[i].Lane) //nolint:gosec // i is below 3
		}

		// Lane 1 closes first, then lane 0; lane 2 stays open. Lane 0 is the lower number, so
		// only the closing time can make lane 1 the choice.
		for _, i := range []int{1, 0} {
			already, err := s.ReleaseLaneLease(t.Context(), options.LaneLeaseRelease{Lease: ids[i], Lane: grants[i].Lane, LastTaken: grants[i].First})
			require.NoError(t, err)
			require.False(t, already)

			time.Sleep(20 * time.Millisecond)
		}

		useUpLanesFrom(t, s, 3)

		_, g, _, err := s.OpenLaneLease(t.Context(), leaseOpen("b"))
		require.NoError(t, err)
		require.Equal(t, uint8(1), g.Lane, "the lane closed longest ago comes first")
	})
}

// openFor opens a lease for holder.
func openFor(t *testing.T, s *SQL, holder string) (lane.LeaseID, lane.Grant) {
	t.Helper()

	id, g, _, err := s.OpenLaneLease(t.Context(), leaseOpen(holder))
	require.NoError(t, err)

	return id, g
}

// grantAfter asks lease id for the grant after cur at rate.
func grantAfter(t *testing.T, s *SQL, id lane.LeaseID, cur lane.Grant, rate uint64) lane.Grant {
	t.Helper()

	req := leaseRenew(id, cur)
	req.WantGrant, req.CurrentLast, req.Rate = true, cur.Last, rate

	g, granted, _, closed, err := s.RenewLaneLease(t.Context(), req)
	require.NoError(t, err)
	require.True(t, granted)
	require.False(t, closed)

	return g
}

// releaseWith releases lease id on lane l, reporting lastTaken, and returns alreadyClosed.
func releaseWith(t *testing.T, s *SQL, id lane.LeaseID, l uint8, lastTaken uint64, handover bool) bool {
	t.Helper()

	already, err := s.ReleaseLaneLease(t.Context(), options.LaneLeaseRelease{Lease: id, Lane: l, LastTaken: lastTaken, Handover: handover})
	require.NoError(t, err)

	return already
}

// laneRanges is lane l's hand-out rows as first and last, by first.
func laneRanges(t *testing.T, s *SQL, l uint8) [][2]uint64 {
	t.Helper()

	rows, err := s.db.QueryContext(t.Context(), `SELECT first, last FROM lane_handout WHERE lane = $1 ORDER BY first`, int(l))
	require.NoError(t, err)

	var out [][2]uint64

	for rows.Next() {
		var first, last int64

		require.NoError(t, rows.Scan(&first, &last))
		out = append(out, [2]uint64{lane.FromSigned(first), lane.FromSigned(last)})
	}

	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())

	return out
}

// A lease opened on a lane whose previous lease released cleanly with a handover starts right after
// that lease's last taken position, sized like its last grant, and replaces its untaken grants. Every
// other close appends above the lane's newest hand-out, and no position goes to two leases.
func TestOpenLaneLeaseHandsOver(t *testing.T) {
	runLaneHandoutTests(t, "inside a grant, on the holder's own lane", func(t *testing.T, s *SQL) {
		id, g1 := openFor(t, s, "pod")
		g2 := grantAfter(t, s, id, g1, 0)
		require.Equal(t, lane.Grant{Lane: 0, First: 10_001, Last: 20_000}, g2)
		spare := grantAfter(t, s, id, g2, 1000) // two minutes at 1,000 a second
		require.Equal(t, lane.Grant{Lane: 0, First: 20_001, Last: 140_000}, spare)
		require.False(t, releaseWith(t, s, id, 0, 15_000, true))

		// Lanes 1 to 253 were never used, and lane 0 still comes first: it is the holder's.
		next, h := openFor(t, s, "pod")
		require.Equal(t, lane.Grant{Lane: 0, First: 15_001, Last: 135_000}, h, "right after the last taken, sized like the last grant")
		require.Equal(t, [][2]uint64{{1, 10_000}, {10_001, 20_000}, {15_001, 135_000}}, laneRanges(t, s, 0), "the untaken spare is replaced")
		require.Equal(t, uint64(135_001), grantAfter(t, s, next, h, 0).First, "the next grant appends above the handover's")
	})

	runLaneHandoutTests(t, "at a used-up grant, where the spare starts", func(t *testing.T, s *SQL) {
		id, g1 := openFor(t, s, "pod")
		spare := grantAfter(t, s, id, g1, 0)
		require.False(t, releaseWith(t, s, id, 0, g1.Last, true))

		_, h := openFor(t, s, "pod")
		require.Equal(t, lane.Grant{Lane: 0, First: spare.First, Last: spare.Last}, h)
		require.Equal(t, [][2]uint64{{1, 10_000}, {10_001, 20_000}}, laneRanges(t, s, 0))
	})

	runLaneHandoutTests(t, "a lease that took nothing continues from its own first", func(t *testing.T, s *SQL) {
		id, _ := openFor(t, s, "pod")
		require.False(t, releaseWith(t, s, id, 0, 400, true))

		empty, h := openFor(t, s, "pod")
		require.Equal(t, lane.Grant{Lane: 0, First: 401, Last: 10_400}, h)
		require.False(t, releaseWith(t, s, empty, 0, 0, true))

		_, again := openFor(t, s, "pod")
		require.Equal(t, h, again, "not from position 1, and not above its unused grant")
		require.Equal(t, [][2]uint64{{1, 10_000}, {401, 10_400}}, laneRanges(t, s, 0))
	})

	runLaneHandoutTests(t, "a lapsed lease appends", func(t *testing.T, s *SQL) {
		id, g1 := openFor(t, s, "pod")
		spare := grantAfter(t, s, id, g1, 0)
		ageLeases(t, s, 10*time.Minute)

		closed, err := s.CloseStaleLaneLeases(t.Context(), 3*time.Minute)
		require.NoError(t, err)
		require.Equal(t, 1, closed)

		_, h := openFor(t, s, "pod")
		require.Equal(t, lane.Grant{Lane: 0, First: spare.Last + 1, Last: spare.Last + 10_000}, h)
	})

	runLaneHandoutTests(t, "a release without handover appends", func(t *testing.T, s *SQL) {
		id, g1 := openFor(t, s, "pod")
		require.False(t, releaseWith(t, s, id, 0, 400, false))

		_, h := openFor(t, s, "pod")
		require.Equal(t, lane.Grant{Lane: 0, First: g1.Last + 1, Last: g1.Last + g1.Len()}, h, "an older build reports no handover")
	})

	runLaneHandoutTests(t, "a close row with a settles pair appends", func(t *testing.T, s *SQL) {
		id, g1 := openFor(t, s, "pod")
		require.False(t, releaseWith(t, s, id, 0, 400, true))

		// A build with settles pairs wrote settles_last_taken only beside settles_first.
		_, err := s.db.ExecContext(t.Context(), `UPDATE lane_close SET settles_first = 1`)
		require.NoError(t, err)

		_, h := openFor(t, s, "pod")
		require.Equal(t, lane.Grant{Lane: 0, First: g1.Last + 1, Last: g1.Last + g1.Len()}, h)
	})

	runLaneHandoutTests(t, "a release with nothing taken and no handover does not bring its holder back", func(t *testing.T, s *SQL) {
		// The allocator releases a lease whose first grant it refused this way, so each retry
		// takes another lane rather than a grant above the refused one on the same lane.
		for want := range uint8(3) {
			id, g := openFor(t, s, "pod")
			require.Equal(t, lane.Grant{Lane: want, First: 1, Last: 10_000}, g)
			require.False(t, releaseWith(t, s, id, want, 0, false))
		}
	})

	runLaneHandoutTests(t, "a last taken outside the lease's grants appends", func(t *testing.T, s *SQL) {
		id, g1 := openFor(t, s, "pod")
		require.False(t, releaseWith(t, s, id, 0, g1.Last+1, true))

		_, h := openFor(t, s, "pod")
		require.Equal(t, g1.Last+1, h.First)
	})

	runLaneHandoutTests(t, "a newer lease on the lane since the release appends", func(t *testing.T, s *SQL) {
		id, _ := openFor(t, s, "pod")
		useUpLanesFrom(t, s, 1)
		require.False(t, releaseWith(t, s, id, 0, 400, true))

		// Another holder takes the only free lane, and the handover applies to it.
		_, other := openFor(t, s, "other")
		require.Equal(t, lane.Grant{Lane: 0, First: 401, Last: 10_400}, other)

		ageLeases(t, s, 10*time.Minute)

		_, h := openFor(t, s, "pod")
		require.Equal(t, uint8(0), h.Lane)
		require.Equal(t, other.Last+1, h.First, "the lapsed lease in between is appended above, not the old release")
	})

	runLaneHandoutTests(t, "a release retried after a lost reply changes nothing", func(t *testing.T, s *SQL) {
		id, g1 := openFor(t, s, "pod")
		g2 := grantAfter(t, s, id, g1, 0)
		require.False(t, releaseWith(t, s, id, 0, 15_000, true))
		require.True(t, releaseWith(t, s, id, 0, 15_000, true), "the retry finds the lease closed")
		require.True(t, releaseWith(t, s, id, 0, 12_000, true), "a lower last taken changes nothing")

		next, h := openFor(t, s, "pod")
		require.Equal(t, uint64(15_001), h.First)
		require.True(t, releaseWith(t, s, id, 0, g2.Last, true), "a retry after the lane moved on is refused")
		require.False(t, releaseWith(t, s, next, 0, 15_500, true))

		_, again := openFor(t, s, "pod")
		require.Equal(t, uint64(15_501), again.First)
	})

	runLaneHandoutTests(t, "a last taken below the lease's own grants appends", func(t *testing.T, s *SQL) {
		id, _ := openFor(t, s, "pod")
		require.False(t, releaseWith(t, s, id, 0, 400, true))

		next, h := openFor(t, s, "pod")
		require.Equal(t, uint64(401), h.First)
		require.False(t, releaseWith(t, s, next, 0, 300, true), "300 lies in the older lease's grant")

		_, again := openFor(t, s, "pod")
		require.Equal(t, h.Last+1, again.First)
	})

	runLaneHandoutTests(t, "a row of another lease above the last taken appends", func(t *testing.T, s *SQL) {
		id, g1 := openFor(t, s, "pod")
		g2 := grantAfter(t, s, id, g1, 0)
		require.False(t, releaseWith(t, s, id, 0, 400, true))

		_, err := s.db.ExecContext(t.Context(), `INSERT INTO lane_handout (lane, first, last, holder, height, handed_at) VALUES (0, 5000, 5000, 'old', 1, $1)`, time.Now())
		require.NoError(t, err)

		_, h := openFor(t, s, "pod")
		require.Equal(t, g2.Last+1, h.First, "the handover would replace a row that is not the lease's")
	})

	runLaneHandoutTests(t, "the holder's own exhausted lane is skipped", func(t *testing.T, s *SQL) {
		id, g1 := openFor(t, s, "pod")
		require.False(t, releaseWith(t, s, id, 0, g1.Last, true))

		_, err := s.db.ExecContext(t.Context(), `INSERT INTO lane_handout (lane, first, last, holder, height, handed_at) VALUES (0, $1, $2, 'old', 1, $3)`,
			lane.ToSigned(g1.Last+1), lane.ToSigned(lane.MaxPosition), time.Now())
		require.NoError(t, err)

		_, h := openFor(t, s, "pod")
		require.Equal(t, uint8(1), h.Lane)
	})

	runLaneHandoutTests(t, "a holder whose lane is still open takes another", func(t *testing.T, s *SQL) {
		openFor(t, s, "pod")

		_, h := openFor(t, s, "pod")
		require.Equal(t, lane.Grant{Lane: 1, First: 1, Last: 10_000}, h)
	})
}

// A database role granted only SELECT and INSERT on lane_handout, as the lane tables needed before the
// handover, may not delete the released lease's untaken grants. Its open then appends, as before the
// handover, rather than failing every start.
func TestOpenLaneLeaseAppendsWhenTheRoleMayNotDelete(t *testing.T) {
	_, s := storeWithoutDelete(t, "lane_no_delete")

	id, g1 := openFor(t, s, "pod")
	require.False(t, releaseWith(t, s, id, 0, 400, true))

	_, h := openFor(t, s, "pod")
	require.Equal(t, lane.Grant{Lane: 0, First: g1.Last + 1, Last: g1.Last + g1.Len()}, h, "appends above the untaken grant it may not replace")
	require.Equal(t, [][2]uint64{{1, 10_000}, {10_001, 20_000}}, laneRanges(t, s, 0))
}

// storeWithoutDelete opens, beside the owner's store, a store as a new role granted SELECT, INSERT
// and UPDATE on every table but no DELETE. The role owns blocks, which every start of the store
// alters; the lane tables stay the owner's.
func storeWithoutDelete(t *testing.T, name string) (owner, s *SQL) {
	t.Helper()

	if testing.Short() {
		t.Skip("skipping postgres-backed test in -short mode")
	}

	// Cleanups run in reverse: the role's store closes, the role goes, then the owner's store and
	// the database.
	u, _ := newSchemaTestDB(t)

	var err error

	owner, err = New(ulogger.TestLogger{}, u, test.CreateBaseTestSettings(t))
	require.NoError(t, err)
	t.Cleanup(func() { _ = owner.Close(context.Background()) })

	role := testRoleName(name, u)
	for _, q := range []string{
		`CREATE ROLE ` + role + ` LOGIN PASSWORD 'lane'`,
		`GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA public TO ` + role,
		`GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO ` + role,
		// Every start of the store alters blocks, so the node's role owns it; the lane tables stay
		// the owner's, as when the database owner created them for a role without CREATE.
		`ALTER TABLE blocks OWNER TO ` + role,
	} {
		_, err := owner.db.ExecContext(t.Context(), q)
		require.NoError(t, err, q)
	}

	t.Cleanup(func() {
		_, _ = owner.db.ExecContext(context.Background(), `REASSIGN OWNED BY `+role+` TO CURRENT_USER`)
		_, _ = owner.db.ExecContext(context.Background(), `REVOKE ALL ON ALL TABLES IN SCHEMA public FROM `+role)
		_, _ = owner.db.ExecContext(context.Background(), `REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM `+role)
		_, _ = owner.db.ExecContext(context.Background(), `DROP ROLE `+role)
	})

	roleURL := *u
	roleURL.User = url.UserPassword(role, "lane")

	s, err = New(ulogger.TestLogger{}, &roleURL, test.CreateBaseTestSettings(t))
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	return owner, s
}

// checkLaneInvariants checks what must hold however the lease calls interleave: every hand-out in a
// lane starts above every position an earlier one may have given out, which is its last, or, for a
// lease that handed over, the last taken position its release reported; a later hand-out never
// starts below an earlier one; a lease has at most one close row and a last taken it reports lies
// inside the lease's own grants; and a lane's lease row has a close row exactly when it is closed.
func checkLaneInvariants(t *testing.T, s *SQL) {
	t.Helper()

	type row struct {
		first, last int64
		handedAt    time.Time
		handover    sql.NullInt64
	}

	rows, err := s.db.QueryContext(t.Context(), `
		SELECT h.lane, h.first, h.last, h.handed_at, c.settles_last_taken FROM lane_handout h
		LEFT JOIN lane_close c ON c.lease_id = h.lease_id AND c.kind = 'clean' AND c.settles_first IS NULL`)
	require.NoError(t, err)

	byLane := map[int][]row{}

	for rows.Next() {
		var (
			l int
			r row
		)

		require.NoError(t, rows.Scan(&l, &r.first, &r.last, &r.handedAt, &r.handover))
		require.Less(t, l, leasableLanes)
		byLane[l] = append(byLane[l], r)
	}

	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())

	for l, rs := range byLane {
		sort.Slice(rs, func(i, j int) bool { return rs[i].first < rs[j].first })

		var reach int64

		for i := range rs {
			require.Greater(t, rs[i].first, reach, "lane %d: hand-out at %d starts at or below position %d, which an earlier hand-out may have given out", l, rs[i].first, reach)

			given := rs[i].last
			if rs[i].handover.Valid {
				given = min(given, max(rs[i].handover.Int64, rs[i].first-1))
			}

			reach = max(reach, given)
		}

		sort.SliceStable(rs, func(i, j int) bool { return rs[i].handedAt.Before(rs[j].handedAt) })

		for i := 1; i < len(rs); i++ {
			require.True(t, rs[i].handedAt.Equal(rs[i-1].handedAt) || rs[i].first > rs[i-1].first, "lane %d: a later hand-out starts below an earlier one", l)
		}
	}

	require.Zero(t, countRows(t, s, `SELECT COUNT(*) FROM lane_close c WHERE c.last <> 0 AND NOT EXISTS (SELECT 1 FROM lane_handout h WHERE h.lease_id = c.lease_id AND c.last BETWEEN h.first AND h.last)`),
		"a close row's last lies outside its own lease's grants")
	require.Zero(t, countRows(t, s, `SELECT COUNT(*) - COUNT(DISTINCT lease_id) FROM lane_close`), "a lease has two close rows")
	require.Zero(t, countRows(t, s, `SELECT COUNT(*) FROM lane_lease l WHERE (l.closed_at IS NOT NULL) <> EXISTS (SELECT 1 FROM lane_close c WHERE c.lease_id = l.lease_id)`),
		"a lease row is closed without a close row, or open with one")
}

// leaseModel is what the lease tables should hold after a sequence of lease calls, kept by the
// test from the rules alone.
type leaseModel struct {
	s         *SQL
	leases    []*modelLease
	current   map[uint8]*modelLease // each lane's lease row
	high      map[uint8]uint64      // each lane's newest hand-out's last, 0 for none
	newest    map[uint8]modelNewest // each lane's newest hand-out, by first
	prefillAt map[uint8]time.Time   // when the hand-outs from before the lease were made
	handouts  []modelHandout        // the hand-out rows with a lease
	closes    []modelClose
}

type modelLease struct {
	id     lane.LeaseID
	lane   uint8
	holder string
	closed bool
	// lapsed is set when the lease closed as lapsed, and handover by a clean release with Handover,
	// which reported lastTaken. An open skips its holder's own lane only after a clean release with
	// neither a handover nor a position taken.
	lapsed    bool
	handover  bool
	lastTaken uint64
	age       time.Duration // how far ageLeases has moved its last renewal back
	grants    []lane.Grant
}

type modelHandout struct {
	lane        uint8
	first, last int64
	holder      string
	height      int64
	lease       string
}

type modelClose struct {
	lease string
	lane  uint8
	kind  string
	last  int64
	// handover is settles_last_taken, -1 for NULL.
	handover int64
}

type modelLeaseRow struct {
	lane          uint8
	lease, holder string
	closed        bool
}

func (m *leaseModel) key(id lane.LeaseID) string {
	if m.s.engine == util.Postgres {
		return id.String()
	}

	return string(id[:])
}

func (m *leaseModel) exhausted(l uint8) bool { return m.high[l] >= lane.MaxPosition }

func (m *leaseModel) stale(ls *modelLease) bool { return ls.closed || m.current[ls.lane] != ls }

// modelNewest is a lane's newest hand-out: its first position and its lease, nil from before the lease.
type modelNewest struct {
	first uint64
	lease *modelLease
}

// repeats reports whether ls's grant request naming currentLast repeats one whose reply was lost:
// the lane's newest hand-out is ls's own and starts right after currentLast.
func (m *leaseModel) repeats(ls *modelLease, currentLast uint64) bool {
	n := m.newest[ls.lane]

	return currentLast != 0 && n.lease == ls && n.first == currentLast+1
}

// grant is the next grant in lane l: size positions from one above the lane's newest hand-out.
func (m *leaseModel) grant(l uint8, size uint64) lane.Grant {
	return m.grantFrom(l, m.high[l]+1, size)
}

func (m *leaseModel) grantFrom(l uint8, first, size uint64) lane.Grant {
	g := lane.Grant{Lane: l, First: first, Last: lane.MaxPosition}
	if size-1 < lane.MaxPosition-g.First {
		g.Last = g.First + size - 1
	}

	return g
}

// openSize is the first grant's size on lane l: the lane's newest hand-out's size, or grantMin when
// that is larger or the lane has none, at most settings.MaxLaneGrant.
func (m *leaseModel) openSize(l uint8, grantMin uint64) uint64 {
	size := min(grantMin, settings.MaxLaneGrant)
	if m.high[l] != 0 {
		size = max(size, min(m.high[l]-m.newest[l].first+1, settings.MaxLaneGrant))
	}

	return size
}

// handoverFrom is where a new lease on lane l starts after its previous lease handed over, 0 when
// it did not: the lane's lease row is a clean release with Handover, the lane's newest hand-out is
// that lease's, and its last taken lies in its own grants (its own first when it took nothing, found
// within handoverEmptyWalk rows).
func (m *leaseModel) handoverFrom(l uint8) uint64 {
	ls := m.current[l]
	if ls == nil || !ls.handover || m.newest[l].lease != ls {
		return 0
	}

	switch first := ls.grants[0].First; {
	case ls.lastTaken == 0:
		if len(ls.grants) > handoverEmptyWalk {
			return 0
		}

		return first
	case ls.lastTaken > m.high[l] || ls.lastTaken >= lane.MaxPosition || ls.lastTaken < first:
		return 0
	default:
		return ls.lastTaken + 1
	}
}

// replace drops lane l's hand-outs at and above from, as a handover does.
func (m *leaseModel) replace(l uint8, from uint64) {
	m.handouts = slices.DeleteFunc(m.handouts, func(h modelHandout) bool { return h.lane == l && lane.FromSigned(h.first) >= from })

	if ls := m.current[l]; ls != nil {
		ls.grants = slices.DeleteFunc(ls.grants, func(g lane.Grant) bool { return g.First >= from })
	}
}

func (m *leaseModel) record(ls *modelLease, g lane.Grant, height uint32) {
	m.high[g.Lane] = g.Last
	m.newest[g.Lane] = modelNewest{g.First, ls}
	ls.grants = append(ls.grants, g)
	m.handouts = append(m.handouts, modelHandout{g.Lane, lane.ToSigned(g.First), lane.ToSigned(g.Last), ls.holder, int64(height), m.key(ls.id)})
}

// lapsing is the open leases a sweep with close time closeAfter closes.
func (m *leaseModel) lapsing(closeAfter time.Duration) []*modelLease {
	var out []*modelLease

	for _, ls := range m.current {
		if !ls.closed && ls.age >= closeAfter {
			out = append(out, ls)
		}
	}

	return out
}

func (m *leaseModel) lapse(swept []*modelLease) {
	for _, ls := range swept {
		ls.closed, ls.lapsed = true, true
		last := ls.grants[len(ls.grants)-1].Last
		m.closes = append(m.closes, modelClose{m.key(ls.id), ls.lane, closeLapsed, lane.ToSigned(last), -1})
	}
}

// choose is the lanes an open may take: the holder's own lane closed most recently, unless clean
// with nothing taken and no handover, else the lowest never-used lane, else the lane closed longest ago, skipping exhausted
// lanes. Leases the open's own sweep closes share one close time, so any of them may come first;
// closedAt is the close time the store recorded for each earlier close.
func (m *leaseModel) choose(swept []*modelLease, closedAt map[uint8]time.Time, holder string) []uint8 {
	type candidate struct {
		lane  uint8
		since time.Time
	}

	justClosed := map[uint8]bool{}
	for _, ls := range swept {
		justClosed[ls.lane] = true
	}

	var own []candidate

	for l, ls := range m.current {
		switch {
		case ls.holder != holder || m.exhausted(l):
		case justClosed[l]:
			own = append(own, candidate{l, time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC)})
		case ls.closed && (ls.lapsed || ls.handover || ls.lastTaken != 0):
			own = append(own, candidate{l, closedAt[l]})
		}
	}

	if len(own) > 0 {
		sort.SliceStable(own, func(a, b int) bool { return own[a].since.After(own[b].since) })

		var out []uint8

		for _, c := range own {
			if c.since.Equal(own[0].since) {
				out = append(out, c.lane)
			}
		}

		return out
	}

	var cands []candidate

	for n := 0; n < leasableLanes; n++ {
		l := uint8(n) //nolint:gosec // n is below 254
		ls := m.current[l]

		switch {
		case ls == nil && m.high[l] == 0:
			return []uint8{l}
		case m.exhausted(l) || (ls != nil && !ls.closed && !justClosed[l]):
		case justClosed[l]:
			cands = append(cands, candidate{l, time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC)})
		case ls != nil:
			cands = append(cands, candidate{l, closedAt[l]})
		default:
			cands = append(cands, candidate{l, m.prefillAt[l]})
		}
	}

	if len(cands) == 0 {
		return nil
	}

	sort.SliceStable(cands, func(a, b int) bool { return cands[a].since.Before(cands[b].since) })

	if !justClosed[cands[0].lane] {
		return []uint8{cands[0].lane}
	}

	var out []uint8

	for _, c := range cands {
		if justClosed[c.lane] {
			out = append(out, c.lane)
		}
	}

	return out
}

// scanAll reads every row of query with scan.
func scanAll[T any](t *testing.T, s *SQL, query string, scan func(rows *sql.Rows, v *T, id *[]byte) error, setID func(v *T, id []byte)) []T {
	t.Helper()

	rows, err := s.db.QueryContext(t.Context(), query)
	require.NoError(t, err)

	var out []T

	for rows.Next() {
		var (
			v  T
			id []byte
		)

		require.NoError(t, scan(rows, &v, &id))
		setID(&v, id)
		out = append(out, v)
	}

	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())

	return out
}

// checkTables compares every lease, hand-out and close row with the model.
func (m *leaseModel) checkTables(t *testing.T) {
	t.Helper()

	require.ElementsMatch(t, m.handouts, scanAll(t, m.s,
		`SELECT lane, first, last, holder, height, lease_id FROM lane_handout WHERE lease_id IS NOT NULL`,
		func(rows *sql.Rows, h *modelHandout, id *[]byte) error {
			return rows.Scan(&h.lane, &h.first, &h.last, &h.holder, &h.height, id)
		},
		func(h *modelHandout, id []byte) { h.lease = string(id) }), "lane_handout")

	require.ElementsMatch(t, m.closes, scanAll(t, m.s,
		`SELECT lease_id, lane, kind, last, COALESCE(settles_last_taken, -1) FROM lane_close`,
		func(rows *sql.Rows, c *modelClose, id *[]byte) error {
			return rows.Scan(id, &c.lane, &c.kind, &c.last, &c.handover)
		},
		func(c *modelClose, id []byte) { c.lease = string(id) }), "lane_close")

	want := make([]modelLeaseRow, 0, len(m.current))
	for l, ls := range m.current {
		want = append(want, modelLeaseRow{l, m.key(ls.id), ls.holder, ls.closed})
	}

	require.ElementsMatch(t, want, scanAll(t, m.s,
		`SELECT lane, lease_id, holder, closed_at IS NOT NULL FROM lane_lease`,
		func(rows *sql.Rows, r *modelLeaseRow, id *[]byte) error {
			return rows.Scan(&r.lane, id, &r.holder, &r.closed)
		},
		func(r *modelLeaseRow, id []byte) { r.lease = string(id) }), "lane_lease")
}

// closeTimes reads the close time the store recorded for each closed lane lease.
func (m *leaseModel) closeTimes(t *testing.T) map[uint8]time.Time {
	t.Helper()

	type closedLane struct {
		lane uint8
		at   time.Time
	}

	out := map[uint8]time.Time{}

	for _, c := range scanAll(t, m.s, `SELECT lane, closed_at FROM lane_lease WHERE closed_at IS NOT NULL`,
		func(rows *sql.Rows, c *closedLane, _ *[]byte) error { return rows.Scan(&c.lane, &c.at) },
		func(*closedLane, []byte) {}) {
		out[c.lane] = c.at
	}

	return out
}

// prefill makes lanes free to 253 used before the lease, so leases must pass a few lanes between
// them. Three keep positions, at scrambled times; the rest are exhausted and older still, so an
// open that took an exhausted lane would take one of them first.
func (m *leaseModel) prefill(t *testing.T, rng *rand.Rand, free int) {
	t.Helper()

	usable := map[int]bool{}
	for len(usable) < 3 {
		usable[free+rng.IntN(leasableLanes-free)] = true
	}

	for n := free; n < leasableLanes; n++ {
		first, last := int64(n)*10_000_000+1, lane.ToSigned(lane.MaxPosition)
		at := time.Date(1999, 1, 1, 0, n, 0, 0, time.UTC)

		if usable[n] {
			last, at = int64(n+1)*10_000_000, time.Date(2000, 1, 1, 0, rng.IntN(1000), n, 0, time.UTC)
		}

		_, err := m.s.db.ExecContext(t.Context(),
			`INSERT INTO lane_handout (lane, first, last, holder, height, handed_at) VALUES ($1, $2, $3, 'old', 1, $4)`, n, first, last, at)
		require.NoError(t, err)

		m.high[uint8(n)], m.prefillAt[uint8(n)] = lane.FromSigned(last), at //nolint:gosec // n is below 254
		m.newest[uint8(n)] = modelNewest{first: uint64(first)}              //nolint:gosec // n is below 254
	}
}

// TestLaneLeaseStoreKeepsItsInvariants drives seeded random sequences of opens, renewals with and
// without a grant, releases, sweeps and the passing of time against the store. After every call it
// checks the store's answer and every lease, hand-out and close row against a model kept from the
// rules, and then the invariants. Odd seeds leave only a few lanes usable, so lanes pass from one
// lease to the next while the old holder still renews and releases.
func TestLaneLeaseStoreKeepsItsInvariants(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "invariants", func(t *testing.T, s *SQL) {
		handovers := 0

		for seed := uint64(1); seed <= 6; seed++ {
			for _, table := range []string{"lane_close", "lane_handout", "lane_lease"} {
				_, err := s.db.ExecContext(t.Context(), `DELETE FROM `+table)
				require.NoError(t, err)
			}

			handovers += runLeaseModel(t, s, seed, 150)
		}

		require.Positive(t, handovers, "some open hands over")
	})
}

// runLeaseModel returns how many opens handed over.
func runLeaseModel(t *testing.T, s *SQL, seed uint64, steps int) int {
	rng := rand.New(rand.NewPCG(seed, seed)) //nolint:gosec // test randomness
	m := &leaseModel{s: s, current: map[uint8]*modelLease{}, high: map[uint8]uint64{}, newest: map[uint8]modelNewest{}, prefillAt: map[uint8]time.Time{}}

	var (
		ops       []string
		handovers int
	)

	defer func() {
		if t.Failed() {
			t.Logf("seed %d, ops:\n%s", seed, strings.Join(ops, "\n"))
		}
	}()

	if seed%2 == 1 {
		m.prefill(t, rng, 1+rng.IntN(3))
	}

	ctx := t.Context()
	closeAfters := []time.Duration{90 * time.Second, 150 * time.Second, time.Hour, time.Hour}
	rates := []uint64{0, 3, 100, 90_000, 0, 3, 100, 90_000, lane.MaxPosition}

	// pick returns a lease that is still open nine times in ten, else any lease ever opened.
	pick := func() *modelLease {
		var open []*modelLease

		for _, ls := range m.leases {
			if !m.stale(ls) {
				open = append(open, ls)
			}
		}

		if len(open) > 0 && rng.IntN(10) < 9 {
			return open[rng.IntN(len(open))]
		}

		return m.leases[rng.IntN(len(m.leases))]
	}

	// currentLast is the last position of one of the lease's grants, or none.
	currentLast := func(ls *modelLease) uint64 {
		if rng.IntN(3) == 0 || len(ls.grants) == 0 {
			return 0
		}

		return ls.grants[rng.IntN(len(ls.grants))].Last
	}

	for step := 0; step < steps; step++ {
		op := rng.IntN(100)
		if len(m.leases) == 0 {
			op = 0
		}

		switch {
		case op < 20:
			holder := fmt.Sprintf("h%d", step)
			if rng.IntN(2) == 0 {
				holder = fmt.Sprintf("pod-%d", rng.IntN(3)) // a process that restarts under its own name
			}

			req := options.LaneLeaseOpen{
				Holder: holder, Height: rng.Uint32N(1000), GrantMin: []uint64{1, 7, leaseTestGrantMin}[rng.IntN(3)],
				CloseAfter: closeAfters[rng.IntN(len(closeAfters))],
			}
			swept := m.lapsing(req.CloseAfter)
			allowed := m.choose(swept, m.closeTimes(t), req.Holder)
			ops = append(ops, fmt.Sprintf("%d open %+v -> lanes %v", step, req, allowed))

			id, g, lapsed, err := s.OpenLaneLease(ctx, req)
			if allowed == nil {
				require.ErrorIs(t, err, errors.ErrServiceError, "no lane is free")
				break
			}

			require.NoError(t, err)
			require.Contains(t, allowed, g.Lane)
			require.Equal(t, len(swept), lapsed)
			m.lapse(swept)

			size := m.openSize(g.Lane, req.GrantMin)
			if from := m.handoverFrom(g.Lane); from != 0 {
				handovers++
				ops[len(ops)-1] += fmt.Sprintf(", hands over at %d", from)
				m.replace(g.Lane, from)
				require.Equal(t, m.grantFrom(g.Lane, from, size), g, "a handover starts right after the last taken")
			} else {
				require.Equal(t, m.grant(g.Lane, size), g)
			}

			ls := &modelLease{id: id, lane: g.Lane, holder: req.Holder}
			m.leases = append(m.leases, ls)
			m.current[g.Lane] = ls
			m.record(ls, g, req.Height)

		case op < 55:
			ls := pick()
			req := options.LaneLeaseRenew{
				Lease: ls.id, Lane: ls.lane, Rate: rates[rng.IntN(len(rates))], WantGrant: rng.IntN(3) > 0, CurrentLast: currentLast(ls),
				Height: rng.Uint32N(1000), GrantMin: []uint64{1, leaseTestGrantMin}[rng.IntN(2)], GrantDuration: 2 * time.Minute,
			}
			ops = append(ops, fmt.Sprintf("%d renew lane %d %+v", step, ls.lane, req))

			stale := m.stale(ls)

			g, granted, _, closed, err := s.RenewLaneLease(ctx, req)
			if !stale && req.WantGrant && m.exhausted(ls.lane) && !m.repeats(ls, req.CurrentLast) {
				require.ErrorIs(t, err, errors.ErrServiceError, "an exhausted lane grants nothing")
				break
			}

			require.NoError(t, err)
			require.Equal(t, stale, closed, "a renewal is refused exactly when its lease is stale")
			require.Equal(t, !stale && req.WantGrant, granted)

			if stale {
				break
			}

			ls.age = 0

			if req.WantGrant {
				size := req.GrantMin // two minutes at the rate, at least the minimum, at most MaxLaneGrant
				if req.Rate > settings.MaxLaneGrant/120 {
					size = settings.MaxLaneGrant
				} else if req.Rate > 0 {
					size = max(size, req.Rate*120)
				}

				if m.repeats(ls, req.CurrentLast) {
					require.Equal(t, lane.Grant{Lane: ls.lane, First: m.newest[ls.lane].first, Last: m.high[ls.lane]}, g, "a repeated request gets the newest hand-out")
				} else {
					require.Equal(t, m.grant(ls.lane, size), g)
					m.record(ls, g, req.Height)
				}
			}

		case op < 70:
			ls := pick()
			req := options.LaneLeaseRelease{Lease: ls.id, Lane: ls.lane, Handover: rng.IntN(3) > 0}
			if len(ls.grants) > 0 && rng.IntN(4) > 0 {
				g := ls.grants[rng.IntN(len(ls.grants))]
				req.LastTaken = g.First + rng.Uint64N(g.Len())
			}
			ops = append(ops, fmt.Sprintf("%d release lane %d %+v", step, ls.lane, req))

			stale := m.stale(ls)

			already, err := s.ReleaseLaneLease(ctx, req)
			require.NoError(t, err)
			require.Equal(t, stale, already, "a release is refused exactly when its lease is stale")

			if !stale {
				ls.closed, ls.handover, ls.lastTaken = true, req.Handover, req.LastTaken

				handover := int64(-1)
				if req.Handover {
					handover = lane.ToSigned(req.LastTaken)
				}

				m.closes = append(m.closes, modelClose{m.key(ls.id), ls.lane, closeClean, lane.ToSigned(req.LastTaken), handover})
			}

		case op < 85:
			d := time.Duration(1+rng.IntN(3)) * time.Minute
			ops = append(ops, fmt.Sprintf("%d age %s", step, d))

			ageLeases(t, s, d)

			for _, ls := range m.current {
				ls.age += d
			}

		default:
			closeAfter := closeAfters[rng.IntN(len(closeAfters))]
			ops = append(ops, fmt.Sprintf("%d sweep %s", step, closeAfter))

			swept := m.lapsing(closeAfter)

			n, err := s.CloseStaleLaneLeases(ctx, closeAfter)
			require.NoError(t, err)
			require.Equal(t, len(swept), n)
			m.lapse(swept)
		}

		m.checkTables(t)
		checkLaneInvariants(t, s)

		// SQLite keeps times to the millisecond, and two closes in one would tie on their close time.
		time.Sleep(2 * time.Millisecond)
	}

	return handovers
}

// grantSize sizes on whole seconds of the duration, so under one second every grant is the minimum
// (and nothing divides by zero). No grant holds more than settings.MaxLaneGrant, whatever the rate
// or the minimum.
func TestGrantSize(t *testing.T) {
	const capRate = settings.MaxLaneGrant / 120

	for _, c := range []struct {
		name    string
		rate    uint64
		d       time.Duration
		minimum uint64
		want    uint64
	}{
		{"under one second gives the minimum", 90_000, 500 * time.Millisecond, 10_000, 10_000},
		{"zero rate gives the minimum", 0, 2 * time.Minute, 10_000, 10_000},
		{"rate times whole seconds", 100, 2*time.Minute + 900*time.Millisecond, 10, 12_000},
		{"never below the minimum", 3, 2 * time.Minute, 10_000, 10_000},
		{"rate exactly at the cap", capRate, 2 * time.Minute, 1, capRate * 120},
		{"rate one above the cap", capRate + 1, 2 * time.Minute, 1, settings.MaxLaneGrant},
		{"huge rate is capped", lane.MaxPosition, 2 * time.Minute, 1, settings.MaxLaneGrant},
		{"huge minimum is capped", 0, 2 * time.Minute, lane.MaxPosition, settings.MaxLaneGrant},
	} {
		t.Run(c.name, func(t *testing.T) {
			require.Equal(t, c.want, grantSize(c.rate, c.d, c.minimum))
		})
	}
}

// An open asked for a first grant above settings.MaxLaneGrant gets MaxLaneGrant, so a misconfigured
// blockchain_laneGrantMin cannot use up a lane on its first grant.
func TestOpenLaneLeaseCapsTheFirstGrant(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "first grant cap", func(t *testing.T, s *SQL) {
		req := leaseOpen("a")
		req.GrantMin = lane.MaxPosition

		_, g, _, err := s.OpenLaneLease(t.Context(), req)
		require.NoError(t, err)
		require.Equal(t, settings.MaxLaneGrant, g.Last-g.First+1)
	})
}

// A renewal that gets the lease row before a sweep keeps its lease, though the lease was stale when
// the sweep started: the staleness test sits in the sweep's UPDATE, which Postgres re-checks on the
// row the renewal committed. A held row lock fixes the order: the renewal queues first, then the
// sweep, and both go when the lock is let go. SQLite runs every lease call under one mutex, so
// there the two cannot overlap at all.
func TestARenewalThatGetsTheRowFirstKeepsItsLease(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	runLaneHandoutTests(t, "renewal before sweep", func(t *testing.T, s *SQL) {
		if s.engine != util.Postgres {
			t.Skip("lease calls never overlap on SQLite")
		}

		ctx := t.Context()

		id, g, _, err := s.OpenLaneLease(ctx, leaseOpen("a"))
		require.NoError(t, err)

		ageLeases(t, s, 10*time.Minute)

		hold, err := s.db.BeginTx(ctx, nil)
		require.NoError(t, err)

		defer func() { _ = hold.Rollback() }()

		_, err = hold.ExecContext(ctx, `SELECT 1 FROM lane_lease WHERE lane = $1 FOR UPDATE`, int(g.Lane))
		require.NoError(t, err)

		waiting := func(n int) func() bool {
			return func() bool {
				return countRows(t, s, `SELECT COUNT(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'`) == n
			}
		}

		type renewed struct {
			closed bool
			err    error
		}

		renewDone := make(chan renewed, 1)

		go func() {
			_, _, _, closed, err := s.RenewLaneLease(context.Background(), leaseRenew(id, g))
			renewDone <- renewed{closed, err}
		}()

		require.Eventually(t, waiting(1), 10*time.Second, 5*time.Millisecond, "the renewal waits on the row")

		type swept struct {
			n   int
			err error
		}

		sweepDone := make(chan swept, 1)

		go func() {
			n, err := s.CloseStaleLaneLeases(context.Background(), 3*time.Minute)
			sweepDone <- swept{n, err}
		}()

		require.Eventually(t, waiting(2), 10*time.Second, 5*time.Millisecond, "the sweep waits behind it")
		require.NoError(t, hold.Rollback())

		r := <-renewDone
		require.NoError(t, r.err)
		require.False(t, r.closed, "the renewal got the row first")

		sw := <-sweepDone
		require.NoError(t, sw.err)
		require.Equal(t, 0, sw.n, "the sweep re-checks staleness on the renewed row")

		require.Equal(t, 1, countRows(t, s, `SELECT COUNT(*) FROM lane_lease WHERE lease_id = $1 AND closed_at IS NULL`, s.leaseParam(id)))
		require.Equal(t, 0, countRows(t, s, `SELECT COUNT(*) FROM lane_close WHERE lease_id = $1`, s.leaseParam(id)))
	})
}

// The standalone sweep and a lease open's sweep each close stale leases in one UPDATE, which locks
// rows in the order it meets them. A row moved by an update is met in another order by a scan that
// starts later, so the two can wait on each other. Staged with held locks, neither may deadlock.
func TestCloseStaleLaneLeasesNeverDeadlocks(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping postgres-backed test in -short mode")
	}

	for _, tc := range []struct {
		name string
		// second is the other sweep: one that finds F fresh and so does not wait for it.
		second func(ctx context.Context, s *SQL) error
	}{
		{"a lease open", func(ctx context.Context, s *SQL) error {
			req := leaseOpen("opener")
			req.CloseAfter = time.Hour

			_, _, _, err := s.OpenLaneLease(ctx, req)

			return err
		}},
		{"another sweep", func(ctx context.Context, s *SQL) error {
			_, err := s.CloseStaleLaneLeases(ctx, time.Hour)

			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, cleanup := setupLanePostgresStore(t)
			defer cleanup()

			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()

			lanes := make([]uint8, 3)

			for i := range lanes {
				_, g, _, err := s.OpenLaneLease(ctx, leaseOpen(fmt.Sprintf("held-%d", i)))
				require.NoError(t, err)

				lanes[i] = g.Lane
			}

			x, f, y := lanes[0], lanes[1], lanes[2]

			exec := func(q string, args ...any) {
				t.Helper()

				_, err := s.db.ExecContext(ctx, q, args...)
				require.NoError(t, err)
			}

			// X and Y are two hours stale, F is fresh, and the table holds them in the order X, F, Y.
			exec(`UPDATE lane_lease SET renewed_at = renewed_at - interval '2 hours' WHERE lane = $1`, int(x))
			exec(`UPDATE lane_lease SET holder = holder WHERE lane = $1`, int(f))
			exec(`UPDATE lane_lease SET renewed_at = renewed_at - interval '2 hours' WHERE lane = $1`, int(y))
			require.Equal(t, []int{int(x), int(f), int(y)}, laneLeaseOrder(ctx, t, s))

			// k2 holds F; k moves X to the end of the table and holds the new row until it commits.
			k2, k2pid := laneLeaseHoldingTx(ctx, t, s, `SELECT lane FROM lane_lease WHERE lane = $1 FOR UPDATE`, int(f))
			k, kpid := laneLeaseHoldingTx(ctx, t, s, `UPDATE lane_lease SET holder = holder WHERE lane = $1`, int(x))

			sweepErr := make(chan error, 1)

			go func() {
				_, err := s.CloseStaleLaneLeases(ctx, 0)
				sweepErr <- err
			}()

			// The sweep waits for k at X's old row; once k commits it locks X's new row and waits for F.
			laneLeaseBlockedBy(ctx, t, s, kpid)
			require.NoError(t, k.Commit())

			sweepPid := laneLeaseBlockedBy(ctx, t, s, k2pid)

			secondErr := make(chan error, 1)

			go func() { secondErr <- tc.second(ctx, s) }()

			// Without the hand-out lock the second sweep would lock Y and wait for X, closing the cycle.
			// With it, the second call waits on the lock the sweep holds and locks no row until it commits.
			laneLeaseBlockedBy(ctx, t, s, sweepPid)
			require.NoError(t, k2.Rollback())

			require.NoError(t, <-sweepErr, "the sweep")
			require.NoError(t, <-secondErr, "the %s", tc.name)
		})
	}
}

// laneLeaseOrder returns the lanes of lane_lease in the order a sequential scan meets them.
func laneLeaseOrder(ctx context.Context, t *testing.T, s *SQL) []int {
	t.Helper()

	rows, err := s.db.QueryContext(ctx, `SELECT lane FROM lane_lease ORDER BY ctid`)
	require.NoError(t, err)

	defer func() { _ = rows.Close() }()

	var order []int

	for rows.Next() {
		var l int

		require.NoError(t, rows.Scan(&l))

		order = append(order, l)
	}

	require.NoError(t, rows.Err())

	return order
}

// laneLeaseHoldingTx runs q in a transaction it leaves open, and returns it with its backend's pid.
func laneLeaseHoldingTx(ctx context.Context, t *testing.T, s *SQL, q string, args ...any) (*sql.Tx, int) {
	t.Helper()

	tx, err := s.db.BeginTx(ctx, nil)
	require.NoError(t, err)

	t.Cleanup(func() { _ = tx.Rollback() })

	var pid int

	require.NoError(t, tx.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&pid))

	_, err = tx.ExecContext(ctx, q, args...)
	require.NoError(t, err)

	return tx, pid
}

// laneLeaseBlockedBy waits until a backend is blocked by pid, and returns that backend's pid.
func laneLeaseBlockedBy(ctx context.Context, t *testing.T, s *SQL, pid int) int {
	t.Helper()

	var blocked int

	require.Eventually(t, func() bool {
		err := s.db.QueryRowContext(ctx, `SELECT pid FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)) LIMIT 1`, pid).Scan(&blocked)

		return err == nil
	}, 10*time.Second, 10*time.Millisecond, "no backend blocked by %d", pid)

	return blocked
}
