package lane

import (
	"strconv"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// The lanes membership check, at utxostore_laneMigration shadow (lanes Phase 2): block validation's
// mined step compares the own lane positions its mined write returned for the block's members with
// the positions the block's rows hold, lane by lane. It counts and logs; it never changes what the
// mined step decides.

// GateStageMembership is the gate stage of the membership comparison, after the rows are built and
// any are inserted.
const GateStageMembership = "membership"

// Kinds of membership mismatch: under and over count positions, shared counts extra answers.
const (
	// MembershipUnder is a member whose position no row of its block covers: the restart would put
	// it in the next block again.
	MembershipUnder = "under"
	// MembershipOver is a row position no member returned: the pruner could delete a parent too
	// early.
	MembershipOver = "over"
	// MembershipShared is an answer beyond the first for a position more than one member returned:
	// three members returning one position count two.
	MembershipShared = "shared"
)

// Reasons a member or row position is expected outside the comparison, counted as exceptions and
// never as a mismatch.
const (
	// MembershipNoPosition is a member whose record holds no lane position, as a record created
	// before shadow started.
	MembershipNoPosition = "no_position"
	// MembershipNoRecord is a member the mined write returned nothing for because it has no record,
	// as a data-only transaction quick validation skipped during catch-up.
	MembershipNoRecord = "no_record"
	// MembershipUnanswered is a member whose route could not say what position it holds, such as a
	// server that predates the reply's lanePos. While a block has one, its over-claims cannot be
	// told from that member's position, so they count here too, never as a mismatch.
	MembershipUnanswered = "unanswered"
	// MembershipCoinbase is the coinbase lane row position of the block's own coinbase, which the
	// mined write never marks.
	MembershipCoinbase = "coinbase"
	// MembershipDuplicateCoinbase is the coinbase lane row position of one of the two historical
	// blocks whose coinbase repeats an earlier block's: no record holds it.
	MembershipDuplicateCoinbase = "duplicate_coinbase"
)

// Outcomes of one block's comparison.
const (
	// MembershipMatch: every member's position is in the rows and every row position is a member's.
	MembershipMatch = "match"
	// MembershipMismatch: an under-claim, over-claim or shared position.
	MembershipMismatch = "mismatch"
	// MembershipPartial: no mismatch found, but a member's route could not say its position, so
	// over-claims could not be judged.
	MembershipPartial = "partial"
)

var (
	prometheusLaneMembershipMismatches *prometheus.CounterVec
	prometheusLaneMembershipExceptions *prometheus.CounterVec
	prometheusLaneMembershipBlocks     *prometheus.CounterVec

	membershipMetricsInitOnce sync.Once
)

func initMembershipMetrics() {
	membershipMetricsInitOnce.Do(func() {
		prometheusLaneMembershipMismatches = promauto.NewCounterVec(prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "lane",
			Name:      "membership_mismatches_total",
			Help:      "Disagreements between a block's rows and the own positions its members' mined write returned, at utxostore_laneMigration shadow, by kind (under: a member's position no row covers; over: a row position no member returned; shared: an answer beyond the first for a position more than one member returned), lane and the route that answered (lua, native, expression, utxoset; for over and shared, mixed or none when the block's members answered by several routes or none). Each mismatch is also logged at error level with lane_membership_mismatch, the block, lane and positions. Non-zero values need an operator: nothing repairs them. Counted each time a mined step runs the check, which follows the insert of any rows the block's lane bitmaps files give, so a block whose step runs again counts again",
		}, []string{"kind", "lane", "route"})
		prometheusLaneMembershipExceptions = promauto.NewCounterVec(prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "lane",
			Name:      "membership_exceptions_total",
			Help:      "Members and row positions the lanes membership check expects outside the comparison, at utxostore_laneMigration shadow, by reason and route: no_position, a member whose record holds no lane position (created before shadow); no_record, a member with no record; unanswered, a member whose route could not say, and each over-claim of a block with one; coinbase, the coinbase lane row position of the block's own coinbase; duplicate_coinbase, that of a block whose coinbase repeats an earlier block's. None is a mismatch",
		}, []string{"reason", "route"})
		prometheusLaneMembershipBlocks = promauto.NewCounterVec(prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "lane",
			Name:      "membership_blocks_total",
			Help:      "Blocks the lanes membership check compared at utxostore_laneMigration shadow, by outcome: mismatch when any mismatch was found; otherwise partial when a member's route could not say its position, so over-claims were not judged; otherwise match",
		}, []string{"outcome"})
	})
}

// CountMembershipMismatch counts n mismatches of kind in lane, answered through route: positions for
// under and over, extra answers for shared.
func CountMembershipMismatch(kind string, lane uint8, route string, n uint64) {
	if n == 0 {
		return
	}

	initMembershipMetrics()
	prometheusLaneMembershipMismatches.WithLabelValues(kind, strconv.Itoa(int(lane)), route).Add(float64(n))
}

// CountMembershipException counts n members or row positions outside the comparison for reason,
// answered through route.
func CountMembershipException(reason, route string, n uint64) {
	if n == 0 {
		return
	}

	initMembershipMetrics()
	prometheusLaneMembershipExceptions.WithLabelValues(reason, route).Add(float64(n))
}

// CountMembershipBlock counts one block compared, with outcome.
func CountMembershipBlock(outcome string) {
	initMembershipMetrics()
	prometheusLaneMembershipBlocks.WithLabelValues(outcome).Inc()
}
