package options

import (
	"time"

	"github.com/bsv-blockchain/teranode/util/lane"
)

// LaneLeaseOpen asks for a new lease on a free lane, with its first grant.
type LaneLeaseOpen struct {
	// Holder names the process asking, recorded with the lease and its hand-outs.
	Holder string
	// Height is the best block height at the time, recorded for operators.
	Height uint32
	// GrantMin requests the first grant's size, or the size of the lane's last grant when that is
	// larger, capped by the grant limit and positions left.
	GrantMin uint64
	// CloseAfter is the close time of the sweep that runs, under the hand-out lock, before a lane is chosen.
	CloseAfter time.Duration
}

// LaneLeaseRenew renews a lease, reports what the holder has taken, and may ask for the next grant.
type LaneLeaseRenew struct {
	Lease lane.LeaseID
	Lane  uint8
	// Rate is positions taken per second, measured by the holder.
	Rate uint64
	// WantGrant asks for the next grant.
	WantGrant bool
	// CurrentLast is the last position of the holder's current grant; see lane.Renewal.
	CurrentLast uint64
	// Height is the best block height at the time, recorded with a grant.
	Height uint32
	// GrantMin requests a minimum grant size, capped by the grant limit and positions left.
	GrantMin uint64
	// GrantDuration is how long a grant should last at Rate.
	GrantDuration time.Duration
}

// LaneLeaseRelease ends a lease cleanly.
type LaneLeaseRelease struct {
	Lease lane.LeaseID
	Lane  uint8
	// LastTaken is the highest position the holder gave out in the lane, zero when it gave out none.
	LastTaken uint64
	// Handover says no record carries a position of this lease above LastTaken, so the lane's next
	// lease may start right after it, or at this lease's first position when LastTaken is zero.
	Handover bool
}
