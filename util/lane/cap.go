package lane

import "time"

// SeedHolderPrefix starts the holder of the seeder's lease and of no other: the blockchain service
// refuses a lease whose holder starts with it. A hand-out row at height 0 with such a holder is a
// seed's grant, which LaneCapGrants leaves out, because every record it numbers is mined.
const SeedHolderPrefix = "seeder@"

// CapGrant is where one lane's positions older than a height end, while the chain tip does not fall:
// block assembly's restart window starts from it, but no earlier than the cap block (the lanes
// design, "Job two: block assembly's restart"). It is the grant two before the lane's first grant
// handed out at or above the height, or the lane's second-newest grant when every grant is below
// the height.
//
// The rule it rests on is stated on a row's effective range, its first position to one below the
// next row's first. A lane's rows rise by first in the order they were recorded, and every position
// of a row's effective range is given out, if at all, before the row two after it is recorded. Within
// one lease that is the allocator's rule (Allocator). A handover's first row starts inside the
// released lease's last taken row, and cuts that row's effective range to the positions the released
// lease gave out, all before it closed. So every position below grant k's first is given out before
// grant k+1 is recorded, and with grant k+1 recorded below the height, a record created at or above
// the height has a position at or above grant k's first: it is never below the cap.
// After the tip falls (an invalidated block, or a reorg to a lower tip), a position below First can
// have been taken at or above the height: in an older grant whose recorded height is at or above a
// newer one's, or while the tip stood above the height and then fell back, which no grant records.
type CapGrant struct {
	Lane uint8
	// First is that grant's first position in the lane, unpacked: while the chain tip does not fall,
	// positions below it are older than the height. FirstPosition when that grant does not exist, which
	// no position is below, so the lane caps nothing.
	First uint64
	// Height is the lowest chain tip the blockchain service recorded on that grant and the lane's
	// newer ones, or on all of the lane's grants when that grant does not exist, a seed's grant never among them.
	Height uint32
	// HandedAt is the earliest time the blockchain service recorded on the same grants, on the
	// database's clock.
	HandedAt time.Time
}

// Below reports whether the packed lane position pos is below the grant's first position in its
// lane: taken before the height, while the chain tip does not fall.
func (g CapGrant) Below(pos uint64) bool {
	_, p := Unpack(pos)

	return p < g.First
}
