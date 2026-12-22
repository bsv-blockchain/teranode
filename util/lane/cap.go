package lane

import "time"

// SeedHolderPrefix starts the holder of the seeder's lease and of no other: the blockchain service
// refuses a lease whose holder starts with it. A hand-out row at height 0 with such a holder is a
// seed's grant, which the cap grants leave out, because every record it numbers is mined.
const SeedHolderPrefix = "seeder@"

// Cap is where block assembly's restart window starts for one reload (the lanes design, "Job two:
// block assembly's restart").
type Cap struct {
	// Height is the cap height: the reload target's height less utxostore_unminedTxRetention.
	Height uint32
	// Time is the cap time: when the blockchain database first stored a block at or above Height, on
	// any chain, invalid blocks included, on the database's clock. Before it the tip was below
	// Height. Aerospike's window starts at the earliest non-zero HandedAt of Grants, before or after
	// this time, but no later than this time when a HandedAt is zero, and here when there is none or
	// Unknown is not empty.
	Time time.Time
	// ScanHeight is the lower of Height and one above the lowest fork point between the target's chain
	// and any stored block at or above Height that is off it. The reload needs the lane rows of the
	// target's chain from here up, and of deeper blocks, except those the lane index's floors hold.
	ScanHeight uint32
	// Grants is each lane's cap grant, by lane, for every lane with a hand-out other than a seed's.
	Grants []CapGrant
	// Unknown is the lanes whose hand-outs could not be read. Such a lane caps nothing.
	Unknown []uint8
}

// CapGrant is where one lane's positions taken below the cap height end: a position below First was
// taken while the tip was below the cap height, whatever the tip did after. It is the grant two
// before the lane's first grant handed out at or after the cap time (Cap.Time), or the lane's
// second-newest grant when every grant was handed out before it. A lease that closed before the cap
// time, holding that grant or a newer one, cuts higher: a process stops taking a lease's positions
// before the lease closes, and a lane's leases never overlap, so everything taken under that lease's
// rows and older ones was taken below the cap height. The cap then starts at the first position of
// the lane's newer leases, or, when that lease is the lane's newest, one above the last position it
// can have given out, and the lane is capped whole. First is never above MaxPosition, so a lane that
// gave out MaxPosition keeps that one position and is not capped whole.
//
// The rule it rests on is stated on a row's effective range, its first position to one below the
// next row's first. A lane's rows rise by first in the order they were recorded, and every position
// of a row's effective range is given out, if at all, before the row two after it is recorded. Within
// one lease that is the allocator's rule (Allocator). A handover's first row starts inside the
// released lease's last taken row, and cuts that row's effective range to the positions the released
// lease gave out, all before it closed. So every position below grant k's first is given out before
// grant k+1 is recorded, and with grant k+1 recorded before the cap time, when no block at or above
// the cap height was stored, every position below grant k's first was taken below the cap height.
type CapGrant struct {
	Lane uint8
	// First is where the cap starts in the lane, unpacked: positions below it were taken below the cap
	// height. FirstPosition, which no position is below, when no grant or closed lease puts it higher,
	// so the lane caps nothing.
	First uint64
	// Height is the lowest chain tip the blockchain service recorded on the grants from First's up,
	// never counting a seed's grant, or a grant of a lease closed before the cap time or one older. When
	// the lane's newest lease closed before the cap time, it is the lane's newest grant's instead. The
	// restart window does not start from it.
	Height uint32
	// HandedAt is the earliest time the blockchain service recorded on the grants Height is from, on
	// the database's clock, and zero when the lane is capped whole. When it is not zero, no record at
	// or above First was written before it. Cap.Time says how Aerospike's window starts from it.
	HandedAt time.Time
}

// Below reports whether the packed lane position pos is below the grant's first position in its
// lane: taken below the cap height.
func (g CapGrant) Below(pos uint64) bool {
	_, p := Unpack(pos)

	return p < g.First
}
