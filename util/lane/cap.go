package lane

import "time"

// CapGrant is where one lane's positions older than a height end, while its grant heights do not fall: block assembly's restart window
// starts at it (the lanes design, "Job two: block assembly's restart"). It is the grant two before
// the lane's first grant handed out at or above the height, because every position of a grant is
// taken before the grant two after it is asked for (Allocator), which makes positions below it older
// than the height while grant heights rise. Positions only rise within a lane, and grant heights rise
// with them while the chain tip does. After the tip falls (an invalidated block, or a reorg to a lower
// tip) an older grant can carry a height at or above a newer one's, and its positions, though below
// First, were taken at or above the height.
type CapGrant struct {
	Lane uint8
	// First is that grant's first position in the lane, unpacked: while grant heights rise, positions
	// below it are older than the height. 0 when the lane has no such grant, so none is taken to be.
	First uint64
	// Height is the lowest chain tip the blockchain service recorded on that grant and the lane's
	// newer ones, or on all of the lane's grants when First is 0.
	Height uint32
	// HandedAt is the earliest time the blockchain service recorded on the same grants, on the
	// database's clock.
	HandedAt time.Time
}

// Below reports whether the packed lane position pos is below the grant's first position in its
// lane: taken before the height, while grant heights rise.
func (g CapGrant) Below(pos uint64) bool {
	_, p := Unpack(pos)

	return p < g.First
}
