package lane

import "time"

// CapGrant is where one lane's positions older than a height end, while the chain tip does not fall:
// block assembly's restart window starts from it, but no earlier than the cap block (the lanes design,
// "Job two: block assembly's restart"). It is the grant two before the lane's first grant handed out at or above the height, or
// the lane's second-newest grant when every grant is below the height, because every position of a
// grant is taken before the grant two after it is asked for (Allocator).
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
	// newer ones, or on all of the lane's grants when that grant does not exist.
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
