package blockvalidation

import (
	"sort"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// The lanes membership check, at utxostore_laneMigration shadow (lanes Phase 2), compares the lane
// positions the mined write reports (utxo.MinedLanePositions) with the block's rows lane by lane. A
// member whose position no row covers is an under-claim: the restart would put it in our next block
// again. A row position no member returned is an over-claim: the pruner could delete a parent too
// early. How a member with no answer changes either is compareLaneMembership's. Mismatches are
// counted and logged at error level, and nothing repairs them. When the comparison runs, and what a
// mismatch does at strict lane input, is storeMinedLaneRows's. Rows with no mined write are not
// checked: those of a block quick validation marks itself, and those the seeder inserts for
// historical blocks (cmd/seeder).

// membershipMismatchWords is how a mismatch log line names what it counts, per kind.
var membershipMismatchWords = map[string]string{
	lane.MembershipUnder:  "under-claimed positions",
	lane.MembershipOver:   "over-claimed positions",
	lane.MembershipShared: "extra answers for positions more than one member returned",
}

// membershipLogPositions is the most positions one mismatch log line names.
const membershipLogPositions = 16

// duplicateCoinbaseBlocks are the two mainnet blocks whose coinbase repeats an earlier block's, the
// BIP30 exceptions: blocks 91,842 and 91,880 reuse the coinbases of blocks 91,812 and 91,722. Their
// coinbase lane row names a position no record holds.
var duplicateCoinbaseBlocks = map[chainhash.Hash]struct{}{
	mustHash("00000000000a4d0a398161ffc163c503763b1f4360639393e0e4c8e300e0caec"): {},
	mustHash("00000000000743f190a18c5577a3c2d2a1f610ae9601ac046a38084ccb7cd721"): {},
}

func mustHash(s string) chainhash.Hash {
	h, err := chainhash.NewHashFromStr(s)
	if err != nil {
		panic(err)
	}

	return *h
}

// minedLanePositions returns the collection the setMined worker's mined write fills, at shadow, for
// a run that marks a valid block mined, and nil otherwise.
func (u *BlockValidation) minedLanePositions(meta *model.BlockHeaderMeta, unsetMined bool) *utxo.MinedLanePositions {
	if unsetMined || meta == nil || meta.Invalid || u.settings == nil || !u.settings.UtxoStore.LaneMigration.Stamps() {
		return nil
	}

	return utxo.NewMinedLanePositions()
}

// membershipMismatch is the positions of one kind of mismatch in one lane, answered through route.
type membershipMismatch struct {
	kind      string
	lane      uint8
	route     string
	count     uint64
	positions []uint64
}

// membershipException is n members or row positions expected outside the comparison.
type membershipException struct {
	reason string
	route  string
	n      uint64
}

// membershipResult is one block's comparison.
type membershipResult struct {
	mismatches []membershipMismatch
	exceptions []membershipException
	// partial is set when a member's route could not say its position, so over-claims were not
	// judged.
	partial bool
	// unread is how many members a route answered for without a position it could say.
	unread uint64
}

// outcome is the block's outcome label.
func (r membershipResult) outcome() string {
	switch {
	case len(r.mismatches) > 0:
		return lane.MembershipMismatch
	case r.partial:
		return lane.MembershipPartial
	default:
		return lane.MembershipMatch
	}
}

// compareLaneMembership compares taken, the positions within each lane a block's rows hold, with
// answers, what its members' mined write returned by route. members is the number of the block's
// transactions besides its coinbase; one the write returned nothing for has no record. blockID is
// the block's ID, whose coinbase lane position its rows may list; duplicateCoinbase marks one of the
// two blocks whose coinbase repeats an earlier block's. sampled is set for the lanes sample check,
// whose answers are a sample of the members: over-claims are not judged, since every row position
// outside the sample would read as one, and only under-claims and shared positions are found.
func compareLaneMembership(blockID uint32, duplicateCoinbase bool, members uint64, taken map[uint8]*roaring64.Bitmap,
	answers map[string]utxo.MinedLaneAnswers, sampled bool) membershipResult {
	var (
		res        membershipResult
		answered   uint64
		unanswered uint64
		union      = map[uint8]*roaring64.Bitmap{}
		counts     = map[uint8]uint64{}
		shared     = map[uint8]*roaring64.Bitmap{}
	)

	addShared := func(l uint8, positions *roaring64.Bitmap) {
		if shared[l] == nil {
			shared[l] = roaring64.New()
		}

		shared[l].Or(positions)
	}

	routes := make([]string, 0, len(answers))
	for route := range answers {
		routes = append(routes, route)
	}

	sort.Strings(routes)

	for _, route := range routes {
		a := answers[route]

		answered += a.Positions + a.NoPosition + a.Unanswered
		unanswered += a.Unanswered

		res.exception(lane.MembershipNoPosition, route, a.NoPosition)
		res.exception(lane.MembershipUnanswered, route, a.Unanswered)

		for _, l := range sortedLanes(a.Lanes) {
			bm := a.Lanes[l]
			counts[l] += a.LaneCounts[l]

			if s := a.Shared[l]; s != nil {
				addShared(l, s)
			}

			if u := union[l]; u == nil {
				union[l] = bm.Clone()
			} else {
				if u.Intersects(bm) {
					addShared(l, roaring64.And(u, bm))
				}

				u.Or(bm)
			}

			under := bm.Clone()
			if t := taken[l]; t != nil {
				under.AndNot(t)
			}

			res.mismatch(lane.MembershipUnder, l, route, under)
		}
	}

	overRoute := "none"

	switch len(routes) {
	case 0:
	case 1:
		overRoute = routes[0]
	default:
		overRoute = "mixed"
	}

	res.unread = unanswered

	// A member no route answered for has no record, as quick validation's skipped data-only
	// transactions; with no route answering at all, the store does not report positions, so the
	// members are unanswered and the block is partial.
	if members > answered {
		reason := lane.MembershipNoRecord
		if len(routes) == 0 {
			reason = lane.MembershipUnanswered
			unanswered += members - answered
		}

		res.exception(reason, overRoute, members-answered)
	}

	for _, l := range sortedLanes(union) {
		if extra := counts[l] - min(counts[l], union[l].GetCardinality()); extra > 0 {
			res.mismatches = append(res.mismatches, membershipMismatch{kind: lane.MembershipShared, lane: l, route: overRoute, count: extra,
				positions: firstPositions(shared[l])})
		}
	}

	res.partial = unanswered > 0

	if sampled {
		return res
	}

	for _, l := range sortedLanes(taken) {
		over := taken[l].Clone()
		if u := union[l]; u != nil {
			over.AndNot(u)
		}

		if l == lane.CoinbaseLane && over.Contains(uint64(blockID)) {
			over.Remove(uint64(blockID))

			reason := lane.MembershipCoinbase
			if duplicateCoinbase {
				reason = lane.MembershipDuplicateCoinbase
			}

			res.exception(reason, overRoute, 1)
		}

		if res.partial {
			res.exception(lane.MembershipUnanswered, overRoute, over.GetCardinality())
			continue
		}

		res.mismatch(lane.MembershipOver, l, overRoute, over)
	}

	return res
}

// mismatchedPositions is how many positions the result's mismatches count.
func (r membershipResult) mismatchedPositions() uint64 {
	var n uint64
	for _, m := range r.mismatches {
		n += m.count
	}

	return n
}

func (r *membershipResult) exception(reason, route string, n uint64) {
	if n > 0 {
		r.exceptions = append(r.exceptions, membershipException{reason: reason, route: route, n: n})
	}
}

func (r *membershipResult) mismatch(kind string, l uint8, route string, positions *roaring64.Bitmap) {
	n := positions.GetCardinality()
	if n == 0 {
		return
	}

	r.mismatches = append(r.mismatches, membershipMismatch{kind: kind, lane: l, route: route, count: n, positions: firstPositions(positions)})
}

// firstPositions is the first membershipLogPositions of positions, the ones a mismatch log names.
func firstPositions(positions *roaring64.Bitmap) []uint64 {
	if positions == nil {
		return nil
	}

	first := make([]uint64, 0, min(positions.GetCardinality(), membershipLogPositions))

	it := positions.Iterator()
	for it.HasNext() && len(first) < membershipLogPositions {
		first = append(first, it.Next())
	}

	return first
}

func sortedLanes(m map[uint8]*roaring64.Bitmap) []uint8 {
	out := make([]uint8, 0, len(m))
	for l := range m {
		out = append(out, l)
	}

	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })

	return out
}

// logMembershipMismatch counts mismatch m of block, stored as blockID, and logs it at error level
// with the lane_membership_mismatch marker, the block, the lane and the first positions.
func (u *BlockValidation) logMembershipMismatch(block *model.Block, blockID uint32, m membershipMismatch) {
	lane.CountMembershipMismatch(m.kind, m.lane, m.route, m.count)
	u.logger.Errorf("[laneMembership][%s] lane_membership_mismatch: block %s height %d id %d has %d %s in lane %d, route %s, first positions %v",
		block.Hash().String(), block.Hash().String(), block.Height, blockID, m.count, membershipMismatchWords[m.kind], m.lane, m.route, m.positions)
}

// checkLaneMembership runs the membership check of block, stored as blockID, whose rows hold taken,
// against members, what its mined write returned. It counts and logs, and returns the result, which
// only strict lane input acts on (storeMinedLaneRows). members is nil when the run made no mined
// write, and the result is then empty.
func (u *BlockValidation) checkLaneMembership(block *model.Block, blockID uint32, taken map[uint8]*roaring64.Bitmap, members *utxo.MinedLanePositions) membershipResult {
	if members == nil {
		return membershipResult{}
	}

	start := time.Now()

	_, duplicateCoinbase := duplicateCoinbaseBlocks[*block.Hash()]

	var nonCoinbase uint64
	if block.TransactionCount > 0 {
		nonCoinbase = block.TransactionCount - 1
	}

	res := compareLaneMembership(blockID, duplicateCoinbase, nonCoinbase, taken, members.Routes(), false)

	for _, m := range res.mismatches {
		u.logMembershipMismatch(block, blockID, m)
	}

	for _, e := range res.exceptions {
		lane.CountMembershipException(e.reason, e.route, e.n)
	}

	lane.CountMembershipBlock(res.outcome())
	lane.ObserveGate(lane.BlockPeer, lane.GateStageMembership, time.Since(start))

	if u.laneMembershipChecked != nil {
		u.laneMembershipChecked(block, res)
	}

	return res
}
