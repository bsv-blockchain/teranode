package utxo

import (
	"slices"
	"sync"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// The routes a mined write answers through, the route label of block validation's lanes
// membership check.
const (
	MinedLaneRouteLua        = "lua"
	MinedLaneRouteNative     = "native"
	MinedLaneRouteExpression = "expression"
	MinedLaneRouteUtxoset    = "utxoset"
)

// MinedLanePositions collects, at utxostore_laneMigration shadow, what each record's mined write
// answered about the record's own lane position, so block validation can check that the block's
// rows hold exactly its members' positions (lanes Phase 2). A store fills it only when
// MinedBlockInfo carries one: Aerospike from the mined write's reply, plus a batch read of the
// records its expression route skipped as already marked; utxoset from the read-back after its
// write. Without one the store asks for nothing and the write and its reply are exactly as before.
//
// Positions are kept per route and per lane as Roaring bitmaps of the position within the lane,
// never by transaction, so a block of hundreds of millions of transactions costs bits per position.
// It is safe for concurrent use.
type MinedLanePositions struct {
	mu     sync.Mutex
	routes map[string]*MinedLaneAnswers
}

// MinedLaneAnswers is what the records of one route answered.
type MinedLaneAnswers struct {
	// Lanes holds, per lane, the positions within the lane the records answered they hold.
	Lanes map[uint8]*roaring64.Bitmap
	// LaneCounts is, per lane, how many records answered a position in it, duplicates included.
	LaneCounts map[uint8]uint64
	// Shared holds, per lane, the positions within the lane more than one record answered.
	Shared map[uint8]*roaring64.Bitmap
	// Positions is how many records answered a valid position, duplicates included.
	Positions uint64
	// NoPosition is how many records answered that they hold no position.
	NoPosition uint64
	// Unanswered is how many records the route could not say for: a server or route that does not
	// report positions, or an answer that was not a valid position.
	Unanswered uint64
}

// NewMinedLanePositions returns an empty collection.
func NewMinedLanePositions() *MinedLanePositions {
	return &MinedLanePositions{routes: map[string]*MinedLaneAnswers{}}
}

// Batch starts the answers of one store call on route. It returns nil for a nil collection, and
// every method of a nil batch does nothing, so a store need not check whether it was asked.
func (m *MinedLanePositions) Batch(route string) *MinedLaneBatch {
	if m == nil {
		return nil
	}

	return &MinedLaneBatch{into: m, route: route}
}

// Routes returns a copy of the answers by route.
func (m *MinedLanePositions) Routes() map[string]MinedLaneAnswers {
	if m == nil {
		return nil
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	out := make(map[string]MinedLaneAnswers, len(m.routes))

	for route, a := range m.routes {
		c := *a
		c.Lanes = make(map[uint8]*roaring64.Bitmap, len(a.Lanes))
		c.LaneCounts = make(map[uint8]uint64, len(a.LaneCounts))

		for l, bm := range a.Lanes {
			c.Lanes[l] = bm.Clone()
		}

		c.Shared = make(map[uint8]*roaring64.Bitmap, len(a.Shared))
		for l, bm := range a.Shared {
			c.Shared[l] = bm.Clone()
		}

		for l, n := range a.LaneCounts {
			c.LaneCounts[l] = n
		}

		out[route] = c
	}

	return out
}

// MinedLaneBatch gathers one store call's answers and adds them to its collection on Flush, so the
// collection's lock is taken once per call, not once per record.
type MinedLaneBatch struct {
	into       *MinedLanePositions
	route      string
	positions  []uint64
	noPosition uint64
	unanswered uint64
}

// Position records a record that answered packed lane position v. A value that is not a valid
// position counts as unanswered.
func (b *MinedLaneBatch) Position(v uint64) {
	if b == nil {
		return
	}

	if !lane.Valid(v) {
		b.unanswered++
		return
	}

	b.positions = append(b.positions, v)
}

// NoPosition records a record that answered it holds no lane position.
func (b *MinedLaneBatch) NoPosition() {
	if b != nil {
		b.noPosition++
	}
}

// Unanswered records a record whose route could not say.
func (b *MinedLaneBatch) Unanswered() {
	if b != nil {
		b.unanswered++
	}
}

// Flush adds the batch's answers to its collection and empties the batch.
func (b *MinedLaneBatch) Flush() {
	if b == nil || (len(b.positions) == 0 && b.noPosition == 0 && b.unanswered == 0) {
		return
	}

	// A packed position's lane is its top byte, so sorting groups the batch by lane, in position
	// order within each lane, and each lane's run is masked to its within-lane positions in place:
	// no per-lane copy, and roaring adds sorted values fastest.
	slices.Sort(b.positions)

	m := b.into

	m.mu.Lock()

	a := m.routes[b.route]
	if a == nil {
		a = &MinedLaneAnswers{Lanes: map[uint8]*roaring64.Bitmap{}, LaneCounts: map[uint8]uint64{}, Shared: map[uint8]*roaring64.Bitmap{}}
		m.routes[b.route] = a
	}

	for start := 0; start < len(b.positions); {
		l, _ := lane.Unpack(b.positions[start])

		end := start
		for end < len(b.positions) {
			pl, within := lane.Unpack(b.positions[end])
			if pl != l {
				break
			}

			b.positions[end] = within
			end++
		}

		a.addLane(l, b.positions[start:end])
		start = end
	}

	a.Positions += uint64(len(b.positions))
	a.NoPosition += b.noPosition
	a.Unanswered += b.unanswered

	m.mu.Unlock()

	b.positions = b.positions[:0]
	b.noPosition = 0
	b.unanswered = 0
}

// addLane adds positions, sorted within-lane positions of lane l, keeping any position answered
// before, in this batch or an earlier one, in Shared.
func (a *MinedLaneAnswers) addLane(l uint8, positions []uint64) {
	a.LaneCounts[l] += uint64(len(positions))

	share := func(positions *roaring64.Bitmap) {
		if a.Shared[l] == nil {
			a.Shared[l] = roaring64.New()
		}

		a.Shared[l].Or(positions)
	}

	for i := 1; i < len(positions); i++ {
		if positions[i] == positions[i-1] {
			share(roaring64.BitmapOf(positions[i]))
		}
	}

	bm := a.Lanes[l]
	if bm == nil {
		a.Lanes[l] = roaring64.BitmapOf(positions...)

		return
	}

	batch := roaring64.BitmapOf(positions...)
	if bm.Intersects(batch) {
		share(roaring64.And(bm, batch))
	}

	bm.Or(batch)
}
