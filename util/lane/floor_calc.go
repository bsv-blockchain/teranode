package lane

import (
	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/teranode/errors"
)

// The fold, shared by the reader's index and the floor calculator, and the calculator's pure part.
//
// Take lane 7 with a stored floor of 1,001 that lists 977. Block 1,160 took 977 and 1,001 to 1,400,
// and block 1,161 took 1,500 to 1,600. Folding both moves the floor to 1,601 and lists every
// position below it that no folded row took: 1,401 to 1,499. 977 leaves the list. The order the
// rows fold in does not matter, and folding a row twice changes nothing, so a rerun at one anchor
// gives the same floor.

// laneFloor is one lane's floor. Positions from seenFrom up to floor are settled unless listed.
// Below seenFrom, where the index saw nothing fold, a position is settled only if settledBelow
// holds it: taken by a late block that folded. A laneFloor is immutable once published: each fold
// works on a full copy of its bitmaps, because Roaring's run optimisation rewrites containers it
// shares under copy-on-write, which a lock-free reader of the published floor may be reading.
//
// A stored floor (Floor) starts at position 1, so the calculator's laneFloor has seenFrom 1 and an
// empty settledBelow: every position below the floor is settled unless listed.
type laneFloor struct {
	floor        uint64
	seenFrom     uint64
	listed       *roaring64.Bitmap
	settledBelow *roaring64.Bitmap
	// listedCount and bytes are listed's cardinality and both bitmaps' size, kept so a publish
	// does not walk the bitmaps.
	listedCount uint64
	bytes       uint64
}

// copyForFold returns a copy of f to fold into, or a new floor.
func (f *laneFloor) copyForFold() *laneFloor {
	if f == nil {
		return &laneFloor{listed: roaring64.New(), settledBelow: roaring64.New()}
	}

	return &laneFloor{floor: f.floor, seenFrom: f.seenFrom, listed: f.listed.Clone(), settledBelow: f.settledBelow.Clone()}
}

// fold folds one row's taken positions into f.
func (f *laneFloor) fold(r *indexRow) {
	if f.floor == 0 {
		// The first row this lane folds: nothing below it was seen, so nothing below it is
		// settled unless a later fold says so.
		f.floor, f.seenFrom = r.first, r.first
	}

	if r.last+1 > f.floor {
		f.listed.AddRange(f.floor, r.last+1)
		f.floor = r.last + 1
	}

	taken := r.bitmap()
	f.listed.AndNot(taken)

	if r.first < f.seenFrom {
		below := taken.Clone()
		below.RemoveRange(f.seenFrom, MaxPosition+1)
		f.settledBelow.Or(below)
	}
}

// seal measures f once it is folded.
func (f *laneFloor) seal() {
	f.listed.RunOptimize()
	f.settledBelow.RunOptimize()
	f.listedCount = f.listed.GetCardinality()
	f.bytes = f.listed.GetSizeInBytes() + f.settledBelow.GetSizeInBytes()
}

// settled reports whether p is settled by this floor.
func (f *laneFloor) settled(p uint64) bool {
	if f == nil || p >= f.floor {
		return false
	}

	if p < f.seenFrom {
		return f.settledBelow.Contains(p)
	}

	return !f.listed.Contains(p)
}

// settledIn returns the positions of bm the floor settles.
func (f *laneFloor) settledIn(bm *roaring64.Bitmap) *roaring64.Bitmap {
	out := bm.Clone()
	out.RemoveRange(f.floor, MaxPosition+1)
	out.RemoveRange(0, f.seenFrom)
	out.AndNot(f.listed)

	below := bm.Clone()
	below.And(f.settledBelow)
	out.Or(below)

	return out
}

// FloorBuilder computes one lane's next floor from the floor before it and the rows of settled
// main-chain blocks above that floor's anchor, with laneFloor.fold. It reads nothing itself: the
// caller chooses the rows, and the floor lists every position below it that no folded row took. It
// takes no lease data and has no exception for a clean close: a handed-over tail is the next
// lease's grant, judged by rows like any other.
type FloorBuilder struct {
	lane  uint8
	fl    *laneFloor
	start uint64
	// err is the first row refused: Floor returns it.
	err error
}

// NewFloorBuilder starts lane laneNum's next floor from prev, or from position 1 with nothing
// listed when prev is nil. prev must be a floor of the same lane.
func NewFloorBuilder(laneNum uint8, prev *Floor) (*FloorBuilder, error) {
	fl := &laneFloor{floor: 1, seenFrom: 1, listed: roaring64.New(), settledBelow: roaring64.New()}

	if prev != nil {
		if prev.Lane != laneNum {
			return nil, errors.NewProcessingError("lane %d floor built from a floor of lane %d", laneNum, prev.Lane)
		}

		listed, err := prev.Check()
		if err != nil {
			return nil, err
		}

		fl.floor = prev.Position

		if listed != nil {
			fl.listed = listed
		}
	}

	return &FloorBuilder{lane: laneNum, fl: fl, start: fl.floor}, nil
}

// maxFloorSpan is how far above the floor a builder started from its rows may end: about 5.5 *
// 10^11 positions, one Roaring container per 65,536 of them for each 8 bytes of
// MaxFloorListedBytes. The fold lists every position from its floor to a row's end before the
// rows that took them are folded, so this bounds the list a builder holds, whatever order its rows
// come in.
const maxFloorSpan = uint64(MaxFloorListedBytes/8) << 16

// Fold folds one map row of block blockID into the floor. It refuses a row of another lane, a row
// that does not parse, and a row ending maxFloorSpan or more above the floor the builder started
// from. A refusal sticks: Fold and Floor return it from then on.
func (b *FloorBuilder) Fold(blockID uint32, r MapRow) error {
	if b.err == nil {
		b.err = b.fold(blockID, r)
	}

	return b.err
}

func (b *FloorBuilder) fold(blockID uint32, r MapRow) error {
	if r.Lane != b.lane {
		return errors.NewProcessingError("lane %d floor given block %d's row of lane %d", b.lane, blockID, r.Lane)
	}

	if r.Last >= b.start && r.Last-b.start >= maxFloorSpan {
		return errors.NewProcessingError("lane %d floor from %d: block %d's row ends at %d, too far above it to list", b.lane, b.start, blockID, r.Last)
	}

	ir, err := loadRow(blockID, r)
	if err != nil {
		return err
	}

	b.fl.fold(ir)

	return nil
}

// Floor returns the floor folded so far, checked, or the refusal Fold kept. A floor whose
// listed positions pass MaxFloorListedBytes fails the check.
func (b *FloorBuilder) Floor() (Floor, error) {
	if b.err != nil {
		return Floor{}, b.err
	}

	if !b.fl.settledBelow.IsEmpty() {
		return Floor{}, errors.NewProcessingError("lane %d floor settles positions below its start", b.lane)
	}

	listed, err := EncodeListed(b.fl.listed)
	if err != nil {
		return Floor{}, err
	}

	f := Floor{Lane: b.lane, Position: b.fl.floor, Listed: listed}

	if _, err = f.Check(); err != nil {
		return Floor{}, err
	}

	return f, nil
}
