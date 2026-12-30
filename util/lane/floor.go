package lane

import (
	"bytes"
	"slices"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/teranode/errors"
)

// Floor is one lane's floor as the blockchain database keeps it, in lane_floor. Every position of
// the lane from 1 up to one below Position was mined in the floor's anchor block or one of its
// ancestors, except the positions Listed holds. A listed position is judged by the rows. The anchor
// is the lane depth (settings.LaneDepth) below the tip it was computed at, so on that chain every one
// of them is at least that deep.
//
// Take lane 7 with floor 200,000,000 and positions 1,200 and 88,001 listed: position 5,000 is
// settled, 1,200 is not known to be, and 200,000,000 and above are judged by the rows.
//
// Floors are insert-only and keyed by lane and anchor; a reader uses, per lane, the newest floor
// whose anchor is an ancestor of the block it judges.
type Floor struct {
	Lane uint8
	// Position is the floor: no position at or above it is settled by this floor. At least 1, at
	// most MaxPosition+1.
	Position uint64
	// Listed is the listed positions as a portable 64-bit Roaring bitmap in canonical
	// run-optimized form, every one below Position; nil when none.
	Listed []byte
}

// EmptyFloor is the floor the pruner stores at an era height for a lane with no row there. It lists
// position 1, the only one below it, which no computed floor does: a floor ends one past a taken
// position.
func EmptyFloor(laneNum uint8) Floor {
	return Floor{Lane: laneNum, Position: 2, Listed: onlyPositionOne}
}

// SettlesNothing reports whether f is an EmptyFloor, which stands for no floor at all.
func (f Floor) SettlesNothing() bool {
	return f.Position == 2 && bytes.Equal(f.Listed, onlyPositionOne)
}

var onlyPositionOne = func() []byte {
	b, err := EncodeListed(roaring64.BitmapOf(1))
	if err != nil {
		panic(err)
	}

	return b
}()

// EraHeights are the last block heights before Genesis and before Chronicle on params, ascending
// and without repeats. Every lane's floor at each is kept for good: a position it settles was mined
// at or below that height, which picks the script rules for a coin with no stored height. An
// activation height of 1 or less is left out, and nil params give none.
func EraHeights(params *chaincfg.Params) []uint32 {
	if params == nil {
		return nil
	}

	var eras []uint32

	for _, activation := range []uint32{params.GenesisActivationHeight, params.ChronicleActivationHeight} {
		if activation > 1 {
			eras = append(eras, activation-1)
		}
	}

	slices.Sort(eras)

	return slices.Compact(eras)
}

// StoredFloor is a floor with its anchor block, as the store returns it.
type StoredFloor struct {
	Floor
	AnchorBlockID uint32
	AnchorHeight  uint32
	AnchorHash    chainhash.Hash
}

// RowsAbove asks for a lane's map rows whose range ends above Above, from blocks at MaxHeight or
// below: a floor's position minus one and its anchor's height, as a floor calculation reads them.
type RowsAbove struct {
	Lane      uint8
	Above     uint64
	MaxHeight uint32
}

// FloorAnchor names a stored floor by its lane and anchor block, without the floor itself. A reader
// picks each lane's floor from these, then reads that one floor with its listed positions.
type FloorAnchor struct {
	Lane          uint8
	AnchorBlockID uint32
	AnchorHeight  uint32
	AnchorHash    chainhash.Hash
}

// MaxFloorListedBytes is the largest listed bitmap one floor holds, the limit one map row's hole
// data has. A floor whose list passes it is refused, and readers keep using the floor before it.
const MaxFloorListedBytes = MaxRowHoleDataBytes

// Check validates a floor against itself and returns its listed positions, nil when none.
func (f Floor) Check() (*roaring64.Bitmap, error) {
	if f.Position == 0 || f.Position > MaxPosition+1 {
		return nil, errors.NewProcessingError("lane %d floor %d is not within 1 to %d", f.Lane, f.Position, uint64(MaxPosition)+1)
	}

	if f.Listed == nil {
		return nil, nil
	}

	if len(f.Listed) > MaxFloorListedBytes {
		return nil, errors.NewProcessingError("lane %d floor %d: listed positions of %d bytes are over the limit of %d", f.Lane, f.Position, len(f.Listed), MaxFloorListedBytes)
	}

	listed, err := DecodeHoleData(f.Listed)
	if err != nil {
		return nil, errors.NewProcessingError("lane %d floor %d: listed positions", f.Lane, f.Position, err)
	}

	if listed.Maximum() >= f.Position {
		return nil, errors.NewProcessingError("lane %d floor %d lists position %d, at or above the floor", f.Lane, f.Position, listed.Maximum())
	}

	return listed, nil
}

// CheckFloors validates the floors written at one anchor: each by itself, at most one per lane.
func CheckFloors(floors []Floor) error {
	var seen [MaxLane + 1]bool

	for i, f := range floors {
		if _, err := f.Check(); err != nil {
			return errors.NewProcessingError("floor %d", i, err)
		}

		if seen[f.Lane] {
			return errors.NewProcessingError("floor %d: a second floor for lane %d at one anchor", i, f.Lane)
		}

		seen[f.Lane] = true
	}

	return nil
}

// SameFloor reports whether two floors say the same thing: lane, floor and the same listed
// positions. A retried insert compares with it rather than with the bytes.
func SameFloor(a, b Floor) (bool, error) {
	if a.Lane != b.Lane || a.Position != b.Position || (a.Listed == nil) != (b.Listed == nil) {
		return false, nil
	}

	if bytes.Equal(a.Listed, b.Listed) {
		return true, nil
	}

	al, err := DecodeHoleData(a.Listed)
	if err != nil {
		return false, err
	}

	bl, err := DecodeHoleData(b.Listed)
	if err != nil {
		return false, err
	}

	return al.Equals(bl), nil
}

// EncodeListed returns listed as a floor's Listed bytes: nil for no position, otherwise the
// canonical run-optimized portable encoding. listed is not changed.
func EncodeListed(listed *roaring64.Bitmap) ([]byte, error) {
	if listed == nil || listed.IsEmpty() {
		return nil, nil
	}

	bm := listed.Clone()
	bm.RunOptimize()

	out, err := bm.ToBytes()
	if err != nil {
		return nil, errors.NewProcessingError("encode a floor's listed positions", err)
	}

	return out, nil
}
