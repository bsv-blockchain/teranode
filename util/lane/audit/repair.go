package audit

import (
	"github.com/RoaringBitmap/roaring/v2"
	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// CoinRepairDepth is the conversion's fixed minimum depth below the best block before a coin's
// stored block is trusted as where its creator was mined. A coin's block is written at its create or
// by utxoset's stamp, and the stamp completes before the containment rows naming the block are
// dropped; a spend journal row copies its output's block when the output is spent. The containment partition width is the database's own, set from its retention.
const CoinRepairDepth = 1_440

// repairSet gathers the positions the conversion's repair may add to a main-chain block's rows. A
// block named by any containment row takes its positions from those rows rather than its coins; a
// block no containment row names, which the containment table no longer reaches, takes them from the
// coins whose stored block it is. Preserved rows add theirs either way.
type repairSet struct {
	fromRecords   map[uint32]lane.LaneBitmaps
	fromCoins     map[uint32]lane.LaneBitmaps
	fromPreserved map[uint32]lane.LaneBitmaps
	named         *roaring.Bitmap // blocks a containment row names, with a position or without
}

func (t *Tally) repairs() *repairSet {
	if t.repair == nil {
		t.repair = &repairSet{
			fromRecords: map[uint32]lane.LaneBitmaps{}, fromCoins: map[uint32]lane.LaneBitmaps{}, fromPreserved: map[uint32]lane.LaneBitmaps{},
			named: roaring.New(),
		}
	}

	return t.repair
}

// RepairFromRecord notes a containment row (utxoset tx_mined) that says block blockID took own. A
// row naming a block off the walked main chain, or holding no position in lanes 0 to 253, adds no
// position; a main-chain block it names still takes no positions from its coins.
func (t *Tally) RepairFromRecord(blockID uint32, own uint64) {
	if !t.repairable(blockID) {
		return
	}

	r := t.repairs()
	r.named.Add(blockID)

	if l, p := lane.Unpack(own); lane.Valid(own) && l < lane.CoinbaseLane {
		addRepair(r.fromRecords, blockID, l, p)
	}
}

// RepairFromPreserved notes a preserved row (utxoset preserved_parent) that says block blockID took
// own. Such a row can outlive its transaction's containment row, so its position joins whichever
// source the block takes; it does not make the block one a containment row names.
func (t *Tally) RepairFromPreserved(blockID uint32, own uint64) {
	if l, p := lane.Unpack(own); t.repairable(blockID) && lane.Valid(own) && l < lane.CoinbaseLane {
		addRepair(t.repairs().fromPreserved, blockID, l, p)
	}
}

// RepairFromCoin notes a coin (a utxoset unspent output or spend journal row) whose stored block is
// blockID and whose creator holds own. Only a main-chain block at least CoinRepairDepth below the best walked block counts.
func (t *Tally) RepairFromCoin(blockID uint32, own uint64) {
	l, p := lane.Unpack(own)
	if !t.repairable(blockID) || !lane.Valid(own) || l >= lane.CoinbaseLane || len(t.chain.Blocks) == 0 {
		return
	}

	height, ok := t.chain.height(blockID)
	if !ok || t.chain.Blocks[len(t.chain.Blocks)-1].Height-height < CoinRepairDepth {
		return
	}

	// A block a containment row names takes no positions from its coins (Repairs).
	if t.repair != nil && t.repair.named.Contains(blockID) {
		return
	}

	addRepair(t.repairs().fromCoins, blockID, l, p)
}

// mergeRepairs adds the repairs other noted to t's, and leaves other's maps to t. Containment rows
// win over coins whichever tally noted them: other's coin repairs for a block the merged containment
// rows name are dropped here, and t's own are left out of the repairs Repairs returns.
func (t *Tally) mergeRepairs(other *Tally) {
	if other.repair == nil {
		return
	}

	mine, theirs := t.repairs(), other.repair

	mine.named.Or(theirs.named)
	mergeRepairMaps(mine.fromRecords, theirs.fromRecords)
	mergeRepairMaps(mine.fromPreserved, theirs.fromPreserved)

	for id := range theirs.fromCoins {
		if mine.named.Contains(id) {
			delete(theirs.fromCoins, id)
		}
	}

	mergeRepairMaps(mine.fromCoins, theirs.fromCoins)
}

// mergeRepairMaps ORs src's bitmaps into dst per block and lane, taking over those dst lacks.
func mergeRepairMaps(dst, src map[uint32]lane.LaneBitmaps) {
	for id, lanes := range src {
		mine := dst[id]
		if mine == nil {
			dst[id] = lanes
			continue
		}

		for l, bm := range lanes {
			if mine[l] == nil {
				mine[l] = bm
			} else {
				mine[l].Or(bm)
			}
		}
	}
}

// DropRepairs frees what the repair noted, once its rows are written.
func (t *Tally) DropRepairs() {
	t.repair = nil
}

// repairable reports whether a repair may add rows to block blockID: a main-chain block whose mined
// step has run (its rows are the mined step's to write until then), and not ID 0, which names a
// seeded record as well as genesis, so 0 is never checked (queue).
func (t *Tally) repairable(blockID uint32) bool {
	return t.chain != nil && blockID != 0 && t.chain.OnMain(blockID) && t.chain.minedSet.Contains(blockID)
}

func addRepair(m map[uint32]lane.LaneBitmaps, blockID uint32, l uint8, p uint64) {
	lanes := m[blockID]
	if lanes == nil {
		lanes = lane.LaneBitmaps{}
		m[blockID] = lanes
	}

	bm := lanes[l]
	if bm == nil {
		bm = roaring64.New()
		lanes[l] = bm
	}

	bm.Add(p)
}

// Repairs returns, per main-chain block, the positions in lanes 0 to 253 the store says it took:
// from containment rows for a block they name, otherwise from the coins whose stored block it is,
// and from preserved rows either way.
func (t *Tally) Repairs() map[uint32]lane.LaneBitmaps {
	out := map[uint32]lane.LaneBitmaps{}
	if t.repair == nil {
		return out
	}

	for id, lanes := range t.repair.fromRecords {
		mergeRepair(out, id, lanes)
	}

	for id, lanes := range t.repair.fromCoins {
		if !t.repair.named.Contains(id) {
			mergeRepair(out, id, lanes)
		}
	}

	for id, lanes := range t.repair.fromPreserved {
		mergeRepair(out, id, lanes)
	}

	return out
}

// mergeRepair adds a block's positions to out without changing the noted sets.
func mergeRepair(out map[uint32]lane.LaneBitmaps, blockID uint32, lanes lane.LaneBitmaps) {
	if out[blockID] == nil {
		out[blockID] = lane.LaneBitmaps{}
	}

	for l, bm := range lanes {
		if have := out[blockID][l]; have != nil {
			have.Or(bm)
		} else {
			out[blockID][l] = bm.Clone()
		}
	}
}
