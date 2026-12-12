package blockassembly

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockassembly/subtreeprocessor"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// The running cap at an unmined reload (subtreeprocessor/running_cap.go; the lanes design, "Stuck
// transactions: capped, then dropped and locked").
//
// Today's reload loads every unmined record and unlocks the locked ones. A record the running cap
// dropped is locked and unmined, so the reload would load and unlock it again. Under strict lane
// input the reload therefore judges each record by its lane position against the cap for its
// target, block assembly's current block: a record below its lane's cap grant, and a record that
// spends one the reload skipped, is skipped, left locked, locked when it is not, and kept as
// dropped (subtreeprocessor.RecordReloadCap). A failed lock or cap read fails the reload, which
// is retried. At utxostore_laneMigration shadow before the historical conversion the reload loads as
// today and only counts what it would skip.

// reloadCap judges one reload's records against the running cap.
type reloadCap struct {
	strict bool
	// laneCap is the cap read, nil when the target is within the cap and nothing is over it.
	laneCap *lane.Cap
	// height is the reload target's height.
	height uint32
	// firsts holds, by lane, the first position of the lane's cap grant; 0 caps nothing.
	firsts [lane.MaxLane + 1]uint64
	// skipped holds the records skipped, and toLock those of them to lock: each one not known to be
	// locked.
	skipped     map[chainhash.Hash]struct{}
	toLock      []chainhash.Hash
	overCap     int
	descendants int
}

// newReloadCap reads the cap for the reload target, block assembly's current block. It returns nil
// at off and with no target. A target within the cap returns a cap that caps nothing. Under strict
// lane input a failed read is returned; below it the reload counts nothing.
func (b *BlockAssembler) newReloadCap(ctx context.Context) (*reloadCap, error) {
	if b.settings == nil || !b.settings.UtxoStore.LaneMigration.Stamps() {
		return nil, nil
	}

	strict := b.settings.UtxoStore.LaneStrict()

	header, height := b.CurrentBlock()
	retention := b.settings.UtxoStore.UnminedTxRetention

	if header == nil {
		return nil, nil
	}

	if height <= retention {
		return &reloadCap{strict: strict, height: height}, nil
	}

	c, err := b.blockchainClient.LaneCap(ctx, header.Hash(), height-retention)
	if err == nil && c == nil {
		err = errors.NewProcessingError("no lane cap returned")
	}

	if err != nil {
		if strict {
			return nil, errors.NewProcessingError("[loadUnminedTransactions] reading the running cap for height %d", height-retention, err)
		}

		b.logger.Warnf("[loadUnminedTransactions] reading the running cap for height %d: %v; the reload counts nothing over it", height-retention, err)

		return nil, nil
	}

	// An unknown lane caps nothing, so its records over the cap would be loaded and unlocked.
	if strict && len(c.Unknown) != 0 {
		return nil, errors.NewProcessingError("[loadUnminedTransactions] the running cap for height %d has unknown lanes %v", height-retention, c.Unknown)
	}

	r := &reloadCap{strict: strict, height: height, laneCap: c}

	for _, g := range c.Grants {
		if g.First > lane.FirstPosition {
			r.firsts[g.Lane] = g.First
		}
	}

	return r, nil
}

// over reports whether the packed lane position pos is below its lane's cap grant.
func (r *reloadCap) over(pos uint64) bool {
	if !lane.Valid(pos) {
		return false
	}

	l, p := lane.Unpack(pos)

	return p < r.firsts[l]
}

// keep judges one record, parents before children: it reports whether the reload loads it. A
// record over the cap, or spending one already judged so, is skipped under strict lane input, and
// below it only counted and loaded. parentOverCap is a record the reload from the lane window judged
// to spend one over the cap by the parent position it carries (utxo.UnminedTransaction.ParentOverCap).
func (r *reloadCap) keep(hash chainhash.Hash, pos uint64, parents []chainhash.Hash, parentOverCap, locked bool) bool {
	if r == nil {
		return true
	}

	switch {
	case r.over(pos):
		r.overCap++
	case parentOverCap, r.spendsSkipped(parents):
		r.descendants++
	default:
		return true
	}

	if r.skipped == nil {
		r.skipped = make(map[chainhash.Hash]struct{})
	}

	r.skipped[hash] = struct{}{}

	if !r.strict {
		return true
	}

	if !locked {
		r.toLock = append(r.toLock, hash)
	}

	return false
}

func (r *reloadCap) spendsSkipped(parents []chainhash.Hash) bool {
	if len(r.skipped) == 0 {
		return false
	}

	for _, parent := range parents {
		if _, ok := r.skipped[parent]; ok {
			return true
		}
	}

	return false
}

// filterByPosition returns txs without the records the cap skips by their own lane position or a
// parent position they carry, in one pass and in any order. It skips only under strict lane input:
// below it, filter counts every record once.
func (r *reloadCap) filterByPosition(txs []*utxo.UnminedTransaction) []*utxo.UnminedTransaction {
	if r == nil || !r.strict {
		return txs
	}

	kept := txs[:0]

	for _, tx := range txs {
		if (r.over(tx.LanePosition) || tx.ParentOverCap) && !r.keep(tx.Hash, tx.LanePosition, nil, tx.ParentOverCap, tx.Locked) {
			continue
		}

		kept = append(kept, tx)
	}

	// clear the tail so the dropped records can be collected
	for i := len(kept); i < len(txs); i++ {
		txs[i] = nil
	}

	return kept
}

// filter returns txs without the records the cap skips. txs is in load order, parents first; a
// child sorted before its parent is found by a further pass.
func (r *reloadCap) filter(txs []*utxo.UnminedTransaction) []*utxo.UnminedTransaction {
	if r == nil {
		return txs
	}

	for {
		before := len(r.skipped)
		kept := txs[:0]

		for _, tx := range txs {
			var parents []chainhash.Hash
			if tx.TxInpoints != nil {
				parents = tx.TxInpoints.ParentTxHashes
			}

			if r.keep(tx.Hash, tx.LanePosition, parents, tx.ParentOverCap, tx.Locked) {
				kept = append(kept, tx)
			}
		}

		// clear the tail so the dropped records can be collected
		for i := len(kept); i < len(txs); i++ {
			txs[i] = nil
		}

		txs = kept

		// below strict nothing is skipped, and a pass that skips nothing new is the last
		if !r.strict || len(r.skipped) == before {
			return txs
		}
	}
}

// filterDescendants returns batch and its validated heights, in load order, without the records
// that spend one the cap skipped. Their lock state did not go through the sort, so each is locked.
func (r *reloadCap) filterDescendants(batch []*utxo.UnminedTransaction, heights []uint32) ([]*utxo.UnminedTransaction, []uint32) {
	if r == nil || len(r.skipped) == 0 {
		return batch, heights
	}

	if len(heights) != len(batch) {
		heights = nil
	}

	kept := batch[:0]
	keptHeights := heights[:0]

	for i, tx := range batch {
		var parents []chainhash.Hash
		if tx.TxInpoints != nil {
			parents = tx.TxInpoints.ParentTxHashes
		}

		// its own position was judged as it was read
		if !r.keep(tx.Hash, 0, parents, false, false) {
			continue
		}

		kept = append(kept, tx)

		if heights != nil {
			keptHeights = append(keptHeights, heights[i])
		}
	}

	return kept, keptHeights
}

// unlockable returns locked without the records the cap skipped, which stay locked.
func (r *reloadCap) unlockable(locked []chainhash.Hash) []chainhash.Hash {
	if r == nil || !r.strict || len(r.skipped) == 0 {
		return locked
	}

	kept := locked[:0]

	for _, hash := range locked {
		if _, ok := r.skipped[hash]; !ok {
			kept = append(kept, hash)
		}
	}

	return kept
}

// finishReloadCap counts the reload's judgement, locks the skipped records not yet locked, keeps
// every skipped record as dropped and publishes the cap for arrivals. A failed lock fails the reload.
func (b *BlockAssembler) finishReloadCap(ctx context.Context, r *reloadCap) error {
	if r == nil {
		return nil
	}

	action := reloadCapCounted
	if r.strict {
		action = reloadCapSkipped
	}

	prometheusReloadCap.WithLabelValues(reloadCapOverCap, action).Add(float64(r.overCap))
	prometheusReloadCap.WithLabelValues(reloadCapDescendant, action).Add(float64(r.descendants))

	if !r.strict || len(r.skipped) == 0 {
		if r.overCap+r.descendants > 0 {
			b.logger.Infof("[loadUnminedTransactions] %d records are over the running cap at height %d and %d spend one; at shadow before the lane conversion they are only counted", r.overCap, r.height, r.descendants)
		}

		b.subtreeProcessor.RecordReloadCap(r.height, r.laneCap, nil)

		return nil
	}

	if len(r.toLock) > 0 {
		// one the longest chain mined as the lock landed is unlocked and not kept as dropped
		mined, err := subtreeprocessor.LockUnlessMined(ctx, b.utxoStore, r.toLock)
		if err == nil && len(mined) != 0 {
			err = b.utxoStore.SetLocked(ctx, mined, false)
		}

		if err != nil {
			return errors.NewProcessingError("[loadUnminedTransactions] locking %d records the running cap skips", len(r.toLock), err)
		}

		for _, hash := range mined {
			delete(r.skipped, hash)
		}

		prometheusReloadCap.WithLabelValues(reloadCapLocked, reloadCapSkipped).Add(float64(len(r.toLock) - len(mined)))
	}

	hashes := make([]chainhash.Hash, 0, len(r.skipped))
	for hash := range r.skipped {
		hashes = append(hashes, hash)
	}

	b.subtreeProcessor.RecordReloadCap(r.height, r.laneCap, hashes)

	b.logger.Infof("[loadUnminedTransactions] skipped %d records over the running cap at height %d and %d that spend one, locking %d of them", r.overCap, r.height, r.descendants, len(r.toLock))

	return nil
}

// UnminedAgeHeight is the height the running cap dates an unmined record from when only its legacy
// fields can, as lanes Step 9's drain at off does: the highest height of the blocks it is mined in
// when it has any, else its unmined_since. A reorg's move-back backdates unmined_since by the
// retention (utxo.BackdatedUnminedSince) but leaves the moved-back block in the record's block ids,
// so such a record is dated by that block. blockHeights caches block id to height across calls.
func (b *BlockAssembler) UnminedAgeHeight(ctx context.Context, tx *utxo.UnminedTransaction, blockHeights map[uint32]uint32) (uint32, error) {
	if len(tx.BlockIDs) > 0 {
		return b.highestBlockHeight(ctx, tx, blockHeights)
	}

	return uint32(max(tx.UnminedSince, 0)), nil //nolint:gosec // a block height
}

// OverUnminedCap reports whether a record dated at ageHeight (UnminedAgeHeight) is over the running
// cap at tip: at least retention, utxostore_unminedTxRetention, blocks older. An age of 0 is unknown
// and never over.
func OverUnminedCap(ageHeight, tip, retention uint32) bool {
	return ageHeight != 0 && tip >= ageHeight && tip-ageHeight >= retention
}

// Labels of teranode_blockassembly_reload_running_cap_total.
const (
	reloadCapOverCap    = "over_cap"
	reloadCapDescendant = "descendant"
	reloadCapLocked     = "locked"
	reloadCapCounted    = "counted"
	reloadCapSkipped    = "skipped"
)
