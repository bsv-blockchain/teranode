package blockassembly

import (
	"context"
	"maps"
	"slices"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockassembly/subtreeprocessor"
	"github.com/bsv-blockchain/teranode/services/blockassembly/unminedsort"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// The running cap at an unmined reload (subtreeprocessor/running_cap.go; the lanes design, "Stuck
// transactions: capped, then dropped and locked").
//
// Today's reload loads every unmined record and unlocks the locked ones. A record the running cap
// dropped is locked and unmined, so the reload would load and unlock it again. Where the cap acts
// (settings.UtxoStoreSettings.RunningCapActs) the reload therefore judges each record by its lane
// position against the cap for its target, block assembly's current block: a record below its
// lane's cap grant, and a record that spends one the reload skipped, is skipped, left locked, locked
// when it is not, and kept as dropped (subtreeprocessor.RecordReloadCap). A failed lock or cap read fails the reload, which
// is retried. At utxostore_laneMigration shadow before the historical conversion the reload loads as
// today and only counts what it would skip. At rows and lanes the reload reads the lane window
// (laneWindowLoad), which judges each record by the lane rows of block assembly's chain. A record
// found mined is not loaded: at rows it is passed on only for the repair of its unmined mark, and at
// lanes, where no block unlocks a record, one read locked is unlocked (minedLocked).

// reloadCap judges one reload's records against the running cap.
type reloadCap struct {
	// acts is settings.UtxoStoreSettings.RunningCapActs: the reload locks and drops what is over the
	// cap; otherwise it only counts it
	acts bool
	// laneCap is the cap read, nil when the target is within the cap and nothing is over it.
	laneCap *lane.Cap
	// height is the reload target's height.
	height uint32
	// firsts holds, by lane, the first position of the lane's cap grant; 0 caps nothing.
	firsts [lane.MaxLane + 1]uint64
	// skipped holds the records skipped, as read (where the cap acts, for the dropped set to put
	// back), and toLock those of them still to lock where the cap acts: every one, including one
	// read locked, since the lock also reports which a block has mined. locked counts those locked.
	skipped map[chainhash.Hash]*utxo.UnminedTransaction
	// mined holds the skipped records the lock found mined, which the reload leaves as they are
	mined map[chainhash.Hash]struct{}
	// minedLocked holds the records the lane window found mined that were read locked, which the
	// reload unlocks at lanes, where no block does
	minedLocked []chainhash.Hash
	toLock      []chainhash.Hash
	locked      int
	overCap     int
	descendants int
}

// newReloadCap reads the cap for the reload target, block assembly's current block at header and
// height, as the reload read it once for its whole run. It returns nil at off and with no target. A
// target within the cap returns a cap that caps nothing. Where the cap acts
// (settings.UtxoStoreSettings.RunningCapActs) a failed read is returned; elsewhere the reload counts
// nothing.
func (b *BlockAssembler) newReloadCap(ctx context.Context, header *model.BlockHeader, height uint32) (*reloadCap, error) {
	if b.settings == nil || !b.settings.UtxoStore.LaneMigration.Stamps() {
		return nil, nil
	}

	acts := b.settings.UtxoStore.RunningCapActs()
	retention := b.settings.UtxoStore.UnminedTxRetention

	if header == nil {
		return nil, nil
	}

	if height <= retention {
		return &reloadCap{acts: acts, height: height}, nil
	}

	c, err := b.blockchainClient.LaneCap(ctx, header.Hash(), height-retention)
	if err == nil && c == nil {
		err = errors.NewProcessingError("no lane cap returned")
	}

	if err != nil {
		if acts {
			return nil, errors.NewProcessingError("[loadUnminedTransactions] reading the running cap for height %d", height-retention, err)
		}

		b.logger.Warnf("[loadUnminedTransactions] reading the running cap for height %d: %v; the reload counts nothing over it", height-retention, err)

		return nil, nil
	}

	// An unknown lane caps nothing, so its records over the cap would be loaded and unlocked.
	if acts && len(c.Unknown) != 0 {
		return nil, errors.NewProcessingError("[loadUnminedTransactions] the running cap for height %d has unknown lanes %v", height-retention, c.Unknown)
	}

	r := &reloadCap{acts: acts, height: height, laneCap: c}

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
// record over the cap, or spending one already judged so, is skipped where the cap acts, and
// elsewhere only counted and loaded. parentOverCap is a record the reload from the lane window judged
// to spend one over the cap by the parent position it carries (utxo.UnminedTransaction.ParentOverCap).
func (r *reloadCap) keep(hash chainhash.Hash, pos uint64, parents []chainhash.Hash, parentOverCap bool) bool {
	if r == nil {
		return true
	}

	// judged already: by filterRoots where the cap only counts, or by closeSkippedOver before the drain
	if _, ok := r.skipped[hash]; ok {
		return !r.acts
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
		r.skipped = make(map[chainhash.Hash]*utxo.UnminedTransaction)
	}

	r.skipped[hash] = nil

	if !r.acts {
		return true
	}

	// One read locked is locked again: a block may have mined it since the read, and LockUnmined
	// reports that, so it is not kept as dropped.
	r.toLock = append(r.toLock, hash)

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

// skipsRoot reports whether filterRoots would leave tx out, without recording anything.
func (r *reloadCap) skipsRoot(tx *utxo.UnminedTransaction) bool {
	return r != nil && r.acts && (r.over(tx.LanePosition) || tx.ParentOverCap)
}

// filterRoots returns txs without the records over the cap by their own lane position or by a parent
// position they carry (utxo.UnminedTransaction.ParentOverCap), in one pass and in any order.
// lockReloadRoots then locks them, so that filter derives their descendants only from the roots that
// locked.
func (r *reloadCap) filterRoots(txs []*utxo.UnminedTransaction) []*utxo.UnminedTransaction {
	if r == nil {
		return txs
	}

	kept := txs[:0]

	for _, tx := range txs {
		if r.keep(tx.Hash, tx.LanePosition, nil, tx.ParentOverCap) {
			kept = append(kept, tx)
		} else {
			r.skipped[tx.Hash] = ownedUnmined(tx)
		}
	}

	// clear the tail, so a skipped record is held only by skipped
	for i := len(kept); i < len(txs); i++ {
		txs[i] = nil
	}

	return kept
}

// skipRead keeps a copy of a record the disk-sorted reload's read skipped, whose iterator batch may
// be reused, for the dropped set.
func (r *reloadCap) skipRead(tx *utxo.UnminedTransaction) {
	if r == nil || !r.acts || tx.Node == nil {
		return
	}

	if _, ok := r.skipped[tx.Node.Hash]; !ok {
		return
	}

	r.skipped[tx.Node.Hash] = ownedUnmined(tx)
}

// ownedUnmined copies tx's node, which a reload's batch may reuse for the next record (Sorter.Drain
// does), keeping its parents and position, for the dropped set.
func ownedUnmined(tx *utxo.UnminedTransaction) *utxo.UnminedTransaction {
	owned := &utxo.UnminedTransaction{TxInpoints: tx.TxInpoints, LanePosition: tx.LanePosition}

	if tx.Node != nil {
		node := *tx.Node
		owned.Node = &node
	}

	return owned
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

			if r.keep(tx.Hash, tx.LanePosition, parents, tx.ParentOverCap) {
				kept = append(kept, tx)
			} else {
				r.skipped[tx.Hash] = ownedUnmined(tx)
			}
		}

		// clear the tail, so a skipped record is held only by skipped
		for i := len(kept); i < len(txs); i++ {
			txs[i] = nil
		}

		txs = kept

		// where the cap only counts nothing is skipped, and a pass that skips nothing new is the last
		if !r.acts || len(r.skipped) == before {
			return txs
		}
	}
}

// closeSkippedOver adds to the records the cap skipped, where it acts and skipped any, every record
// in sorted that descends from one, before the drain adds any record to the pool. The sort puts a
// parent ahead of its children by CreatedAt, but a child comes first when its parent's record was
// written again after it or the validators' clocks disagree, so one read in that order can miss a
// descendant: it reads sorted again until a read skips nothing new. It reads the sort's local runs,
// not the store. beat is called at the start of each read and every reloadCloseBeatEvery records
// read, counted across reads.
func (r *reloadCap) closeSkippedOver(ctx context.Context, sorted *unminedsort.Sorter, beat func()) (reads int, err error) {
	if r == nil || !r.acts || len(r.skipped) == 0 {
		return 0, nil
	}

	n := 0

	for {
		before := len(r.skipped)

		beat()

		err = sorted.Scan(ctx, func(tx *utxo.UnminedTransaction) error {
			if n++; n%reloadCloseBeatEvery == 0 {
				beat()
			}

			if _, ok := r.skipped[tx.Node.Hash]; ok {
				return nil
			}

			var parents []chainhash.Hash
			if tx.TxInpoints != nil {
				parents = tx.TxInpoints.ParentTxHashes
			}

			// its own position was judged as it was read
			if !r.keep(tx.Node.Hash, 0, parents, false) {
				r.skipped[tx.Node.Hash] = ownedUnmined(tx)
			}

			return nil
		})

		reads++

		if err != nil {
			return reads, errors.NewProcessingError("[loadUnminedTransactions] reading the sorted records for the descendants of %d records the running cap skips", before, err)
		}

		if len(r.skipped) == before {
			return reads, nil
		}
	}
}

// reloadCloseBeatEvery is how many sorted records closeSkippedOver reads between heartbeats, about
// half a second's reading.
var reloadCloseBeatEvery = 1 << 20

// filterDescendants returns batch and its validated heights, in load order, without the records
// that spend one the cap skipped. Their lock state did not go through the sort, so each is locked.
// Where the cap acts closeSkippedOver has already found every such record, whatever its CreatedAt,
// so this finds none it did not; where the cap only counts it makes the one pass that counts them.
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
		if !r.keep(tx.Hash, 0, parents, false) {
			r.skipped[tx.Hash] = ownedUnmined(tx)

			continue
		}

		kept = append(kept, tx)

		if heights != nil {
			keptHeights = append(keptHeights, heights[i])
		}
	}

	return kept, keptHeights
}

// unlockable returns locked without the records the cap skipped, which stay locked, and those its
// lock found mined, which are left as they are: a block's mined write unlocks them. At lanes no block
// writes a record, so the records the lane window found mined that were read locked are added
// (minedLocked); the window loads none of them, so none is in locked already.
func (r *reloadCap) unlockable(locked []chainhash.Hash) []chainhash.Hash {
	if r == nil || !r.acts {
		return locked
	}

	kept := locked

	if len(r.skipped)+len(r.mined) > 0 {
		kept = locked[:0]

		for _, hash := range locked {
			_, skipped := r.skipped[hash]
			_, mined := r.mined[hash]

			if !skipped && !mined {
				kept = append(kept, hash)
			}
		}
	}

	return append(kept, r.minedLocked...)
}

// lockReloadRoots locks, where the cap acts, the records skipped so far, which are those over the
// cap, before their descendants are judged. One the store did not lock that a second read finds
// mined on the longest chain since the first (lockReloadSkipped) is not kept as dropped, so its
// children load as any record does. A failed lock fails the reload.
func (b *BlockAssembler) lockReloadRoots(ctx context.Context, r *reloadCap) error {
	if r == nil || !r.acts || len(r.toLock) == 0 {
		return nil
	}

	if err := b.lockReloadSkipped(ctx, r); err != nil {
		return err
	}

	r.toLock = r.toLock[:0]

	return nil
}

// reloadCapLockTimeout bounds each store call of the reload's lock of the records the running cap
// skips, and is the context of each call of its second read (reloadSkippedMined). Both run while the
// subtree processor is held; on utxoset a row another open transaction
// holds would otherwise hold it until that transaction ends. A call cut short fails the reload, as a
// refused one does. The lock sends reloadCapLockChunk hashes a call, so a set too large to lock
// within one deadline makes progress as long as each chunk finishes within its own.
var (
	reloadCapLockTimeout = 10 * time.Second
	reloadCapLockChunk   = 4096
	// reloadHeldReadKeys is the keys a read of which locked records still exist asks for at once,
	// below Aerospike's 5,000-key batch limit
	reloadHeldReadKeys = 1000
)

// lockReloadSkipped locks r.toLock (LockUnmined) and forgets those mined on the longest chain since
// the read. The store also skips a record that is conflicting or gone, so each one it did not lock is
// read again (reloadSkippedMined), and only one that is still stored, not conflicting and no longer
// unmined is forgotten; any other stays skipped, so its children stay out and are locked with it.
func (b *BlockAssembler) lockReloadSkipped(ctx context.Context, r *reloadCap) error {
	locked, _, err := subtreeprocessor.LockUnminedInChunks(ctx, b.utxoStore, r.toLock, reloadCapLockChunk, reloadCapLockTimeout)
	if err != nil {
		return errors.NewProcessingError("[loadUnminedTransactions] locking %d records the running cap skips", len(r.toLock), err)
	}

	isLocked := make(map[chainhash.Hash]struct{}, len(locked))
	for _, hash := range locked {
		isLocked[hash] = struct{}{}
	}

	var notLocked []chainhash.Hash

	for _, hash := range r.toLock {
		if _, ok := isLocked[hash]; !ok {
			notLocked = append(notLocked, hash)
		}
	}

	mined, err := b.reloadSkippedMined(ctx, notLocked)
	if err != nil {
		return err
	}

	for _, hash := range mined {
		delete(r.skipped, hash)

		if r.mined == nil {
			r.mined = make(map[chainhash.Hash]struct{})
		}

		r.mined[hash] = struct{}{}
	}

	r.locked += len(locked)

	return nil
}

// reloadSkippedMined returns those of hashes whose record is stored, not conflicting and carries no
// unmined mark: mined on the longest chain. It reads reloadCapLockChunk hashes a call, each with a
// context of reloadCapLockTimeout, which the SQL and utxoset stores stop at; Aerospike's BatchDecorate
// does not read the context and waits up to its batch policy's timeout (aerospike_batchPolicy). A
// failed read, or a per-record error other than not found, fails the reload.
//
// At utxostore_laneMigration=lanes it returns none without reading: the lock there does not depend on
// mined state, so a record it did not lock is conflicting or gone, and the unmined mark says nothing.
func (b *BlockAssembler) reloadSkippedMined(ctx context.Context, hashes []chainhash.Hash) ([]chainhash.Hash, error) {
	if b.settings.UtxoStore.LaneMigration.StopsMinedWrites() {
		return nil, nil
	}

	var mined []chainhash.Hash

	for start := 0; start < len(hashes); start += reloadCapLockChunk {
		chunk := hashes[start:min(start+reloadCapLockChunk, len(hashes))]

		unresolved := make([]*utxo.UnresolvedMetaData, len(chunk))
		for i := range chunk {
			unresolved[i] = &utxo.UnresolvedMetaData{Hash: chunk[i], Idx: i}
		}

		readCtx, cancel := context.WithTimeout(ctx, reloadCapLockTimeout)
		err := b.utxoStore.BatchDecorate(readCtx, unresolved, fields.UnminedSince, fields.Conflicting)

		cancel()

		if err != nil {
			return nil, errors.NewProcessingError("[loadUnminedTransactions] reading %d records the running cap did not lock", len(chunk), err)
		}

		for i, u := range unresolved {
			switch {
			case u.Err == nil && u.Data != nil:
				if !u.Data.Conflicting && u.Data.UnminedSince == 0 {
					mined = append(mined, chunk[i])
				}
			case u.Err != nil && errors.Is(u.Err, errors.ErrTxNotFound):
			default:
				return nil, errors.NewProcessingError("[loadUnminedTransactions] reading %s, which the running cap did not lock", chunk[i], u.Err)
			}
		}
	}

	return mined, nil
}

// finishReloadCap counts the reload's judgement, locks the skipped descendants (lockReloadRoots
// locked the records over the cap), keeps every skipped record as dropped and publishes the cap for
// arrivals. A failed lock fails the reload.
func (b *BlockAssembler) finishReloadCap(ctx context.Context, r *reloadCap) error {
	if r == nil {
		return nil
	}

	action := reloadCapCounted
	if r.acts {
		action = reloadCapSkipped
	}

	prometheusReloadCap.WithLabelValues(reloadCapOverCap, action).Add(float64(r.overCap))
	prometheusReloadCap.WithLabelValues(reloadCapDescendant, action).Add(float64(r.descendants))

	if !r.acts || len(r.skipped) == 0 {
		if !r.acts && r.overCap+r.descendants > 0 {
			b.logger.Infof("[loadUnminedTransactions] %d records are over the running cap at height %d and %d spend one; at shadow before the lane conversion they are only counted", r.overCap, r.height, r.descendants)
		}

		b.subtreeProcessor.RecordReloadCap(r.height, r.laneCap, nil)

		return nil
	}

	// the store locks only what the longest chain has not mined; one mined since the read is not
	// kept as dropped, and is passed below so its skipped children are judged at the next block.
	if len(r.toLock) > 0 {
		if err := b.lockReloadSkipped(ctx, r); err != nil {
			return err
		}
	}

	prometheusReloadCap.WithLabelValues(reloadCapLocked, reloadCapSkipped).Add(float64(r.locked))

	// a record the lock found mined is noted, so a skipped child of it is judged at the next block
	b.subtreeProcessor.RecordReloadCap(r.height, r.laneCap, r.skipped, slices.Collect(maps.Keys(r.mined))...)

	b.logger.Infof("[loadUnminedTransactions] skipped %d records over the running cap at height %d and %d that spend one, %d kept as dropped, %d of them locked by this reload", r.overCap, r.height, r.descendants, len(r.skipped), r.locked)

	return nil
}

// UnminedAgeHeight is the height the running cap dates an unmined record from when only its legacy
// fields can, as lanes Step 9's drain at off does: the highest height of the blocks it is mined in
// when it has any, else its unmined_since. A reorg's move-back backdates unmined_since by the
// retention (utxo.BackdatedUnminedSince) but leaves the moved-back block in the record's block ids,
// so such a record is dated by that block. blockHeights caches block id to height across calls.
// Nothing calls it before lanes Step 9; this PR's cap judges lane positions only.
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

// unlockLoaded unlocks the records a load read locked. At lanes the cap's lock keeps a record's delete
// height, so the pruner can delete a mined record the load read locked before the unlock reaches it,
// and an unlock batch holding one fails whole: then the records the store still holds are unlocked
// again. The read of them runs within one reloadCapLockTimeout and stops between batches once that
// passes or ctx ends; a read that fails or stops returns the unlock's error, and a record whose own
// read fails is unlocked again with those held.
func (b *BlockAssembler) unlockLoaded(ctx context.Context, hashes []chainhash.Hash) error {
	err := b.utxoStore.SetLocked(ctx, hashes, false)
	if err == nil || !errors.Is(err, errors.ErrTxNotFound) {
		return err
	}

	reads := make([]*utxo.UnresolvedMetaData, len(hashes))
	for i, hash := range hashes {
		reads[i] = &utxo.UnresolvedMetaData{Hash: hash, Idx: i, Fields: []fields.FieldName{fields.UnminedSince}}
	}

	readCtx, cancel := context.WithTimeout(ctx, reloadCapLockTimeout)
	defer cancel()

	for start := 0; start < len(reads); start += reloadHeldReadKeys {
		if readCtx.Err() != nil {
			return err
		}

		if readErr := b.utxoStore.BatchDecorate(readCtx, reads[start:min(start+reloadHeldReadKeys, len(reads))], fields.UnminedSince); readErr != nil {
			return err
		}
	}

	held := make([]chainhash.Hash, 0, len(hashes))

	for i, r := range reads {
		if r.Err == nil || !errors.Is(r.Err, errors.ErrTxNotFound) {
			held = append(held, hashes[i])
		}
	}

	if len(held) == 0 {
		return nil
	}

	return b.utxoStore.SetLocked(ctx, held, false)
}
