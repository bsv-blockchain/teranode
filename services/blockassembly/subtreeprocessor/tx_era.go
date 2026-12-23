package subtreeprocessor

import (
	"sync"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/txrules"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
)

// txEra is the inclusive range of block heights whose transactions are checked under the
// same consensus rules as the next block's (txrules.EraBounds).
type txEra struct {
	lo, hi uint32
}

// SetTxEra sets the rules the template is built under to those at nextHeight, the height
// of the next block. Block assembly mines a transaction without re-checking it, so one
// validated at a height under other rules (a side block below Genesis or Chronicle, or a
// transaction in flight while the tip crosses an activation height) must
// not reach the template. A network the script engine does not know clears the era, which
// admits everything.
func (stp *SubtreeProcessor) SetTxEra(nextHeight uint32) {
	var next *txEra

	if lo, hi, ok := txrules.EraBounds(stp.settings.ChainCfgParams, nextHeight); ok {
		next = &txEra{lo: lo, hi: hi}
	}

	stp.txEra.Store(next)
}

// TxEra returns the range of validated heights the template admits, ok false when it
// admits every height.
func (stp *SubtreeProcessor) TxEra() (lo, hi uint32, ok bool) {
	era := stp.txEra.Load()
	if era == nil {
		return 0, 0, false
	}

	return era.lo, era.hi, true
}

// admitTxLocked reports whether a transaction validated at height (0 when untagged) may
// enter the template: its height is under the next block's rules and none of its parents
// was kept out. A refused transaction is recorded so its descendants are refused too,
// which is why callers offer transactions in queue order, parents before children. An
// admitted transaction that was refused before is forgotten, so its own descendants are
// admitted again. era is the caller's one snapshot of stp.txEra, so every decision of one pass
// sees the same rules. The caller holds droppedMu.
func (stp *SubtreeProcessor) admitTxLocked(era *txEra, hash chainhash.Hash, inpoints *subtreepkg.TxInpoints, height uint32) bool {
	if era.excludes(height) {
		stp.recordDroppedLocked(hash)
		return false
	}

	if len(stp.droppedTxs) == 0 {
		return true
	}

	if inpoints != nil {
		for _, parent := range inpoints.ParentTxHashes {
			if _, dropped := stp.droppedTxs[parent]; dropped {
				stp.recordDroppedLocked(hash)
				return false
			}
		}
	}

	if _, dropped := stp.droppedTxs[hash]; dropped {
		delete(stp.droppedTxs, hash)
		stp.droppedCount.Add(-1)
	}

	return true
}

// excludes reports whether a transaction validated at height (0 when untagged) is under other
// rules than era's. A nil era admits every height.
func (era *txEra) excludes(height uint32) bool {
	return era != nil && height != 0 && (height < era.lo || height > era.hi)
}

// below reports whether a transaction validated at height was validated under an earlier era's
// rules: the case block assembly rechecks (TakeTxEraRecheckRequested).
func (era *txEra) below(height uint32) bool {
	return era != nil && height != 0 && height < era.lo
}

func (stp *SubtreeProcessor) recordDroppedLocked(hash chainhash.Hash) {
	if stp.droppedTxs == nil {
		stp.droppedTxs = make(map[chainhash.Hash]struct{})
	}

	if _, ok := stp.droppedTxs[hash]; !ok {
		stp.droppedTxs[hash] = struct{}{}
		stp.droppedCount.Add(1)
	}

	prometheusSubtreeProcessorTxEraDropped.Inc()
}

// filterTxEra removes from the dequeued batches, in queue order, every transaction
// admitTxLocked or the running cap (capAdmitLocked) refuses. It runs before any of them is added
// to the tx map.
func (stp *SubtreeProcessor) filterTxEra(batches []*TxBatch) {
	capMode := stp.runningCapMode()

	var capView *laneCapView
	if capMode != capOff {
		capView = stp.laneCap.Load()
	}

	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	era := stp.txEra.Load()

	for _, b := range batches {
		// One height per node, or none: anything else is untagged.
		if len(b.validatedHeights) != len(b.nodes) {
			b.validatedHeights = nil
		}

		// one lane position per node, or none
		if len(b.positions) != len(b.nodes) {
			b.positions = nil
		}

		// At shadow before the conversion the cap only counts, which the batch scan does.
		if capMode == capCount {
			if over := capView.countOver(b.positions); over > 0 {
				prometheusRunningCapArrivals.WithLabelValues(capArrivalOverCap, capArrivalCounted).Add(float64(over))
			}
		}

		if len(stp.droppedTxs) == 0 && allInTxEra(era, b.validatedHeights) &&
			(capMode != capAct || stp.capDroppedCount.Load() == 0 && !capView.anyOver(b.positions)) {
			continue
		}

		kept := 0

		for i := range b.nodes {
			var height uint32
			if b.validatedHeights != nil {
				height = b.validatedHeights[i]
			}

			height, recheck := stp.rechecked(era, b.nodes[i].Hash, height)

			if !stp.admitTxLocked(era, b.nodes[i].Hash, b.txInpoints[i], height) {
				// No reload follows a dequeue: block assembly runs one to recheck it.
				if recheck {
					stp.txEraRecheckRequested.Store(true)
				}

				continue
			}

			var position uint64
			if b.positions != nil {
				position = b.positions[i]
			}

			if !stp.capAdmitLocked(capMode, capView, b.nodes[i], b.txInpoints[i], position) {
				continue
			}

			b.nodes[kept] = b.nodes[i]
			b.txInpoints[kept] = b.txInpoints[i]

			if b.validatedHeights != nil {
				b.validatedHeights[kept] = b.validatedHeights[i]
			}

			// at utxostore_laneMigration shadow each kept tx keeps its own lane position
			if b.positions != nil {
				b.positions[kept] = b.positions[i]
			}

			kept++
		}

		b.nodes = b.nodes[:kept]
		b.txInpoints = b.txInpoints[:kept]

		if b.validatedHeights != nil {
			b.validatedHeights = b.validatedHeights[:kept]
		}

		if b.positions != nil {
			b.positions = b.positions[:kept]
		}
	}
}

// rechecked returns the height the dequeue admits a transaction validated at height under, and
// whether it asks block assembly to recheck it. A transaction validated below the era that block
// assembly's recheck passed (TxEraVerdicts), or that is in the template already, takes the era's
// lowest height: a late copy still carrying its old height must not drop it, and with it its
// descendants, after the recheck admitted it. One whose recheck failed, or that is held for
// block assembly's probe, keeps its height and is dropped without asking again: the probe is its
// way back. Any other below the era asks for a recheck.
func (stp *SubtreeProcessor) rechecked(era *txEra, hash chainhash.Hash, height uint32) (uint32, bool) {
	if !era.below(height) {
		return height, false
	}

	passed, seen := stp.txEraVerdicts.Lookup(era.lo, hash)

	switch {
	case passed || stp.currentTxMap != nil && stp.currentTxMap.Exists(hash):
		return era.lo, false
	case seen:
		return height, false
	default:
		return height, true
	}
}

// txEraPassed reports whether a transaction validated at height below era passed block assembly's
// recheck under era's rules.
func (stp *SubtreeProcessor) txEraPassed(era *txEra, hash chainhash.Hash, height uint32) bool {
	if !era.below(height) {
		return false
	}

	passed, _ := stp.txEraVerdicts.Lookup(era.lo, hash)

	return passed
}

// TxEraVerdicts returns block assembly's recheck verdicts for the current era.
func (stp *SubtreeProcessor) TxEraVerdicts() *TxEraVerdicts {
	return &stp.txEraVerdicts
}

// TxEraVerdicts remembers, for the era starting at lo, what block assembly's recheck under that
// era's rules found for each transaction: passed, refused, or held (kept out for a fault or for a
// lock or maturity not reached yet, and checked again later by block assembly's probe). Block
// assembly records a refusal only when it holds for the era: one that depends on the height or
// time is held instead. Each reload stamps the verdicts of the transactions it meets below the era
// (NextGen, Mark, Record, Hold), and keeps only those (Prune), so it holds the unmined transactions
// validated below the era, not every one ever rechecked; the dequeue reads them (rechecked), and
// so does the running cap's readmission.
//
// It holds one era at a time, the one the latest reload started (NextGen); a write for another,
// from a probe that outlived an era change, is dropped.
//
// A pass holds for the whole era, wherever it is read: by a reload, by the dequeue for a late copy
// of the transaction, by a block moved back, and by the running cap. It is not checked again after
// a reset or reorg onto a fork in the same era that unmines one of its parents or has a lower
// median time, so a transaction valid on the old tip can enter a template on a tip it is not valid
// on. Block assembly has the same limit for an in-era transaction, which it never rechecks.
type TxEraVerdicts struct {
	mu   sync.Mutex
	lo   uint32
	gen  uint32
	byTx map[chainhash.Hash]txEraVerdict
}

// txEraVerdict is one transaction's verdict, and the stamp of the last reload that met it.
type txEraVerdict struct {
	state txEraState
	gen   uint32
}

// txEraState is what a recheck found for a transaction.
type txEraState uint8

const (
	txEraRefused txEraState = iota
	txEraPassed
	txEraHeld
)

// currentLocked reports whether the verdicts are for the era starting at lo. v.mu is held.
func (v *TxEraVerdicts) currentLocked(lo uint32) bool {
	return v.byTx != nil && v.lo == lo
}

// NextGen starts a reload's stamp for the era starting at lo, and returns it. A reload for another
// era than the verdicts' empties them.
func (v *TxEraVerdicts) NextGen(lo uint32) uint32 {
	v.mu.Lock()
	defer v.mu.Unlock()

	if !v.currentLocked(lo) {
		v.lo, v.gen = lo, 0
		v.byTx = make(map[chainhash.Hash]txEraVerdict)
	}

	v.gen++

	return v.gen
}

// Mark returns whether hash passed its recheck for the era starting at lo, and whether it has a
// verdict that holds for the era (a pass or a refusal); one it has is stamped gen. A held one has
// none: the reload checks it again.
func (v *TxEraVerdicts) Mark(lo, gen uint32, hash chainhash.Hash) (passed, known bool) {
	v.mu.Lock()
	defer v.mu.Unlock()

	if !v.currentLocked(lo) {
		return false, false
	}

	verdict, ok := v.byTx[hash]
	if !ok || verdict.state == txEraHeld {
		return false, false
	}

	verdict.gen = gen
	v.byTx[hash] = verdict

	return verdict.state == txEraPassed, true
}

// Record remembers hash's verdict for the era starting at lo, stamped gen.
func (v *TxEraVerdicts) Record(lo, gen uint32, hash chainhash.Hash, passed bool) {
	state := txEraRefused
	if passed {
		state = txEraPassed
	}

	v.set(lo, gen, hash, state)
}

// Hold remembers that hash is kept out until checked again, for the era starting at lo, stamped
// gen.
func (v *TxEraVerdicts) Hold(lo, gen uint32, hash chainhash.Hash) {
	v.set(lo, gen, hash, txEraHeld)
}

func (v *TxEraVerdicts) set(lo, gen uint32, hash chainhash.Hash, state txEraState) {
	v.mu.Lock()
	defer v.mu.Unlock()

	if v.currentLocked(lo) {
		v.byTx[hash] = txEraVerdict{state: state, gen: gen}
	}
}

// Resolve records the verdict a later check found for hash, held for the era starting at lo, and
// reports whether it did. It is stamped as the latest reload, so a reload that ends meanwhile keeps
// it. A hash no longer held (a reload since met it, or forgot it) is left as it is.
func (v *TxEraVerdicts) Resolve(lo uint32, hash chainhash.Hash, passed bool) bool {
	v.mu.Lock()
	defer v.mu.Unlock()

	if !v.currentLocked(lo) {
		return false
	}

	if verdict, ok := v.byTx[hash]; !ok || verdict.state != txEraHeld {
		return false
	}

	state := txEraRefused
	if passed {
		state = txEraPassed
	}

	v.byTx[hash] = txEraVerdict{state: state, gen: v.gen}

	return true
}

// Lookup returns whether hash passed its recheck for the era starting at lo, and whether it has
// a verdict at all, a held one included.
func (v *TxEraVerdicts) Lookup(lo uint32, hash chainhash.Hash) (passed, seen bool) {
	v.mu.Lock()
	defer v.mu.Unlock()

	if !v.currentLocked(lo) {
		return false, false
	}

	verdict, seen := v.byTx[hash]

	return verdict.state == txEraPassed, seen
}

// Prune forgets every verdict of the era starting at lo not stamped gen. The ones kept move to a
// new map, so the memory of verdicts forgotten (a mempool drained since the activation) is
// returned. A prune for another era than the verdicts' does nothing.
func (v *TxEraVerdicts) Prune(lo, gen uint32) {
	v.mu.Lock()
	defer v.mu.Unlock()

	if !v.currentLocked(lo) {
		return
	}

	kept := 0

	for _, verdict := range v.byTx {
		if verdict.gen == gen {
			kept++
		}
	}

	byTx := make(map[chainhash.Hash]txEraVerdict, kept)

	for hash, verdict := range v.byTx {
		if verdict.gen == gen {
			byTx[hash] = verdict
		}
	}

	v.byTx = byTx
}

// Len returns how many verdicts are remembered.
func (v *TxEraVerdicts) Len() int {
	v.mu.Lock()
	defer v.mu.Unlock()

	return len(v.byTx)
}

// allInTxEra reports whether every height is untagged (0) or under the next block's rules, so
// admitTxLocked would admit each one while nothing is kept out. It lets the common batch skip
// the per-transaction pass.
func allInTxEra(era *txEra, heights []uint32) bool {
	for _, h := range heights {
		if era.excludes(h) {
			return false
		}
	}

	return true
}

// FilterUnminedTxEra returns the reloaded transactions admitTxLocked accepts, in the order
// given. validatedHeights holds, per transaction, the height it was validated at (0 when
// unknown); block assembly derives it (see BlockAssembler.reloadValidatedHeights).
func (stp *SubtreeProcessor) FilterUnminedTxEra(txs []*utxostore.UnminedTransaction, validatedHeights []uint32) []*utxostore.UnminedTransaction {
	era := stp.txEra.Load()
	if era == nil && stp.droppedCount.Load() == 0 {
		return txs
	}

	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	var kept []*utxostore.UnminedTransaction

	for i, tx := range txs {
		var height uint32
		if i < len(validatedHeights) {
			height = validatedHeights[i]
		}

		admitted := stp.admitTxLocked(era, tx.Node.Hash, tx.TxInpoints, height)

		switch {
		case admitted && kept != nil:
			kept = append(kept, tx)
		case !admitted && kept == nil:
			kept = make([]*utxostore.UnminedTransaction, i, len(txs))
			copy(kept, txs[:i])
		}
	}

	if kept == nil {
		return txs
	}

	return kept
}

// RestartDroppedTxs starts a reload's own record of dropped transactions. A reload
// re-derives every drop from the UTXO store, which no longer lists a dropped parent a block
// has mined since, so its records replace the old ones. The returned finish keeps the new
// records when the reload succeeded and puts the old ones back when it did not, so a
// failed reload cannot let a queued child of a dropped parent in. The processor does not
// dequeue while a reset reloads. It takes the dequeue's recheck request the same way
// (TakeTxEraRecheckRequested): the reload meets the transactions it was for, and a failed reload
// puts it back.
func (stp *SubtreeProcessor) RestartDroppedTxs() (finish func(reloaded bool)) {
	// The reload rechecks every transaction a dequeue asked for, so it takes the request now,
	// before its scan; one raised once the processor dequeues again stays for block assembly.
	requested := stp.txEraRecheckRequested.Swap(false)

	stp.droppedMu.Lock()
	prev := stp.droppedTxs
	stp.droppedTxs = nil
	stp.droppedCount.Store(0)

	// The running cap's drops too: the reload skips every capped record and records it again
	// (RecordReloadCap).
	prevCap := stp.capDropped
	stp.capDropped = nil
	stp.capDroppedCount.Store(0)
	prometheusRunningCapDroppedSet.Set(0)
	stp.capPendingLock = 0
	stp.capReadmitFrom = nil
	stp.capUnlockPending = nil
	stp.droppedMu.Unlock()

	return func(reloaded bool) {
		if reloaded {
			return
		}

		if requested {
			stp.txEraRecheckRequested.Store(true)
		}

		stp.droppedMu.Lock()
		defer stp.droppedMu.Unlock()

		for hash, d := range prevCap {
			stp.recordCapDropLocked(hash, d)
		}

		// Not through recordDroppedLocked: these drops were counted when they happened.
		if stp.droppedTxs == nil {
			stp.droppedTxs = make(map[chainhash.Hash]struct{}, len(prev))
		}

		for hash := range prev {
			if _, ok := stp.droppedTxs[hash]; !ok {
				stp.droppedTxs[hash] = struct{}{}
				stp.droppedCount.Add(1)
			}
		}
	}
}

// forgetMinedDroppedTxs forgets the dropped transactions a block mines. They are confirmed,
// so their descendants are validated against them under the next block's rules and must
// not stay out for the drop. A block made only of this node's own subtrees has no map, and
// mines nothing that was dropped: a dropped transaction never entered them.
//
// It returns the drops it forgot, for a move that fails afterwards to put back
// (restoreForgottenDroppedTxs): the block is then not applied.
func (stp *SubtreeProcessor) forgetMinedDroppedTxs(mined *SortedHashSet) []chainhash.Hash {
	if mined == nil || stp.droppedCount.Load() == 0 {
		return nil
	}

	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	var forgotten []chainhash.Hash

	for hash := range stp.droppedTxs {
		if mined.Exists(hash) {
			delete(stp.droppedTxs, hash)
			stp.droppedCount.Add(-1)

			forgotten = append(forgotten, hash)
		}
	}

	return forgotten
}

// restoreForgottenDroppedTxs puts back the drops a failed move forgot. Not through
// recordDroppedLocked: these drops were counted when they happened.
func (stp *SubtreeProcessor) restoreForgottenDroppedTxs(forgotten []chainhash.Hash) {
	if len(forgotten) == 0 {
		return
	}

	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	if stp.droppedTxs == nil {
		stp.droppedTxs = make(map[chainhash.Hash]struct{}, len(forgotten))
	}

	for _, hash := range forgotten {
		if _, ok := stp.droppedTxs[hash]; !ok {
			stp.droppedTxs[hash] = struct{}{}
			stp.droppedCount.Add(1)
		}
	}
}

// keepPreviousNodeFunc returns the check a moveBack applies to the template it rebuilds around
// the moved-back block: a node one of whose parents was kept out is kept out too, recorded so
// its own descendants follow, and taken out of the tx map. Only a drop from the moved-back
// block can orphan a template node, since every earlier drop already kept its descendants out
// on admission, so the check runs only when droppedFromBlock is set.
func (stp *SubtreeProcessor) keepPreviousNodeFunc(droppedFromBlock bool) func(hash chainhash.Hash) bool {
	if !droppedFromBlock {
		return func(chainhash.Hash) bool { return true }
	}

	return func(hash chainhash.Hash) bool {
		inpoints, ok := stp.currentTxMap.Get(hash)
		if !ok || inpoints == nil {
			return true
		}

		stp.droppedMu.Lock()
		defer stp.droppedMu.Unlock()

		for _, parent := range inpoints.ParentTxHashes {
			if _, dropped := stp.droppedTxs[parent]; dropped {
				stp.recordDroppedLocked(hash)
				stp.currentTxMap.Delete(hash)

				return false
			}
		}

		return true
	}
}

// dropStrandedHeld keeps out of the template the held-back transactions whose parent the move-back
// did not emit: recorded as dropped, so their descendants follow, and taken out of the tx map.
func (stp *SubtreeProcessor) dropStrandedHeld(block *model.Block, hashes []chainhash.Hash) {
	if len(hashes) == 0 {
		return
	}

	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	for _, hash := range hashes {
		stp.recordDroppedLocked(hash)
		stp.currentTxMap.Delete(hash)
	}

	stp.strandedHeld = append(stp.strandedHeld, hashes...)

	stp.logger.Warnf("[moveBackBlock:BulkBuild][%s] dropped %d held-back transactions whose parent is not in the template", block.String(), len(hashes))
}

func (stp *SubtreeProcessor) clearStrandedHeld() {
	stp.droppedMu.Lock()
	stp.strandedHeld = nil
	stp.droppedMu.Unlock()
}

// strandedHeldHashes returns a copy of the held-back transactions this reorg's move-back dropped.
func (stp *SubtreeProcessor) strandedHeldHashes() []chainhash.Hash {
	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	return append([]chainhash.Hash(nil), stp.strandedHeld...)
}

// strandedHeldNotMined returns the held-back transactions dropped by the reorg's move-backs that no
// moveForward block mined, so the reorg marks them not on the longest chain like the rest of the
// moved-back transactions it keeps out of the template.
func (stp *SubtreeProcessor) strandedHeldNotMined(movedBack map[chainhash.Hash]bool) []chainhash.Hash {
	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	var out []chainhash.Hash

	for _, hash := range stp.strandedHeld {
		if minedForward, ok := movedBack[hash]; ok && !minedForward {
			out = append(out, hash)
		}
	}

	return out
}

// TakeTxEraRecheckRequested reports, and clears, whether the dequeue kept a transaction out
// because it was validated under an earlier era's rules since the last call. No reload follows a
// dequeue, so block assembly answers with one, which rechecks it under the next block's rules.
func (stp *SubtreeProcessor) TakeTxEraRecheckRequested() bool {
	return stp.txEraRecheckRequested.CompareAndSwap(true, false)
}
