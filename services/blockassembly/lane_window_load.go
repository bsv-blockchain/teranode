package blockassembly

import (
	"context"
	"fmt"
	"maps"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
)

// The unmined reload from the lane window, at utxostore_laneMigration rows and lanes (lanes Phase 2
// Step 7; the lanes design, "Job two: block assembly's restart"). At lanes the read-only input check
// (CheckInputValidation) lists from the same load, with reloadCap.dryRun set.
//
// At rows the reload no longer walks the unmined_since index. It reads the window instead: every
// record written since the cap, bounded as the restart dry run bounds it (lane_restart.go), and
// judges each one by its own lane position against the rows of the reload target's chain, the target
// being block assembly's current block. A record a row of that chain takes is mined and is not
// loaded; one whose unmined_since is still set goes to the reload's repair, as a record whose block
// IDs say mined does today. A record that reads unmined is loaded, and the running cap
// (running_cap.go), which acts at rows and lanes, then skips, locked, one below its lane's cap grant
// and one whose carried parent position is such a record. At lanes a record a row takes that reads
// locked is unlocked (minedLocked). A record outside the window (on Aerospike, last updated before
// its start; on utxoset, one whose body is no longer on disk) is not read, so the
// reload neither loads, locks nor unlocks it (bsv-blockchain/teranode#2593). A conflict loser and a coinbase no row takes are not loaded. The window
// is read through the reload's existing seam, as an UnminedTxIterator, so the sort, the parent check,
// the unlock and the conflict handling are today's.
//
// Before it reads, the reload waits, bounded by laneRestartViewWait, for the lane index to hold the
// target and the rows of every block of the chain from laneRowsFrom to the target. A target the index
// folded into floors its chain does not hold, below the floor anchor, fails at once, since no wait
// gives those rows back (laneReloadBelowAnchorError). So does a target that is no longer on the best
// chain, which the index follows after a restart, while the index gives no complete view of
// its chain (laneReloadOffBestChainError); a failed or unanswered question whether it is does not end
// the wait. Each record is judged by one lookup of its lane position: where the store asked whether
// to read its parents, the answer it read them by is carried on the record
// (utxo.LaneWindowRecord.Answer) and judged. A lookup, the parent check's included, that needs a spilled row not
// in the overflow cache waits for its read, bounded (lane.ChainView.LookupWait), so an empty cache
// after a restart is read back. A record it still cannot judge (no lane position, a row the index
// cannot read back, or a record to load that came without its parents) fails the reload, as do a
// store that cannot read the window and a cap that cannot be read, which leaves the window nowhere
// to start. A record with more parents than the store carries positions for
// cannot be judged by the rows, so the running cap skips and locks it (laneWindowLoad.parentsNotCarried). A failed reload is retried as today: a reset's reload by
// its retry, a start's by the start failing, except a start whose target is not worth waiting for
// (laneReloadNeedsNewTarget), which leaves the load to a reset onto the current tip
// (BlockAssembler.loadUnminedAtStart).

// laneReloadIndexView is the lane index's view of the target's chain, nil while the index does not
// hold the target. A variable so a test can give its own index.
var laneReloadIndexView = func(targetHeight uint32, ids map[uint32]bool) *lane.ChainView {
	s := lanereader.Current().Snapshot()
	if s == nil || s.TipHeight() < targetHeight || !laneIndexHoldsTarget(s, targetHeight, ids) {
		return nil
	}

	return s.ViewOfIDs(ids)
}

// laneReloadTargetFolded reports, while laneReloadIndexView gives no view of the reload target's
// chain, whether it never will: the target is at or below the index's floor anchor, so its block is
// below what the index loaded, forgotten, or on a fork the index dropped. It returns the anchor's
// height. It reads its own snapshot, which a rebuild may have given the target since that view.
var laneReloadTargetFolded = func(targetHeight uint32, ids map[uint32]bool) (uint32, bool) {
	s := lanereader.Current().Snapshot()
	if s == nil || s.AnchorHeight() == 0 || targetHeight > s.AnchorHeight() || laneIndexHoldsTarget(s, targetHeight, ids) {
		return 0, false
	}

	return s.AnchorHeight(), true
}

// laneWindowJudge judges window records against the target's chain: the restart dry run's judge at
// shadow and the reload's at rows.
type laneWindowJudge struct {
	view *lane.ChainView
	// caps holds each lane's cap grant; a lane missing from it caps nothing.
	caps map[uint8]lane.CapGrant
	// lookup answers a position on view; nil is view.Lookup, which never waits. The reload's waits
	// for a spilled row the lookup queued (lane.ChainView.LookupWait), so an empty overflow cache
	// after a restart is read back rather than taken as final.
	lookup func(pos uint64) lane.Answer
}

// answer is view's answer for pos, through lookup when set.
func (j laneWindowJudge) answer(pos uint64) lane.Answer {
	if j.lookup != nil {
		return j.lookup(pos)
	}

	return j.view.Lookup(pos)
}

// capped reports whether pos is below its lane's cap grant. A lane with no readable grant caps
// nothing.
func (j laneWindowJudge) capped(pos uint64) bool {
	g, ok := j.caps[lane.Lane(pos)]

	return ok && g.Below(pos)
}

// verdict judges a master record that has an identity row: one of the laneRec outcomes but
// laneRecNotMaster, laneRecMissing, laneRecCreating, laneRecAfterReload and laneRecCappedParent. A
// record the store asked wants about is judged by the answer wants gave, the one its parents were
// read or left by.
func (j laneWindowJudge) verdict(rec *utxo.LaneWindowRecord) string {
	switch {
	case !lane.Valid(rec.LanePosition):
		return laneRecNoPosition
	case rec.Conflicting:
		return laneRecConflicting
	}

	a := rec.Answer
	if !rec.Asked {
		a = j.answer(rec.LanePosition)
	}

	switch {
	case a.Via == lane.ViaUnread:
		return laneRecNotLoaded
	case a.Mined && a.Via == lane.ViaFloor:
		return laneRecMinedFloor
	case a.Mined:
		return laneRecMinedRow
	case rec.Coinbase:
		return laneRecCoinbase
	case j.capped(rec.LanePosition):
		return laneRecCapped
	}

	return laneRecKeep
}

// wants reports whether a record at pos may be loaded, so the store reads its parents: it reads
// unmined on the target's chain. A capped record is wanted too and goes to the cap, with its
// parents if the store could read them. It returns the answer it decided by, for verdict.
func (j laneWindowJudge) wants(pos uint64) (bool, lane.Answer) {
	if !lane.Valid(pos) {
		return false, lane.Answer{}
	}

	a := j.answer(pos)

	return a.Via != lane.ViaUnread && !a.Mined, a
}

// parentOverCap reports whether a parent position a record carries is below its lane's cap grant
// and reads unmined on the target's chain. unread is set when the index cannot judge such a
// below-grant position and no parent has yet been found over the cap; a position at or above its
// grant is never looked up.
func (j laneWindowJudge) parentOverCap(parents []uint64) (over, unread bool) {
	for _, pos := range parents {
		if !lane.Valid(pos) || !j.capped(pos) {
			continue
		}

		a := j.answer(pos)

		switch {
		case a.Via == lane.ViaUnread:
			unread = true
		case !a.Mined:
			return true, false
		}
	}

	return false, unread
}

// parentPositionsMissing reports whether a record read whole lacks a valid lane position for one of
// its parents. Missing lane data is a fault: a parent without a position is never read as mined.
func parentPositionsMissing(rec *utxo.LaneWindowRecord) bool {
	if rec.Tx == nil || rec.Tx.TxInpoints == nil || rec.Tx.Skip {
		return false
	}

	if len(rec.ParentLanePositions) != len(rec.Tx.TxInpoints.ParentTxHashes) {
		return true
	}

	for _, pos := range rec.ParentLanePositions {
		if !lane.Valid(pos) {
			return true
		}
	}

	return false
}

// laneCapGrants is c's cap grants by lane, empty for no cap.
func laneCapGrants(c *lane.Cap) map[uint8]lane.CapGrant {
	caps := map[uint8]lane.CapGrant{}

	if c != nil {
		for _, g := range c.Grants {
			caps[g.Lane] = g
		}
	}

	return caps
}

// laneRecParentsNotCarried: the reload's own outcome, never the dry run's, for a record whose parents
// are more than the store carries positions for (laneWindowLoad.parentsNotCarried).
const laneRecParentsNotCarried = "parents_not_carried"

// laneWindowLoad is the reload's UnminedTxIterator at rows and lanes: the window read, judged.
type laneWindowLoad struct {
	judge  laneWindowJudge
	window utxo.LaneWindow
	// repairsUnminedSince: a record the rows call mined that still has unmined_since set goes to the
	// reload's repair. Not at lanes, where no mined write runs and unmined_since does not say what is
	// mined.
	repairsUnminedSince bool
	// capActs is reloadCap.acts: the cap skips and locks what is over it, and does not only count it.
	capActs bool
	// parentsByRows: the reload's parent check judges each parent by the position the record carries
	// for it (parentRows), at lanes with blockassembly_onRestartValidateParentChain on. Off for the
	// input check, which runs no parent check.
	parentsByRows bool
	// rc is the reload's cap, given minedLocked once the read ends.
	rc *reloadCap
	// minedLocked holds, at lanes where the cap acts, the records the rows call mined that were read
	// locked. No block unlocks a record at lanes, so the cap's lock of one mined since (a crash after
	// block assembly's move onto that block, before its queued unlock) is undone here, for a record
	// the window reads.
	minedLocked []chainhash.Hash
	handedOver  bool

	// poolable is the copy of BlockAssembler.skippedForkPoolable the load took when it opened, and
	// seen the ones of it the window read returned. The others are read by hash after the window
	// (utxo.LaneWindow.Only). Only the read's goroutine touches seen.
	poolable map[chainhash.Hash]struct{}
	seen     map[chainhash.Hash]struct{}
	// onLoaded is called once, when the read has ended without an error.
	onLoaded func()

	batches chan []*utxo.UnminedTransaction
	cancel  context.CancelFunc
	done    chan struct{}

	// Set by the read's goroutine before done closes.
	err    error
	stats  utxo.LaneWindowStats
	counts map[string]uint64
	// passed holds the transactions judgeBatch has passed on. Only the read's goroutine uses it.
	passed map[chainhash.Hash]struct{}

	closeOnce sync.Once
}

var _ utxo.UnminedTxIterator = (*laneWindowLoad)(nil)

// openLaneWindowLoad starts the window read for a reload, or the input check, against block
// assembly's current block with the running cap rc, ids being the target's chain. It waits, bounded,
// for the lane index to hold the target and every cap block's rows, and fails when it does not.
func (b *BlockAssembler) openLaneWindowLoad(ctx context.Context, rc *reloadCap, ids map[uint32]bool, skipMissingExternal bool) (*laneWindowLoad, error) {
	reader, ok := utxo.As[utxo.LaneWindowReader](b.utxoStore)
	if !ok {
		return nil, errors.NewProcessingError("[loadUnminedTransactions] utxostore_laneMigration=%s reloads from the lane window, which this UTXO store cannot read", b.settings.UtxoStore.LaneMigration)
	}

	if rc == nil {
		return nil, errors.NewProcessingError("[loadUnminedTransactions] no reload target to read the lane window for")
	}

	// A target within the cap caps nothing, and its window is every record. FromHeight stays 0: a
	// record created below the cap's scan height at a position its cap grant does not cap can still be
	// waiting, and it is in tx_body_carry only once its partition is about to drop.
	window := utxo.LaneWindow{SkipMissingExternal: skipMissingExternal}
	fromHeight := uint32(0)

	if rc.laneCap != nil {
		window.From = laneWindowStart(rc.laneCap)
		fromHeight = min(rc.laneCap.Height, rc.laneCap.ScanHeight)
	}

	view, err := b.waitLaneWindowView(ctx, rc.height, rc.hash, ids, fromHeight, !rc.dryRun)
	if err != nil {
		return nil, err
	}

	readCtx, cancel := context.WithCancel(ctx)
	stopsMinedWrites := b.settings.UtxoStore.LaneMigration.StopsMinedWrites()

	lookup := func(pos uint64) lane.Answer {
		return b.laneLookupWait(readCtx, view, pos)
	}
	if rc.dryRun {
		// the input check runs beside the main loop, so its waits do not beat
		lookup = func(pos uint64) lane.Answer {
			return view.LookupWait(readCtx, pos)
		}
	}

	l := &laneWindowLoad{
		judge:               laneWindowJudge{view: view, caps: laneCapGrants(rc.laneCap), lookup: lookup},
		repairsUnminedSince: !stopsMinedWrites,
		capActs:             rc.acts,
		parentsByRows:       !rc.dryRun && stopsMinedWrites && b.settings.BlockAssembly.OnRestartValidateParentChain,
		cancel:              cancel,
		rc:                  rc,
		batches:             make(chan []*utxo.UnminedTransaction, 4),
		done:                make(chan struct{}),
		counts:              map[string]uint64{},
		passed:              map[chainhash.Hash]struct{}{},
	}

	window.Wants = l.judge.wants
	l.window = window

	// The set is read here, while the loop that owns it waits for the load. A load that does not
	// finish leaves nothing for clearSkippedForkReload. The input check runs beside that loop and
	// loads no pool, so it neither reads the set nor marks it loaded.
	if !rc.dryRun {
		b.skippedForkPoolableLoaded.Store(nil)

		l.poolable = maps.Clone(b.skippedForkPoolable)
		l.seen = make(map[chainhash.Hash]struct{}, len(l.poolable))
		l.onLoaded = func() {
			if len(l.poolable) > 0 {
				b.skippedForkPoolableLoaded.Store(&l.poolable)
			}
		}
	}

	b.logger.Infof("[loadUnminedTransactions] reading the lane window from %s (height %d) for target at %d", window.From.UTC().Format(time.RFC3339Nano), window.FromHeight, rc.height)

	go func() {
		defer close(l.done)
		defer close(l.batches)

		judge := func(batch []utxo.LaneWindowRecord) error {
			out, err := l.judgeBatch(batch)
			if err != nil {
				return err
			}

			if len(out) == 0 {
				return nil
			}

			select {
			case l.batches <- out:
				return nil
			case <-readCtx.Done():
				return readCtx.Err()
			}
		}

		l.stats, l.err = reader.ReadLaneWindow(readCtx, window, judge)

		// The window may not hold every record a skipped fork block's transactions are in (on Aerospike,
		// one last updated before its start), so those it did not return are read by hash. On utxoset
		// the window reads every body still on disk, so this reads only what it did not return.
		if unseen := l.unseenPoolable(); l.err == nil && len(unseen) > 0 {
			b.logger.Infof("[loadUnminedTransactions] the lane window did not return %d transactions of skipped fork blocks, reading them by hash", len(unseen))

			var only utxo.LaneWindowStats

			only, l.err = reader.ReadLaneWindow(readCtx, utxo.LaneWindow{Only: unseen, Wants: window.Wants, SkipMissingExternal: window.SkipMissingExternal}, judge)

			l.stats.Records += only.Records
			l.stats.Bytes += only.Bytes
			l.stats.External += only.External
			l.stats.ExternalRead += only.ExternalRead
			l.stats.Duration += only.Duration
		}

		if l.err == nil {
			b.logger.Infof("[loadUnminedTransactions] read the lane window: %d records, %d bytes, in %s (%d external, %d of them read); by outcome %v",
				l.stats.Records, l.stats.Bytes, l.stats.Duration, l.stats.External, l.stats.ExternalRead, l.counts)
		}
	}()

	return l, nil
}

// unseenPoolable is the transactions of the poolable set no record of the window read has named.
func (l *laneWindowLoad) unseenPoolable() []chainhash.Hash {
	var unseen []chainhash.Hash

	for hash := range l.poolable {
		if _, ok := l.seen[hash]; !ok {
			unseen = append(unseen, hash)
		}
	}

	return unseen
}

// judgeBatch judges one batch of the window read into what the reload loads. It skips a transaction it
// already passed on: the store can return one twice, and the batch load would put both in a subtree.
func (l *laneWindowLoad) judgeBatch(batch []utxo.LaneWindowRecord) ([]*utxo.UnminedTransaction, error) {
	out := make([]*utxo.UnminedTransaction, 0, len(batch))

	for i := range batch {
		rec := &batch[i]

		// A pagination record carries its master's txid but not its transaction, so it does not count.
		if _, ok := l.poolable[rec.Hash]; ok && !rec.NotMaster {
			l.seen[rec.Hash] = struct{}{}
		}

		if _, repeat := l.passed[rec.Hash]; repeat {
			continue
		}

		held := len(out)

		var outcome string

		switch {
		case rec.NotMaster:
			outcome = laneRecNotMaster
		case rec.Missing:
			// utxoset's tx_body row with no tx_ident row: the unmined scan, which reads tx_ident, does
			// not load it either
			outcome = laneRecMissing
		case rec.Tx == nil:
			return nil, errors.NewProcessingError("[loadUnminedTransactions] the lane window returned %s without the record the reload loads, so the reload cannot judge it", rec.Hash.String())
		case rec.Creating:
			// mid create-first, so left out until recovery finalizes it, as the unmined scan does
			outcome = laneRecCreating
		default:
			outcome = l.judge.verdict(rec)
		}

		switch outcome {
		case laneRecNoPosition:
			lane.CountStrictRefusal(laneService, lane.StrictStoreRead, lane.StrictReasonOwnMissing, 1)

			return nil, errors.NewProcessingError("[loadUnminedTransactions] the lane window's record %s has no valid lane position, so the reload cannot judge it", rec.Hash.String())
		case laneRecNotLoaded:
			return nil, errors.NewProcessingError("[loadUnminedTransactions] the lane index cannot read a row that may take the lane window's record %s at position %d", rec.Hash.String(), rec.LanePosition)
		case laneRecMinedRow, laneRecMinedFloor:
			// mined on the target's chain: passed on only at rows, for the repair of its unmined_since.
			// At lanes one that reads locked is unlocked instead, where the cap acts.
			if rec.Tx.UnminedSince > 0 && l.repairsUnminedSince {
				rec.Tx.Mined = true
				out = append(out, rec.Tx)
			}

			if rec.Tx.Locked && l.capActs && !l.repairsUnminedSince {
				l.minedLocked = append(l.minedLocked, rec.Hash)
			}
		case laneRecCapped:
			if l.capActs {
				// The cap skips and locks it without its parents, so a record whose parents could not
				// be read (a Skip record) goes to the cap too, rather than being dropped unlocked.
				rec.Tx.Skip = false
				out = append(out, rec.Tx)

				break
			}

			// Where the cap only counts, a capped record loads as one below the cap does: a Skip record
			// stays one, and the reload's parent check needs its parents' positions.
			fallthrough
		case laneRecKeep:
			if !rec.Tx.Skip && rec.Tx.TxInpoints == nil {
				return nil, errors.NewProcessingError("[loadUnminedTransactions] the lane window's record %s came without its parents, so the reload cannot load it", rec.Hash.String())
			}

			if rec.ParentsNotCarried && !rec.Tx.Skip {
				var err error
				if outcome, err = l.parentsNotCarried(rec); err != nil {
					return nil, err
				}

				out = append(out, rec.Tx)

				break
			}

			if parentPositionsMissing(rec) {
				lane.CountStrictRefusal(laneService, lane.StrictStoreRead, lane.StrictReasonParentMissing, 1)

				return nil, errors.NewProcessingError("[loadUnminedTransactions] the lane window's record %s carries %d lane positions for its %d parents, so the reload cannot judge them", rec.Hash.String(), len(rec.ParentLanePositions), len(rec.Tx.TxInpoints.ParentTxHashes))
			}

			over, unread := l.judge.parentOverCap(rec.ParentLanePositions)
			if unread {
				return nil, errors.NewProcessingError("[loadUnminedTransactions] the lane index cannot read a row that may take a parent of the lane window's record %s", rec.Hash.String())
			}

			if over && outcome == laneRecKeep {
				outcome = laneRecCappedParent
				// Where the cap acts it skips and locks it, so a Skip record goes to the cap too, as in
				// laneRecCapped.
				if l.capActs {
					rec.Tx.Skip = false
				}
			}

			rec.Tx.ParentOverCap = over
			rec.Tx.ParentLanePositions = rec.ParentLanePositions
			out = append(out, rec.Tx)
		}

		if len(out) > held {
			l.passed[rec.Hash] = struct{}{}
		}

		l.counts[outcome]++
	}

	return out, nil
}

// parentsNotCarried routes a record the reload would load whose parents are more than the store carries
// positions for (utxo.LaneWindowRecord.ParentsNotCarried), so nothing can judge them by the rows.
// Where the cap acts it cannot tell whether a parent is over the cap, so it skips and locks the record
// as one spending a record over it. Where the parent check judges parents by the rows, it leaves the
// record out as a Skip record, its children with it, as one whose parents cannot be read; a load that
// keeps the children of what it leaves out fails instead, as the store's read fails for such a record.
// Elsewhere nothing reads the positions, and it loads. The window reload runs at rows and lanes, where
// lane input is strict and the cap always acts, so only the first route runs there today.
func (l *laneWindowLoad) parentsNotCarried(rec *utxo.LaneWindowRecord) (string, error) {
	switch {
	case l.capActs:
		rec.Tx.ParentOverCap = true
	case !l.parentsByRows:
	case !l.window.SkipMissingExternal:
		lane.CountStrictRefusal(laneService, lane.StrictStoreRead, lane.StrictReasonParentMissing, 1)

		return "", errors.NewProcessingError("[loadUnminedTransactions] the lane window's record %s carries no lane positions for its %d parents, more than a record carries, and the load keeps the children of what it leaves out", rec.Hash.String(), len(rec.Tx.TxInpoints.ParentTxHashes))
	default:
		rec.Tx.Skip = true
	}

	return laneRecParentsNotCarried, nil
}

// parentRows is the view the reload's parent check judges parents by: the target's chain at lanes,
// where neither unmined_since nor block IDs on a parent's record say whether it is mined; nil
// otherwise, for the check's own reading of those fields.
func (l *laneWindowLoad) parentRows() *lane.ChainView {
	if l.repairsUnminedSince {
		return nil
	}

	return l.judge.view
}

// Next returns the next batch the reload loads, nil once the read has ended, or the read's error.
func (l *laneWindowLoad) Next(ctx context.Context) ([]*utxo.UnminedTransaction, error) {
	select {
	case batch, ok := <-l.batches:
		if ok {
			return batch, nil
		}
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	<-l.done

	if l.err != nil {
		return nil, errors.NewProcessingError("[loadUnminedTransactions] reading the lane window from %s (height %d)", l.window.From.UTC().Format(time.RFC3339Nano), l.window.FromHeight, l.err)
	}

	if !l.handedOver {
		l.handedOver = true
		l.rc.minedLocked = append(l.rc.minedLocked, l.minedLocked...)

		if l.onLoaded != nil {
			l.onLoaded()
		}
	}

	return nil, nil
}

// Err returns the read's error once it has ended.
func (l *laneWindowLoad) Err() error {
	select {
	case <-l.done:
		return l.err
	default:
		return nil
	}
}

// Close stops the read and waits for it to end.
func (l *laneWindowLoad) Close() error {
	l.closeOnce.Do(func() {
		l.cancel()

		for range l.batches { //nolint:revive // drain so the read is not left blocked on a send
		}

		<-l.done
	})

	return nil
}

// laneRowsFrom is the lowest block whose rows the reload needs on v's chain: fromHeight, or the lane
// depth below the target when that is lower, since the window holds records mined that deep and one
// whose block has no rows reads as waiting. It stops above the floor anchor when the floors hold on
// the chain, because they answer for the blocks they folded and an index built from stored floors
// never loads most of those, but it is never above the target. A block folded before its rows came is
// the exception: waitLaneWindowView waits for it at any depth.
func laneRowsFrom(v *lane.ChainView, fromHeight, targetHeight, depth uint32) uint32 {
	low := min(fromHeight, targetHeight-min(targetHeight, depth))
	if v.FloorValid() {
		low = max(low, v.Snapshot().AnchorHeight()+1)
	}

	return min(low, targetHeight)
}

// waitLaneWindowView waits, bounded by laneRestartViewWait, for the lane index to hold the target at
// targetHeight on the chain ids and the rows of every block of that chain from laneRowsFrom to the
// target and of any older one whose mined step has not finished, and returns its view of the chain.
// It fails at once when waiting is not expected to help (laneReloadNeedsNewTarget): the index folded
// its chain below the floor anchor, or the target at targetHash is not on the best chain. Each look at
// the index that gives no complete view asks the blockchain service whether the target is on the best
// chain, for at most laneReloadChainCheckWait; only an answer that it is not ends the wait. A complete
// view is used as it is, with no question asked.
// beat says whether the wait beats the heartbeat: the reload's does, the input check's does not.
func (b *BlockAssembler) waitLaneWindowView(ctx context.Context, targetHeight uint32, targetHash chainhash.Hash, ids map[uint32]bool, fromHeight uint32, beat bool) (*lane.ChainView, error) {
	deadline := time.Now().Add(laneRestartViewWait)

	var (
		blocks, withoutRows uint64
		rowsFrom            uint32
	)

	// chainCheckErr is the error of the last question whether the target is on the best chain, while
	// the questions fail; it is logged when the first one fails, when one is answered, and when the wait ends.
	var chainCheckErr error

	for {
		// a reset's reload holds block assembly, and this wait can be long
		if beat {
			b.heartbeat.BeatIfStarted()
		}

		if view := laneReloadIndexView(targetHeight, ids); view != nil {
			rowsFrom = laneRowsFrom(view, fromHeight, targetHeight, b.settings.LaneDepth())

			var folded uint64

			blocks, withoutRows, folded = laneCapCoverage(view, ids, rowsFrom, targetHeight)

			pending := view.RowsPendingBelow(rowsFrom)
			if withoutRows += pending; withoutRows == 0 {
				return view, nil
			}

			blocks += pending

			// Folded on a chain the floors do not hold: the index will never give those blocks' rows
			// back, so waiting cannot help.
			if folded > 0 {
				return nil, laneReloadBelowAnchorError(targetHeight, view.Snapshot().AnchorHeight(), fmt.Sprintf("%d of the %d blocks it needs are folded into floors its chain does not hold", folded, blocks))
			}
		} else if anchor, gone := laneReloadTargetFolded(targetHeight, ids); gone {
			return nil, laneReloadBelowAnchorError(targetHeight, anchor, "the index does not hold the target block and never will")
		}

		// The index gave no usable view. After a restart it follows the best chain, so it is not expected
		// to take in a target off that chain. A question that fails or times out is not an answer: the
		// wait goes on as if it had not been asked.
		if remaining := time.Until(deadline); remaining > 0 {
			onChain, err := b.askTargetOnBestChain(ctx, targetHash, min(remaining, laneReloadChainCheckWait))
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}

			switch {
			case err != nil:
				if chainCheckErr == nil {
					b.logger.Warnf("[loadUnminedTransactions] cannot tell whether the reload target at %d %s is on the best chain, so the reload goes on waiting for the lane index: %v", targetHeight, targetHash.String(), err)
				}

				chainCheckErr = err
			case !onChain:
				return nil, laneReloadOffBestChainError(targetHeight, targetHash)
			case chainCheckErr != nil:
				b.logger.Infof("[loadUnminedTransactions] the reload target at %d %s is on the best chain, now that the question is answered", targetHeight, targetHash.String())

				chainCheckErr = nil
			}
		}

		if time.Now().After(deadline) {
			if chainCheckErr != nil {
				b.logger.Warnf("[loadUnminedTransactions] the wait for the lane index ends with the question whether the reload target at %d %s is on the best chain still failing: %v", targetHeight, targetHash.String(), chainCheckErr)
			}

			if blocks == 0 {
				return nil, errors.NewProcessingError("[loadUnminedTransactions] the lane index did not reach the reload target at %d within %s", targetHeight, laneRestartViewWait)
			}

			return nil, errors.NewProcessingError("[loadUnminedTransactions] the lane index holds no rows of %d of the %d blocks it needs (all from %d, and any older one whose mined step has not finished) for the reload target at %d after %s", withoutRows, blocks, rowsFrom, targetHeight, laneRestartViewWait)
		}

		t := time.NewTimer(laneReloadPoll)

		select {
		case <-ctx.Done():
			t.Stop()

			return nil, ctx.Err()
		case <-t.C:
		}
	}
}

// askTargetOnBestChain asks, for at most wait, whether the reload target is on the best chain.
func (b *BlockAssembler) askTargetOnBestChain(ctx context.Context, targetHash chainhash.Hash, wait time.Duration) (bool, error) {
	askCtx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()

	return b.isBlockOnLongestChain(askCtx, targetHash)
}

// laneReloadNeedsNewTargetKey tags the error of a reload whose target is not worth waiting for, so the
// load is left to a reset onto the best tip of that moment (laneReloadNeedsNewTarget): its chain was folded into
// floors that chain does not hold (laneReloadBelowAnchorError), or it left the best chain
// (laneReloadOffBestChainError).
const laneReloadNeedsNewTargetKey = "lane_reload_needs_new_target"

// laneReloadBelowAnchorError is the error of a reload against the target at targetHeight, whose
// chain the lane index cannot judge below its floor anchor, for the reason why: block assembly was
// down while the chain moved past the lane depth, or the target is on a fork older than the anchor.
// Only a reload against a newer target can be judged.
func laneReloadBelowAnchorError(targetHeight, anchorHeight uint32, why string) error {
	e := errors.NewProcessingError("[loadUnminedTransactions] the reload target at %d cannot be judged against the lane index's floor anchor at %d: %s", targetHeight, anchorHeight, why)
	e.SetData(laneReloadNeedsNewTargetKey, true)

	return e
}

// laneReloadOffBestChainError is the error of a reload against the target at targetHeight with
// block hash targetHash, which is not on the best chain: after a restart the lane index is built from
// the best chain and follows it, so the target is not expected to arrive. The reset loads against the
// best tip of its moment, which is this target again if the chain has returned to it.
func laneReloadOffBestChainError(targetHeight uint32, targetHash chainhash.Hash) error {
	e := errors.NewProcessingError("[loadUnminedTransactions] the reload target at %d %s is not on the best chain, which the lane index follows, so waiting for the index is not expected to help", targetHeight, targetHash.String())
	e.SetData(laneReloadNeedsNewTargetKey, true)

	return e
}

// laneReloadNeedsNewTarget reports whether err, or an error it wraps, is laneReloadBelowAnchorError's
// or laneReloadOffBestChainError's.
func laneReloadNeedsNewTarget(err error) bool {
	for cur := err; cur != nil; {
		if e, ok := cur.(*errors.Error); ok && e.GetData(laneReloadNeedsNewTargetKey) == true {
			return true
		}

		u, ok := cur.(interface{ Unwrap() error })
		if !ok {
			return false
		}

		cur = u.Unwrap()
	}

	return false
}

// laneReloadChainCheckWait bounds each of waitLaneWindowView's questions whether the reload target is
// still on the best chain. A variable so a test can shorten it.
var laneReloadChainCheckWait = 5 * time.Second

// laneReloadPoll is how often waitLaneWindowView looks at the index. A variable so a test can
// shorten it.
var laneReloadPoll = time.Second
