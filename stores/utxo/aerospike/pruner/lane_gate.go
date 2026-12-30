package pruner

import (
	"bytes"
	"context"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"golang.org/x/sync/errgroup"
)

// The lane rule as a gate on today's delete, at utxostore_laneMigration rows and lanes. At shadow
// the rule is judged after the delete batch and only counted (lane_shadow.go). At rows and lanes
// processRecordChunk hands gate the records today deletes, before it reads an external blob or
// clears a parent's references, and deletes only what gate lets through:
//
//   - Both rules delete it: deleted.
//   - A conflict loser, at rows: today's rule alone decides, so it is deleted.
//   - A conflict loser, at lanes: its master never reaches the gate, and no delete batch takes it by
//     key. JudgeLoser judges its position and the store removes it, children first (removeLosers).
//   - The lane rule keeps it (an unmined, fork-only or shallow parent or spender), or cannot judge it
//     for a reason that does not pass (no_position, coinbase): kept, and its delete height moved to
//     the pass's height plus the lane depth (pushBack).
//   - The lane rule cannot judge it for a reason that passes (not_ready, not_loaded, no_rows,
//     spender_unread): kept with no write. Its delete height is still due, so the next pass judges it
//     again.
//
// The lane index reads the best block once a second, and on a syncing node it can trail the pruner
// by a few blocks. Each chunk first waits for the index's tip to reach the pass's height, until
// laneIndexWait after the pass started (waitLaneIndex). A keep judged against a tip still below that
// height may be the lag, so it is kept with no write. A settled verdict stands: a block at least the
// rule's depth below the index's tip is at least that deep below any later tip of the same chain. So
// a lagging index holds back only the parents it would keep, never every delete.
//
// A page record the query returns goes with its master, whose delete takes its pages by key, never
// on its own delete height: a master the lane rule keeps would otherwise lose the outputs on its
// pages. dropUnminedRecords already reads the master of every page in the chunk; at rows and lanes a
// page whose master exists is kept with no write, and an orphan page, whose master the read finds
// missing, is deleted.
//
// The pass's two-minute judging budget does not apply, since a chunk not judged keeps every record.
// A process with no lane reader keeps every chunk whole; the daemon starts one at every step that
// stamps lane positions.

// laneIndexWait is how long after a pass starts its chunks wait for the lane index's tip to reach
// the pass's height; laneIndexPoll is how often a waiting chunk looks again.
var (
	laneIndexWait = 2 * time.Second
	laneIndexPoll = 50 * time.Millisecond
)

// gatesOnLaneRule reports whether the pruner deletes, conflict losers aside, only what the lane rule
// allows too: at rows and lanes.
func gatesOnLaneRule(m settings.LaneMigration) bool {
	return m == settings.LaneMigrationRows || m == settings.LaneMigrationLanes
}

// stopsMinedWrite reports whether the stage is lanes, at which the mined write is to stop (a separate
// change stops it), so a record's unminedSince is no longer cleared and no longer says it is unmined.
func stopsMinedWrite(m settings.LaneMigration) bool {
	return m == settings.LaneMigrationLanes
}

// verifiesChildren reports whether defensive mode's child check runs (Service.verifyChildren): every
// step but lanes, where the lane rule decides and the children's unminedSince and blockHeights are
// not kept up to date.
func verifiesChildren(defensive bool, m settings.LaneMigration) bool {
	return defensive && !stopsMinedWrite(m)
}

// waitLaneIndex waits until the process's lane index has a tip at or above height, the pass's wait
// ends (startLanePass), or ctx ends.
func (s *Service) waitLaneIndex(ctx context.Context, height uint32) {
	r := lanereader.Current()
	if r == nil {
		return
	}

	for {
		if snap := r.Snapshot(); snap != nil && snap.TipHeight() >= height {
			return
		}

		until := s.laneIndexWaitUntil.Load()
		if until == nil || ctx.Err() != nil {
			return
		}

		left := time.Until(*until)
		if left <= 0 {
			return
		}

		t := time.NewTimer(min(left, laneIndexPoll))

		select {
		case <-ctx.Done():
		case <-t.C:
		}

		t.Stop()
	}
}

// lastNoLaneReaderWarn is when a chunk kept for want of a lane reader last logged, in Unix
// nanoseconds, so the warning comes once a minute.
var lastNoLaneReaderWarn atomic.Int64

// warnNoLaneReader logs, once a minute, that a chunk was kept whole because the process has no lane
// reader at rows or lanes.
func (s *Service) warnNoLaneReader(n int) {
	if now, last := time.Now().UnixNano(), lastNoLaneReaderWarn.Load(); now-last >= int64(time.Minute) && lastNoLaneReaderWarn.CompareAndSwap(last, now) {
		s.logger.Warnf("[pruner] lane rule: no lane reader at utxostore_laneMigration=%s, so a chunk of %d records is kept whole", s.settings.UtxoStore.LaneMigration, n)
	}
}

// lanePush is one parent the lane rule keeps whose delete height pushBack moves back: its master
// key, the keys of its pages, whether it carries totalExtraRecs (a master whose writes count its
// delete height's version), the dahVer the query read (0 when absent) and the lane rule's reason.
type lanePush struct {
	key     *aerospike.Key
	pages   []*aerospike.Key
	master  bool
	version int64
	reason  string
}

// gate judges every record of the chunk, today being the records today's rule deletes in chunk
// order, and returns the records of today it keeps, nil when it keeps none. It queues the push-backs
// and slot checks finish makes after the delete batch. ctx is the pass's, which laneBatch checks.
func (l *laneShadow) gate(ctx context.Context, today []*aerospike.Result) map[*aerospike.Result]struct{} {
	l.ctx = ctx
	l.deleted = today
	l.judged = true

	l.readPages()

	start := time.Now()
	behind := l.judge.Behind(l.height)
	masters := l.decode()

	var kept map[*aerospike.Result]struct{}

	for i := range masters {
		m := &masters[i]

		// No disagreement is logged: at lanes no old decision is left to disagree with, and the daemon
		// refuses rows at start.
		v, s := l.judge.Decide(m.today, &m.c)

		keep := m.today == lanereader.TodayKeep

		if !keep {
			switch v.Fate(m.c.Conflicting) {
			case lanereader.FateDelete:
			case lanereader.FatePushBack:
				keep = true

				if behind {
					l.judge.Pushbacks(v.Reason, lanereader.PushbackIndexBehind, 1)
				} else {
					l.pushes = append(l.pushes, l.newPush(m.rec, v.Reason))
				}
			default:
				keep = true
			}

			if keep {
				if kept == nil {
					kept = make(map[*aerospike.Result]struct{})
				}

				kept[m.rec] = struct{}{}
			}
		}

		l.addSlotCheck(m, s, keep)
	}

	l.judge.Time(start)

	return kept
}

// newPush is the push-back of the master record rec, with its pages' keys.
func (l *laneShadow) newPush(rec *aerospike.Result, reason string) lanePush {
	p := lanePush{key: rec.Record.Key, reason: reason}

	extra, isMaster := rec.Record.Bins[l.s.fieldTotalExtraRecs].(int)
	p.master = isMaster

	if version, ok := rec.Record.Bins[fields.DAHVersion.String()].(int); ok {
		p.version = int64(version)
	}

	if txID := bytesBin(rec.Record.Bins[l.s.fieldTxID]); extra > 0 && len(txID) == chainhash.HashSize {
		p.pages = l.s.pageKeys((*chainhash.Hash)(txID), extra)
	}

	return p
}

// pageKeys are the keys of pagination records 1 to extra of txID.
func (s *Service) pageKeys(txID *chainhash.Hash, extra int) []*aerospike.Key {
	keys := make([]*aerospike.Key, 0, extra)

	for num := 1; num <= extra; num++ {
		key, err := aerospike.NewKey(s.namespace, s.set, uaerospike.CalculateKeySourceInternal(txID, uint32(num))) //nolint:gosec // a page number is small
		if err == nil {
			keys = append(keys, key)
		}
	}

	return keys
}

// LoserOutcome is what became of one conflict loser at utxostore_laneMigration lanes, the outcome
// label of utxo_pruner_losers_total.
type LoserOutcome string

const (
	// LoserRemoved: the removal left the loser's placeholder.
	LoserRemoved LoserOutcome = "removed"
	// LoserMined: the lane rule keeps it, since a block took its position. Its delete height moves back.
	LoserMined LoserOutcome = "mined"
	// LoserUnjudged: the lane rule cannot say yet, or the record changed between the read and the
	// claim. Nothing is written.
	LoserUnjudged LoserOutcome = "unjudged"
	// LoserHasChild: a conflicting child it lists has a record, or it is marked childrenFull, so it may
	// have one its list does not name. Nothing is written.
	LoserHasChild LoserOutcome = "has_child"
	// LoserHeldOutput: one of its outputs is spent. Its delete height moves back when a spender is not
	// itself a loser; otherwise nothing is written.
	LoserHeldOutput LoserOutcome = "held_output"
	// LoserNoBody: the store holds no body to take its inputs from. Its delete height moves back.
	LoserNoBody LoserOutcome = "no_body"
	// LoserNoSlot: a spend of its txid has an empty slot and it does not owe that move, so nothing says
	// whether this record made it. Its delete height moves back.
	LoserNoSlot LoserOutcome = "no_slot"
	// LoserTooWide: it has more inputs than one claim of its record covers. Its delete height moves back.
	LoserTooWide LoserOutcome = "too_wide"
	// LoserFailed: a read or a write failed. Nothing more is written; a claim already made is finished
	// by the pruner's creating sweep or by a block.
	LoserFailed LoserOutcome = "failed"
	// LoserGone: there is no loser left to remove, such as one another worker claimed. Not counted.
	LoserGone LoserOutcome = ""
)

// LoserResult is the answer of Options.RemoveLoser for one loser.
type LoserResult struct {
	Outcome LoserOutcome
	// Holder is, for held_output, a spender of one of the loser's outputs that is not itself a loser;
	// nil when every spender is one.
	Holder *chainhash.Hash
	// Released are the parents the removal left with nothing else holding them.
	Released []LoserParent
}

// LoserParent is a conflict loser that a removal released: due at the pass's height, with no output
// of its master spent, no conflicting child listed and no removal open, as the write that took the
// removed loser's name off its list read it.
type LoserParent struct {
	TxID         chainhash.Hash
	LanePosition uint64
	// DAHVersion, ExtraRecords and Master are what a push-back of the record needs.
	DAHVersion   int64
	ExtraRecords int
	Master       bool
}

const (
	// maxLoserRounds is how many times one chunk follows the parents its removals release in one
	// pass. What is left stays due for the next pass.
	maxLoserRounds = 64
	// loserWorkers is how many losers of one round are removed at once.
	loserWorkers = 8
)

// SetMaxLoserRounds replaces maxLoserRounds for this service. Tests only.
func (s *Service) SetMaxLoserRounds(rounds int) {
	s.maxLoserRounds = rounds
}

// conflictLoser is one due loser of a pass at lanes: its txid, its lane position and the push-back
// that keeping it makes.
type conflictLoser struct {
	txID chainhash.Hash
	pos  uint64
	push lanePush
}

// takeLosers takes the conflicting master records out of the chunk, and out of the records the lane
// gate judges, and returns them as losers. Their pages follow the master (dropUnminedRecords).
func (l *laneShadow) takeLosers(chunk []*aerospike.Result) ([]*aerospike.Result, []conflictLoser) {
	var (
		losers []conflictLoser
		taken  map[*aerospike.Result]struct{}
	)

	for _, rec := range chunk {
		if !l.s.isConflictingMaster(rec) {
			continue
		}

		bins := rec.Record.Bins
		loser := conflictLoser{pos: binLanePosition(bins[binLanePos]), push: l.newPush(rec, "")}
		copy(loser.txID[:], bytesBin(bins[l.s.fieldTxID]))

		if taken == nil {
			taken = make(map[*aerospike.Result]struct{})
		}

		taken[rec] = struct{}{}
		losers = append(losers, loser)
	}

	if taken == nil {
		return chunk, nil
	}

	l.records = withoutRecords(l.records, taken)

	return withoutRecords(chunk, taken), losers
}

// isConflictingMaster reports whether rec is the master record of a conflicting transaction: the
// record with totalExtraRecs, or the one stored under the bare txid.
func (s *Service) isConflictingMaster(rec *aerospike.Result) bool {
	if rec.Err != nil || rec.Record == nil || rec.Record.Bins == nil {
		return false
	}

	if conflicting, _ := rec.Record.Bins[s.fieldConflicting].(bool); !conflicting {
		return false
	}

	txID := bytesBin(rec.Record.Bins[s.fieldTxID])
	if len(txID) != chainhash.HashSize {
		return false
	}

	if _, ok := rec.Record.Bins[s.fieldTotalExtraRecs]; ok {
		return true
	}

	key, err := aerospike.NewKey(s.namespace, s.set, uaerospike.CalculateKeySourceInternal((*chainhash.Hash)(txID), 0))

	return err == nil && bytes.Equal(key.Digest(), rec.Record.Key.Digest())
}

// withoutRecords is records without those in drop, in order.
func withoutRecords(records []*aerospike.Result, drop map[*aerospike.Result]struct{}) []*aerospike.Result {
	kept := make([]*aerospike.Result, 0, len(records))

	for _, rec := range records {
		if _, ok := drop[rec]; !ok {
			kept = append(kept, rec)
		}
	}

	return kept
}

// removeLosers judges each loser and hands those the lane rule lets go to the store, then does the
// same with the parents their removals release, up to maxLoserRounds rounds, so a chain of losers
// goes in one pass. It queues the push-backs finish makes. It returns how many losers it removed, on
// a dry run (pruner_skipDeletions) how many it would hand to the store, and how many it kept.
func (l *laneShadow) removeLosers(ctx context.Context, losers []conflictLoser) (removed, kept int) {
	s := l.s

	var (
		failed     int
		firstError error
		// stayed holds the losers counted in kept, so one a later removal releases is not counted twice.
		stayed = make(map[chainhash.Hash]struct{})
	)

	rounds := maxLoserRounds
	if s.maxLoserRounds > 0 {
		rounds = s.maxLoserRounds
	}

	for round := 0; round < rounds && len(losers) > 0 && ctx.Err() == nil; round++ {
		due := l.judgeLosers(losers, stayed)

		if s.settings.Pruner.SkipDeletions {
			return removed + len(due), len(stayed)
		}

		if s.removeLoser == nil {
			return removed, len(stayed) + len(due)
		}

		results, errs := s.callRemoveLoser(ctx, due, l.height)

		losers = nil
		released := make(map[chainhash.Hash]struct{})

		for i := range due {
			loser, result := &due[i], results[i]

			if errs[i] != nil {
				result.Outcome = LoserFailed
				failed++

				if firstError == nil {
					firstError = errors.NewProcessingError("loser %s", loser.txID.String(), errs[i])
				}
			}

			if result.Outcome != LoserGone {
				prometheusUtxoLosers.WithLabelValues(string(result.Outcome)).Inc()
			}

			switch result.Outcome {
			case LoserRemoved:
				removed++
			case LoserGone:
			case LoserHeldOutput:
				stayed[loser.txID] = struct{}{}

				if result.Holder != nil {
					s.logger.Warnf("[pruner] conflict loser %s kept: transaction %s, which is not a loser, spends one of its outputs", loser.txID.String(), result.Holder.String())
					l.pushLoser(loser, string(LoserHeldOutput))
				}
			case LoserNoBody, LoserNoSlot, LoserTooWide:
				stayed[loser.txID] = struct{}{}

				s.logger.Warnf("[pruner] conflict loser %s kept: %s", loser.txID.String(), result.Outcome)
				l.pushLoser(loser, string(result.Outcome))
			default:
				stayed[loser.txID] = struct{}{}
			}

			for _, parent := range result.Released {
				if _, ok := released[parent.TxID]; ok {
					continue
				}

				released[parent.TxID] = struct{}{}
				delete(stayed, parent.TxID)
				losers = append(losers, s.releasedLoser(parent))
			}
		}
	}

	if failed > 0 {
		s.logger.Errorf("[pruner] removing %d conflict losers failed (sample error: %v)", failed, firstError)
	}

	return removed, len(stayed)
}

// judgeLosers judges each loser's position and returns those to remove. It queues the push-back of
// one a block holds, and records it and every other it keeps in stayed.
func (l *laneShadow) judgeLosers(losers []conflictLoser, stayed map[chainhash.Hash]struct{}) []conflictLoser {
	start := time.Now()
	defer l.judge.Time(start)

	due := make([]conflictLoser, 0, len(losers))

	for i := range losers {
		loser := &losers[i]

		switch fate, verdict := l.judge.JudgeLoser(loser.pos, l.height); fate {
		case lanereader.LoserRemove:
			due = append(due, *loser)
		case lanereader.LoserKeep:
			stayed[loser.txID] = struct{}{}

			prometheusUtxoLosers.WithLabelValues(string(LoserMined)).Inc()
			l.s.logger.Warnf("[pruner] conflict loser %s kept: a block took its lane position (%s)", loser.txID.String(), verdict.Reason)
			l.pushLoser(loser, verdict.Reason)
		default:
			stayed[loser.txID] = struct{}{}

			prometheusUtxoLosers.WithLabelValues(string(LoserUnjudged)).Inc()
		}
	}

	return due
}

// pushLoser queues the push-back of a loser kept for reason.
func (l *laneShadow) pushLoser(loser *conflictLoser, reason string) {
	push := loser.push
	push.reason = reason
	l.pushes = append(l.pushes, push)
}

// releasedLoser is the loser a released parent is.
func (s *Service) releasedLoser(parent LoserParent) conflictLoser {
	loser := conflictLoser{txID: parent.TxID, pos: parent.LanePosition, push: lanePush{master: parent.Master, version: parent.DAHVersion}}

	key, err := aerospike.NewKey(s.namespace, s.set, uaerospike.CalculateKeySourceInternal(&parent.TxID, 0))
	if err == nil {
		loser.push.key = key
	}

	if parent.ExtraRecords > 0 {
		loser.push.pages = s.pageKeys(&parent.TxID, parent.ExtraRecords)
	}

	return loser
}

// callRemoveLoser hands each loser of a round to the store, loserWorkers at a time, checking ctx
// before each. A loser not started when ctx ends is answered LoserGone.
func (s *Service) callRemoveLoser(ctx context.Context, losers []conflictLoser, height uint32) ([]LoserResult, []error) {
	results := make([]LoserResult, len(losers))
	errs := make([]error, len(losers))

	var g errgroup.Group

	g.SetLimit(loserWorkers)

	for i := range losers {
		g.Go(func() error {
			if ctx.Err() == nil {
				results[i], errs[i] = s.removeLoser(ctx, &losers[i].txID, losers[i].pos, height)
			}

			return nil
		})
	}

	_ = g.Wait()

	return results, errs
}

// finish makes the gated chunk's push-backs and slot checks once its delete batch is done, and adds
// its counts to the metrics.
func (l *laneShadow) finish() {
	if l == nil {
		return
	}

	defer l.judge.Done()

	l.pushBack()
	l.checkUnminedSlots(l.slots)
}

// laneBatch sends one batch of the lane rule's reads or writes with send: the gated chunk's page
// reads, slot-check reads, page raises and master write. It checks ctx just before the send, and
// sends nothing once that check sees the pass cancelled; a batch already sent, or one whose send
// races the cancellation past the check, runs to its timeout. A batch not sent returns ctx's error
// and leaves each record without an answer (NO_RESPONSE), which its caller counts as a failed batch.
// ctx is nil at shadow, where every batch is sent. The owed-slot moves after the slot checks are not
// sent here: they run under the service's context with their own bound (moveOwed).
func (l *laneShadow) laneBatch(ctx context.Context, records []aerospike.BatchRecordIfc, send func([]aerospike.BatchRecordIfc) error) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}

	return send(records)
}

// pushBack moves the delete height of every parent gate kept for the lane rule to the pass's height
// plus the lane depth (settings.LaneDepth), and counts each parent's outcome. A spender mined by
// the pass's height is then settled when the parent is next due, so a parent kept for a shallow
// spender is pushed once, not again every retention's worth of blocks. It writes in two steps, so that wherever the
// process stops a page is never due while its master is not, which the pruner at shadow and off,
// deleting each page on its own delete height, relies on after a rollback from rows:
//
//  1. The pages: a page holding no version or one no later than the master's as the query read it
//     (the push's version) takes that version, and its delete height is raised to the new one where
//     it has one below it. A store write of the master's delete height writes the master first and
//     then its pages with the master's new version, refused by a page holding that version or a later
//     one; so a page write of the push's version still on its way when the raise lands is refused, and
//     one of a later version comes from a master write step 2 then refuses.
//  2. The master, only once every one of its pages took step 1 (a page refused by the filter and one
//     gone count as taken). Its write applies only while its delete height is still set and due, at or
//     below the pass's height, and its dahVer is still the push's version, and is counted changed
//     otherwise. So an unspend that cleared the height or a spend that set a later one wins, and so does
//     any write that bumped dahVer, as the Lua and expression writers of a master's delete height do. A
//     write that bumps no version (the native-ops dispatcher) and leaves the height due is overwritten,
//     which only makes the delete later. The write bumps dahVer.
//
// A parent whose step 1 failed keeps its master due and is judged again next pass. Nothing is
// written on a dry run (pruner_skipDeletions), which counts the parents would_push, cancelled or
// not. Its batches go through laneBatch, which sends none once it sees the pass cancelled: a parent
// whose page or master batch was not sent counts failed and its master stays due.
func (l *laneShadow) pushBack() {
	if len(l.pushes) == 0 {
		return
	}

	s := l.s

	if s.settings.Pruner.SkipDeletions {
		for _, p := range l.pushes {
			l.judge.Pushbacks(p.reason, lanereader.PushbackWould, 1)
		}

		return
	}

	dahBin, versionBin := s.fieldDeleteAtHeight, fields.DAHVersion.String()
	// The lane depth is never 0, which would leave the height due and write it again every pass.
	newDAH := int64(l.height) + int64(max(s.laneDepth, 1))
	put := aerospike.PutOp(aerospike.NewBin(dahBin, newDAH))

	pagesTaken := l.raisePages(dahBin, versionBin, newDAH)

	var (
		batch   []aerospike.BatchRecordIfc
		written []lanePush
	)

	for i, p := range l.pushes {
		if !pagesTaken[i] {
			l.judge.Pushbacks(p.reason, lanereader.PushbackFailed, 1)

			continue
		}

		policy := aerospike.NewBatchWritePolicy()
		policy.RecordExistsAction = aerospike.UPDATE_ONLY
		policy.FilterExpression = aerospike.ExpAnd(
			aerospike.ExpBinExists(dahBin),
			aerospike.ExpLessEq(aerospike.ExpIntBin(dahBin), aerospike.ExpIntVal(int64(l.height))),
			aerospike.ExpCond(
				aerospike.ExpBinExists(versionBin), aerospike.ExpEq(aerospike.ExpIntBin(versionBin), aerospike.ExpIntVal(p.version)),
				aerospike.ExpBoolVal(p.version == 0),
			),
		)

		if p.master {
			batch = append(batch, aerospike.NewBatchWrite(policy, p.key, put, aerospike.AddOp(aerospike.NewBin(versionBin, 1))))
		} else {
			batch = append(batch, aerospike.NewBatchWrite(policy, p.key, put))
		}

		written = append(written, p)
	}

	if len(batch) == 0 {
		return
	}

	// A record's own answer counts, even when the call reports an error for others.
	if err := l.laneBatch(l.ctx, batch, s.batchOperate); err != nil {
		s.logger.Errorf("[pruner] lane rule: pushing back the delete height of %d kept parents failed, judged again next pass: %v", len(batch), err)
	}

	for i, p := range written {
		br := batch[i].BatchRec()

		var aErr aerospike.Error

		switch {
		case br.Err == nil && br.ResultCode == types.OK:
			l.judge.Pushbacks(p.reason, lanereader.PushbackPushed, 1)
		case br.Err != nil && errors.As(br.Err, &aErr) && aErr.Matches(types.FILTERED_OUT):
			l.judge.Pushbacks(p.reason, lanereader.PushbackChanged, 1)
		case br.Err != nil && errors.As(br.Err, &aErr) && aErr.Matches(types.KEY_NOT_FOUND_ERROR):
			l.judge.Pushbacks(p.reason, lanereader.PushbackGone, 1)
		default:
			l.judge.Pushbacks(p.reason, lanereader.PushbackFailed, 1)
		}
	}
}

// raisePages is pushBack's first step: for every parent in l.pushes it gives each page the parent's
// version, where the page holds no version or one no later than the parent's, and raises the page's
// delete height to newDAH where it has one below that; a page with no delete height keeps none and
// one at or past newDAH keeps its own. Every such page takes the version, so a store page write of that
// version still on its way is refused whatever the page's height. It reports for each parent whether
// every one of its pages took it; a parent with a page in a batch laneBatch did not send is not taken.
func (l *laneShadow) raisePages(dahBin, versionBin string, newDAH int64) []bool {
	taken := make([]bool, len(l.pushes))

	// Unknown on a page with no delete height, which the flag turns into no write.
	raise := aerospike.ExpWriteOp(dahBin, aerospike.ExpCond(
		aerospike.ExpLess(aerospike.ExpIntBin(dahBin), aerospike.ExpIntVal(newDAH)), aerospike.ExpIntVal(newDAH),
		aerospike.ExpIntBin(dahBin),
	), aerospike.ExpWriteFlagEvalNoFail)

	var (
		pageBatch []aerospike.BatchRecordIfc
		owner     []int
	)

	for i, p := range l.pushes {
		taken[i] = true

		if len(p.pages) == 0 {
			continue
		}

		policy := aerospike.NewBatchWritePolicy()
		policy.RecordExistsAction = aerospike.UPDATE_ONLY
		policy.FilterExpression = aerospike.ExpCond(
			aerospike.ExpBinExists(versionBin), aerospike.ExpLessEq(aerospike.ExpIntBin(versionBin), aerospike.ExpIntVal(p.version)),
			aerospike.ExpBoolVal(true),
		)

		ops := []*aerospike.Operation{raise, aerospike.PutOp(aerospike.NewBin(versionBin, p.version))}

		for _, key := range p.pages {
			pageBatch = append(pageBatch, aerospike.NewBatchWrite(policy, key, ops...))
			owner = append(owner, i)
		}
	}

	for start := 0; start < len(pageBatch); start += maxPageClearBatch {
		end := min(start+maxPageClearBatch, len(pageBatch))

		if err := l.laneBatch(l.ctx, pageBatch[start:end], l.s.batchOperate); err != nil {
			l.s.logger.Errorf("[pruner] lane rule: raising the delete height of %d pagination records failed, their masters judged again next pass: %v", end-start, err)
		}

		for k := start; k < end; k++ {
			br := pageBatch[k].BatchRec()

			var aErr aerospike.Error

			switch {
			case br.Err == nil && br.ResultCode == types.OK:
			case br.Err != nil && errors.As(br.Err, &aErr) && (aErr.Matches(types.FILTERED_OUT) || aErr.Matches(types.KEY_NOT_FOUND_ERROR)):
			default:
				taken[owner[k]] = false
			}
		}
	}

	return taken
}
