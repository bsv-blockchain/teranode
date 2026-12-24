package pruner

import (
	"bytes"
	"context"
	"encoding/binary"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
)

// The pruner's lane rule on Aerospike, at every utxostore_laneMigration step that stamps lane
// positions. This file is shadow's count, judged after the delete batch; at rows and lanes the same
// judging gates the delete batch instead (lane_gate.go). The daemon refuses rows at start
// (settings.CheckLaneMigration).
//
// Aerospike's pruner decides in Go: the delete-at-height query streams each candidate record to
// processRecordChunk, which keeps an unmined record, keeps a parent whose child is unstable in
// defensive mode, and deletes the rest in one batch per chunk. The lane rule is judged on the same
// records after that delete batch, on the partition worker's judger goroutine (laneJudger), so no
// delete batch waits on the judging. A batch that may delete a page (markDeleted) waits only for
// readPages: its scan of the chunk for paged parents, their page keys, and the page reads, each batch
// of at most maxPageClearBatch keys within lanePageReadTimeout, so a chunk with more pages waits for
// more than one. Any other batch does not wait; run reads the pages after it. At shadow nothing
// acts on the lane rule's answer; it is counted beside today's decision, with the parents rows would
// push back counted would_push (teranode_lane_pruner_pushbacks_total). The one write it makes is the slot check's repair of
// a slot move its spender's record lists as owed (checkUnminedSlots), which deletes nothing.
//
// One verdict per transaction. A master record is judged with every page's slots: its own lanePos
// bin is the parent's position, and each spendLanePos entry, on the master or the page holding the
// output, is its spender's (appendSlotPositions). The rule does not read the utxos bin: a record's
// spentUtxos count says how many spenders its slots must name, so a shortfall is a spender with no
// position. The pages a master names are read in batches of at most maxPageClearBatch keys per chunk, only for the lane rule
// (teranode_lane_pruner_extra_reads_total kind page). A page record returned with its master is not
// judged again.
//
// So a long pass stops spending CPU on judging, the budget laneJudgePassBudget runs from the pass's
// start. readPages, once the index is ready, checks it before it builds the page read and skips the
// read if it is spent. run checks it before judging and, if it is spent, counts the chunk's records
// unjudged budget, whatever became of the page read. A chunk past run's check finishes. The budget
// bounds when judging may start, not its CPU: each worker's judger spends its own.
//
// A page today deletes whose master the chunk does not hold is
// counted unjudged page_without_master; a page's key hashes apart from its master's, so the master is
// often in another chunk and judged there, which makes that count an upper bound. A page
// another worker has already deleted makes the master cannot_judge spender_unread. Outside defensive
// mode that happens only when today deletes the master. In defensive mode a page is deleted on its
// own children, so a master today keeps for an unstable child of its own can be counted spender_unread.
//
// At off no Reader exists, newLaneShadow returns nil, the query asks for exactly the bins it asked
// for before, and every method below does nothing.

// laneJudgePassBudget is how long after a pruner pass starts a chunk may still start judging, as
// utxoset's pruner bounds its own (stores/utxo/utxoset/lane_prune.go). A chunk already judging finishes.
var laneJudgePassBudget = 2 * time.Minute

// laneShadow judges one chunk's decisions.
type laneShadow struct {
	s       *Service
	judge   *lanereader.PruneJudge
	records []*aerospike.Result
	// deleted are the records today deletes, in chunk order: processRecordChunk keeps the chunk's
	// order through every step, so run walks both lists together instead of hashing each record.
	deleted []*aerospike.Result
	// paged are the chunk's paged masters with their pages as readPages read them, before or after the
	// delete batch (readPagesBeforeDelete); pagesRead is whether readPages ran.
	paged     map[*aerospike.Result]*lanePaged
	pagesRead bool
	// deletesPages is whether the delete batch may take a page: it deletes a paged master, or a record
	// with no totalExtraRecs, which may be a page of a master the chunk keeps (in defensive mode).
	deletesPages bool
	// height is the height the pass prunes at.
	height uint32
	// slots are the slot checks the judging queued (addSlotCheck), run once the chunk is judged.
	slots []laneSlotCheck
	// gated is set at rows and lanes, where the lane rule judges the chunk before its delete batch
	// and a record today deletes goes only when the lane rule deletes it too or it is a conflict loser
	// (lane_gate.go); judged
	// is set once gate has judged it, and pushes are the parents it keeps whose delete height moves.
	gated  bool
	judged bool
	pushes []lanePush
	// ctx is the pass's context at rows and lanes, set by gate, which laneBatch checks; nil at shadow.
	ctx context.Context
}

// lanePaged is one paged master's pages as readPages left them.
type lanePaged struct {
	keys []*aerospike.Key
	// bins are each page's bins, in page order, once read.
	bins []aerospike.BinMap
	// unread is set when a page's key could not be made or a page could not be read.
	unread bool
}

// newLaneShadow returns the judge of a chunk the pass prunes at height, nil when the process has no
// lane reader (at off).
func (s *Service) newLaneShadow(chunk []*aerospike.Result, height uint32) *laneShadow {
	j := lanereader.Current().PruneJudge(lanereader.PruneStoreAerospike)
	if j == nil {
		return nil
	}

	return &laneShadow{s: s, judge: j, records: chunk, deleted: make([]*aerospike.Result, 0, len(chunk)), height: height, gated: s.laneGate}
}

// laneQueryBins are the bins the lane rule needs beside today's: the parent's position and coinbase
// flag, the slot positions and the spent output count.
func (s *Service) laneQueryBins(binNames []string) []string {
	binNames = append(binNames, fields.LanePosition.String(), fields.SpendingLanePositions.String(), fields.IsCoinbase.String(),
		binSpentUtxos)

	if s.laneGate {
		// The version a push-back writes its pages with and checks its master against (pushBack).
		binNames = append(binNames, fields.DAHVersion.String())
	}

	return binNames
}

// startLanePass starts a pruner pass's judging budget, and at rows and lanes its wait for the lane
// index (waitLaneIndex).
func (s *Service) startLanePass() {
	now := time.Now()
	deadline := now.Add(laneJudgePassBudget)
	s.laneJudgeDeadline.Store(&deadline)
	s.laneBudgetLogged.Store(false)

	waitUntil := now.Add(laneIndexWait)
	s.laneIndexWaitUntil.Store(&waitUntil)
}

// overBudget reports whether the pass's judging budget is spent, logging it once a pass. A chunk
// processed before the service's first pass has no budget; after that, the last pass's deadline holds.
// At rows and lanes judging is the gate on every delete, so it has no budget.
func (l *laneShadow) overBudget() bool {
	if l.gated {
		return false
	}

	deadline := l.s.laneJudgeDeadline.Load()
	if deadline == nil || time.Now().Before(*deadline) {
		return false
	}

	if l.s.laneBudgetLogged.CompareAndSwap(false, true) {
		l.s.logger.Infof("[pruner] lane rule: the pass spent its %s judging budget, the rest of its records are counted unjudged budget", laneJudgePassBudget)
	}

	return true
}

// laneJudgerQueue is how many chunks a partition worker's judger holds; a chunk handed to a full
// queue is counted unjudged behind rather than wait.
const laneJudgerQueue = 8

// laneJudger judges a partition worker's chunks after their delete batches on a goroutine of its own,
// so judging one chunk never holds the worker's next delete batch.
type laneJudger struct {
	mu     sync.Mutex
	closed bool
	chunks chan *laneShadow
	done   chan struct{}
}

// newLaneJudger starts a partition worker's judger, nil at off, and at rows and lanes, where each
// chunk is judged before its delete batch.
func (s *Service) newLaneJudger() *laneJudger {
	if lanereader.Current() == nil || s.laneGate {
		return nil
	}

	j := &laneJudger{chunks: make(chan *laneShadow, laneJudgerQueue), done: make(chan struct{})}

	go func() {
		defer close(j.done)

		for l := range j.chunks {
			l.run()
		}
	}()

	return j
}

// judge judges l: on the judger's goroutine, inline with no judger, or not at all, counted unjudged
// behind, when the judger's queue is full or closed.
func (j *laneJudger) judge(l *laneShadow) {
	if l == nil {
		return
	}

	if j == nil {
		l.run()

		return
	}

	j.mu.Lock()
	defer j.mu.Unlock()

	if !j.closed {
		select {
		case j.chunks <- l:
			return
		default:
		}
	}

	l.judge.Unjudged("behind", len(l.records))
	l.judge.Done()
}

// close waits for the judger to judge every chunk handed to it.
func (j *laneJudger) close() {
	if j == nil {
		return
	}

	j.mu.Lock()
	if !j.closed {
		j.closed = true
		close(j.chunks)
	}
	j.mu.Unlock()

	<-j.done
}

// abandon, for a chunk whose processing failed before or in its delete batch, counts its records
// unjudged if they were not judged, and at rows and lanes the parents kept for a push-back failed.
func (l *laneShadow) abandon() {
	if l == nil {
		return
	}

	if !l.judged {
		l.judge.Unjudged("chunk_error", len(l.records))
	}

	// At rows and lanes, the parents kept for a push-back the chunk now never makes.
	for _, p := range l.pushes {
		l.judge.Pushbacks(p.reason, lanereader.PushbackFailed, 1)
	}

	l.judge.Done()
}

// markDeleted records that today deletes rec, at shadow; at rows and lanes gate has already.
func (l *laneShadow) markDeleted(rec *aerospike.Result) {
	if l != nil && !l.gated {
		l.deleted = append(l.deleted, rec)

		if extra, isMaster := rec.Record.Bins[l.s.fieldTotalExtraRecs].(int); !isMaster || extra > 0 {
			l.deletesPages = true
		}
	}
}

// readPagesBeforeDelete reads the chunk's pages before its delete batch if that batch may delete a
// page (deletesPages); otherwise the pages outlive the batch and run reads them on the judger.
func (l *laneShadow) readPagesBeforeDelete() {
	if l != nil && l.deletesPages {
		l.readPages()
	}
}

// laneMaster is one master record and its candidate.
type laneMaster struct {
	c     lanereader.PruneCandidate
	today lanereader.PruneToday
	rec   *aerospike.Result
}

// lastPageReadWarn is when a failed page read last logged, in Unix nanoseconds, so a sustained
// outage logs once a minute.
var lastPageReadWarn atomic.Int64

const lanePageReadTimeout = time.Second

// The lane bins' names, resolved once.
var (
	binLanePos       = fields.LanePosition.String()
	binSpendLanePos  = fields.SpendingLanePositions.String()
	binIsCoinbase    = fields.IsCoinbase.String()
	binSpentUtxos    = fields.SpentUtxos.String()
	binSlotMovesOwed = fields.SlotMovesOwed.String()
)

// OwedSlot is one parent output's slot whose spender's record lists its move as owed: the output
// (Parent, Output), its utxos entry naming the spender (the output's hash, the spender's txid and
// input index), the position the slot holds (From) and the spender record's own (To).
type OwedSlot struct {
	Parent chainhash.Hash
	Output uint32
	Entry  []byte
	From   uint64
	To     uint64
}

// readPages reads the pages of every paged master in the chunk, for run to judge: before the delete
// batch if it may delete a page (readPagesBeforeDelete), otherwise from run. It reads nothing at off, before the index's first
// snapshot (every verdict is then not_ready) and when its budget check, before it builds the read,
// finds the pass's budget spent.
func (l *laneShadow) readPages() {
	if l == nil || l.pagesRead {
		return
	}

	l.pagesRead = true

	if !l.judge.Ready() || l.overBudget() {
		return
	}

	start := time.Now()

	var (
		paged []*lanePaged
		n     int
	)

	for _, rec := range l.records {
		if rec.Err != nil || rec.Record == nil || rec.Record.Bins == nil {
			continue
		}

		extra, _ := rec.Record.Bins[l.s.fieldTotalExtraRecs].(int)
		txID := bytesBin(rec.Record.Bins[l.s.fieldTxID])

		if extra <= 0 || len(txID) != chainhash.HashSize {
			continue
		}

		p := &lanePaged{keys: make([]*aerospike.Key, 0, extra)}

		for num := 1; num <= extra; num++ {
			key, kerr := aerospike.NewKey(l.s.namespace, l.s.set, uaerospike.CalculateKeySourceInternal((*chainhash.Hash)(txID), uint32(num))) //nolint:gosec // a page number is small
			if kerr != nil {
				p.unread = true

				continue
			}

			p.keys = append(p.keys, key)
		}

		if l.paged == nil {
			l.paged = make(map[*aerospike.Result]*lanePaged)
		}

		l.paged[rec] = p
		paged = append(paged, p)
		n += len(p.keys)
	}

	// The scan and the page keys count as the rule's time; the read's wait does not.
	l.judge.Time(start)

	if n > 0 {
		l.readPageBins(paged, n)
	}
}

// readPageBins reads the slot positions and spent output count of every paged master's pages, in
// batches of at most maxPageClearBatch keys, under Aerospike's limit on the keys of one batch. A page
// that cannot be read leaves its master unread. Each batch can delay the chunk's delete batch by up to
// lanePageReadTimeout; a batch that fails or passes the bound leaves its masters, and those of the
// batches after it, unread, and so does a read that finds one past the bound still running when it
// starts.
func (l *laneShadow) readPageBins(paged []*lanePaged, n int) {
	readPolicy := aerospike.NewBatchReadPolicy()
	readPolicy.ReadModeSC = aerospike.ReadModeSCSession

	bins := []string{binSpentUtxos, binSpendLanePos}
	records := make([]aerospike.BatchRecordIfc, 0, n)
	owner := make([]*lanePaged, 0, n)

	for _, p := range paged {
		for _, key := range p.keys {
			records = append(records, aerospike.NewBatchRead(readPolicy, key, bins))
			owner = append(owner, p)
		}
	}

	if l.s.lanePageReadsStale.Load() > 0 {
		// A read that outlived its bound is still running in the client, so Aerospike is struggling;
		// no read is added to it. The masters cannot be judged settled.
		markPagedUnread(paged)
		l.judge.Reads("page_skipped", len(records))

		return
	}

	for start := 0; start < len(records); start += maxPageClearBatch {
		end := min(start+maxPageClearBatch, len(records))

		l.judge.Reads("page", end-start)

		if err := l.laneBatch(l.ctx, records[start:end], l.boundedRead); err != nil {
			for _, p := range owner[start:] {
				p.unread = true
			}

			// Counted apart from a page another worker deleted first, so an outage shows.
			l.judge.Reads("page_error", len(records)-start)

			// The swap lets one of several workers failing together warn.
			if now, last := time.Now().UnixNano(), lastPageReadWarn.Load(); now-last >= int64(time.Minute) && lastPageReadWarn.CompareAndSwap(last, now) {
				l.s.logger.Warnf("[pruner] lane rule: reading %d pages failed, their masters count spender_unread: %v", len(records)-start, err)
			}

			records = records[:start]

			break
		}
	}

	i := 0

	for _, p := range paged {
		p.bins = make([]aerospike.BinMap, len(p.keys))

		for k := range p.keys {
			if i >= len(records) {
				p.unread = true

				break
			}

			br := records[i].BatchRec()
			i++

			if br.Err != nil || br.Record == nil || br.Record.Bins == nil {
				p.unread = true

				continue
			}

			p.bins[k] = br.Record.Bins
		}
	}
}

// boundedRead runs one batch read of the lane rule within lanePageReadTimeout. The read runs on its
// own goroutine so a stalled client cannot hold the delete batch, or the judger, past the bound.
// state is 0 while it runs, 1 once it returned, 2 once this call gave up on it; a read given up on
// counts as stale (lanePageReadsStale) until it returns.
func (l *laneShadow) boundedRead(records []aerospike.BatchRecordIfc) error {
	policy := aerospike.NewBatchPolicy()
	if l.s.batchPolicy != nil {
		*policy = *l.s.batchPolicy
	}
	policy.TotalTimeout = lanePageReadTimeout
	policy.SocketTimeout = lanePageReadTimeout
	policy.MaxRetries = 0

	var (
		err   error
		state atomic.Int32
	)

	readResult := make(chan error, 1)

	go func() {
		readResult <- l.s.batchOperateWithPolicy(policy, records)

		if !state.CompareAndSwap(0, 1) {
			l.s.lanePageReadsStale.Add(-1)
		}
	}()

	select {
	case err = <-readResult:
	case <-time.After(lanePageReadTimeout):
		l.s.lanePageReadsStale.Add(1)

		if state.CompareAndSwap(0, 2) {
			err = aerospike.ErrTimeout
		} else {
			// It returned as the bound passed.
			l.s.lanePageReadsStale.Add(-1)

			err = <-readResult
		}
	}

	return err
}

// markPagedUnread marks every paged master unread.
func markPagedUnread(paged []*lanePaged) {
	for _, p := range paged {
		p.unread = true
	}
}

// run judges every master record and counts deleted pages without a master as unjudged. It runs
// after the chunk's delete batch, with the pages readPages read before it when the batch may have
// deleted a page; otherwise it reads them itself. Each parent today deletes that rows would keep is
// counted as a would-be push-back (lanereader.PushbackWould), or as index_behind when the snapshot's
// tip is below the pruner's height, since rows would not push that one back.
func (l *laneShadow) run() {
	if l == nil {
		return
	}

	defer l.judge.Done()

	// Judged after the delete batch, so against the index's newest tip rather than the one it had
	// when the chunk arrived; but a chunk whose pages were skipped for want of the index's first
	// snapshot keeps that state, so its paged masters count not_ready, not judged without their pages.
	if !l.pagesRead || l.judge.Ready() {
		l.judge.Refresh()
	}

	l.readPages()

	if l.overBudget() {
		l.judge.Unjudged("budget", len(l.records))

		return
	}

	start := time.Now()

	behind := l.judge.Behind(l.height)
	masters := l.decode()

	for i := range masters {
		m := &masters[i]

		v, s := l.judge.JudgeSpender(m.today, &m.c)

		if m.today == lanereader.TodayDelete && v.Fate(m.c.Conflicting) == lanereader.FatePushBack {
			outcome := lanereader.PushbackWould
			if behind {
				outcome = lanereader.PushbackIndexBehind
			}

			l.judge.Pushbacks(v.Reason, outcome, 1)
		}

		l.addSlotCheck(m, s, m.today == lanereader.TodayKeep)
	}

	l.judge.Time(start)

	l.checkUnminedSlots(l.slots)
}

// decode builds a candidate for every master record of the chunk, with today's decision from
// l.deleted, the slots of its pages when it has any, and counts the records it cannot judge and the
// pages today deletes without their master as unjudged.
func (l *laneShadow) decode() []laneMaster {
	masters := make([]laneMaster, 0, len(l.records))

	var pagesDeleted []chainhash.Hash

	// Every master's spenders share one array; each master's slice is capped at its own end.
	spenders := make([]lanereader.PruneSpender, 0, 2*len(l.records))

	next := 0 // the next record of deleted to meet

	for _, rec := range l.records {
		today := lanereader.TodayKeep
		if next < len(l.deleted) && l.deleted[next] == rec {
			today = lanereader.TodayDelete
			next++
		}

		if rec.Err != nil || rec.Record == nil || rec.Record.Bins == nil {
			l.judge.Unjudged("record_error", 1)

			continue
		}

		bins := rec.Record.Bins

		txID := bytesBin(bins[l.s.fieldTxID])
		if len(txID) != chainhash.HashSize {
			l.judge.Unjudged("record_error", 1)

			continue
		}

		extra, isMaster := bins[l.s.fieldTotalExtraRecs]
		if !isMaster {
			// No totalExtraRecs: a master from a writer that does not set it, stored under the bare
			// txid, or a page, judged with its master.
			key, kerr := aerospike.NewKey(l.s.namespace, l.s.set, uaerospike.CalculateKeySourceInternal((*chainhash.Hash)(txID), 0))
			if kerr != nil || !bytes.Equal(key.Digest(), rec.Record.Key.Digest()) {
				if today == lanereader.TodayDelete {
					pagesDeleted = append(pagesDeleted, chainhash.Hash(txID))
				}
				continue
			}
		}

		conflicting, _ := bins[l.s.fieldConflicting].(bool)

		masters = append(masters, laneMaster{today: today, rec: rec})
		m := &masters[len(masters)-1]
		copy(m.c.Parent[:], txID)
		m.c.ParentPos = binLanePosition(bins[binLanePos])
		m.c.Conflicting = conflicting
		m.c.Coinbase, _ = bins[binIsCoinbase].(bool)

		first := len(spenders)

		var ok bool

		spenders, ok = appendSlotPositions(spenders, 0, bins[binSpentUtxos], bins[binSpendLanePos])
		m.c.Unread = !ok

		if n, _ := extra.(int); n > 0 {
			p := l.paged[rec]

			switch {
			case p == nil || p.unread || len(p.bins) != n:
				// Its pages were not all read: before the index's first snapshot, where every verdict is
				// not_ready, or a page read that failed or was skipped.
				m.c.Unread = true
			default:
				for num, pageBins := range p.bins {
					firstOutput := uint32((num + 1) * l.s.utxoBatchSize) //nolint:gosec // an output index fits

					spenders, ok = appendSlotPositions(spenders, firstOutput, pageBins[binSpentUtxos], pageBins[binSpendLanePos])
					if !ok {
						m.c.Unread = true
					}
				}
			}
		}

		m.c.Spenders = spenders[first:len(spenders):len(spenders)]
	}

	if len(pagesDeleted) > 0 {
		// Rare, so the masters are indexed only then.
		seen := make(map[chainhash.Hash]struct{}, len(masters))
		for i := range masters {
			seen[masters[i].c.Parent] = struct{}{}
		}

		for _, txID := range pagesDeleted {
			if _, ok := seen[txID]; !ok {
				l.judge.Unjudged("page_without_master", 1)
			}
		}
	}

	return masters
}

// addSlotCheck queues the check of the slot whose spender s kept m as spender_unmined, when the
// parent is still there to repair: kept is whether nothing deletes it in this chunk. A parent that
// is deleted is counted parent_deleted and not read.
func (l *laneShadow) addSlotCheck(m *laneMaster, s *lanereader.PruneSpender, kept bool) {
	if s == nil || s.Output == lanereader.UnknownOutput || !lane.Valid(s.Pos) {
		return
	}

	c := laneSlotCheck{parent: m.c.Parent, output: s.Output, pos: s.Pos}
	c.entry = l.entryFromBins(m.rec, s.Output)

	switch c.spender = spenderOfEntry(c.entry); {
	case c.spender != nil, kept:
		l.slots = append(l.slots, c)
	default:
		l.judge.SlotChecks(lanereader.SlotCheckParentDeleted, 1)
	}
}

// entryFromBins is output's spent utxos entry, from the master's utxos bin when the query carried
// it (the child check, which is off at lanes) and the output is on the master; nil otherwise, and
// checkUnminedSlots then reads it.
func (l *laneShadow) entryFromBins(rec *aerospike.Result, output uint32) []byte {
	if rec == nil || int(output) >= l.s.utxoBatchSize {
		return nil
	}

	list, _ := rec.Record.Bins[l.s.fieldUtxos].([]interface{})
	if int(output) >= len(list) {
		return nil
	}

	return spentEntry(list[output])
}

// spentEntry is v when it is a spent utxos entry (the output's hash, the spender's txid and input
// index), nil for any other value.
func spentEntry(v interface{}) []byte {
	entry, _ := v.([]byte)
	if len(entry) != 2*chainhash.HashSize+4 {
		return nil
	}

	return entry
}

// spenderOfEntry is the spender's txid from a spent utxos entry, nil for any other value.
func spenderOfEntry(entry []byte) *chainhash.Hash {
	if spentEntry(entry) == nil {
		return nil
	}

	h := chainhash.Hash(entry[chainhash.HashSize : 2*chainhash.HashSize])

	return &h
}

// laneSlotCheck is one output whose spender kept its parent as spender_unmined: the slot names pos.
// entry is the output's spent utxos entry and spender its spender's txid, when the query's bins or
// the first read carried them, else nil.
type laneSlotCheck struct {
	parent  chainhash.Hash
	output  uint32
	pos     uint64
	entry   []byte
	spender *chainhash.Hash
}

// checkUnminedSlots counts, for each slot whose spender kept its parent as spender_unmined, whether
// the spender's own record holds the position the slot names (lanereader.SlotChecks). A slot left at
// a position its spender burned when two validators raced, which no block ever takes, keeps the
// parent for good. When the spender's record lists that input among the slot moves it owes, its
// create recorded the move and the pod that wrote it died before making it: the slot is counted
// owed and moved to the record's position, and the input is settled on the record
// (Options.MoveOwedSlots), so a later pass finds the parent naming a position that settles. Any other
// mismatch is counted, never repaired. A verdict that settles, or keeps for any other reason, is not
// checked, so a settled parent costs nothing. A chunk with such a verdict costs at most two batch
// reads, each bounded by lanePageReadTimeout (boundedRead): the output's utxos entry, one list
// element of the record that holds it, for the spender's txid unless the query's bins carried it,
// then the spender's lanePos and slotMovesOwed bins; and, only for owed slots, one batch of moves and
// one write per spender settled, within lanePageReadTimeout. A parent today deletes is gone by then,
// so its slot is counted parent_deleted and not read. The check is skipped, counted unread, once the
// pass's budget is spent or while a read outlives its bound.
func (l *laneShadow) checkUnminedSlots(checks []laneSlotCheck) {
	if len(checks) == 0 {
		return
	}

	if l.overBudget() || l.s.lanePageReadsStale.Load() > 0 {
		l.judge.SlotChecks(lanereader.SlotCheckUnread, len(checks))

		return
	}

	readPolicy := aerospike.NewBatchReadPolicy()
	readPolicy.ReadModeSC = aerospike.ReadModeSCSession

	batch := max(l.s.utxoBatchSize, 1)

	// The spenders' txids the bins did not carry, from each output's utxos entry.
	var (
		entries []aerospike.BatchRecordIfc
		asked   []int
	)

	for i := range checks {
		c := &checks[i]
		if c.spender != nil {
			continue
		}

		key, err := aerospike.NewKey(l.s.namespace, l.s.set, uaerospike.CalculateKeySourceInternal(&c.parent, c.output/uint32(batch))) //nolint:gosec // a batch size fits
		if err != nil {
			continue
		}

		entries = append(entries, aerospike.NewBatchReadOps(readPolicy, key,
			aerospike.ListGetByIndexOp(l.s.fieldUtxos, int(c.output)%batch, aerospike.ListReturnTypeValue)))
		asked = append(asked, i)
	}

	if len(entries) > 0 {
		l.judge.Reads("slot_spender", len(entries))

		if err := l.laneBatch(l.ctx, entries, l.boundedRead); err == nil {
			for k, r := range entries {
				if br := r.BatchRec(); br.Err == nil && br.Record != nil {
					checks[asked[k]].entry = spentEntry(br.Record.Bins[l.s.fieldUtxos])
					checks[asked[k]].spender = spenderOfEntry(checks[asked[k]].entry)
				}
			}
		}
	}

	spenders := make([]aerospike.BatchRecordIfc, 0, len(checks))
	checked := make([]*laneSlotCheck, 0, len(checks))

	for i := range checks {
		c := &checks[i]

		if c.spender == nil {
			l.judge.SlotChecks(lanereader.SlotCheckUnread, 1)

			continue
		}

		key, err := aerospike.NewKey(l.s.namespace, l.s.set, uaerospike.CalculateKeySourceInternal(c.spender, 0))
		if err != nil {
			l.judge.SlotChecks(lanereader.SlotCheckUnread, 1)

			continue
		}

		// Only whether the record owes this input's move, by its index or the mark of every input, not
		// its whole owed list, which can near 1 MiB and is read again for each of its parents.
		ops := []*aerospike.Operation{aerospike.GetBinOp(binLanePos)}
		if c.entry != nil {
			ops = append(ops, aerospike.ListGetByValueListOp(binSlotMovesOwed,
				[]interface{}{int(binary.LittleEndian.Uint32(c.entry[2*chainhash.HashSize:])), fields.SlotMovesOwedEveryInput},
				aerospike.ListReturnTypeCount))
		}

		spenders = append(spenders, aerospike.NewBatchReadOps(readPolicy, key, ops...))
		checked = append(checked, c)
	}

	if len(spenders) == 0 {
		return
	}

	// The first read may have outlived its bound or spent the pass's budget.
	if l.overBudget() || l.s.lanePageReadsStale.Load() > 0 {
		l.judge.SlotChecks(lanereader.SlotCheckUnread, len(spenders))

		return
	}

	l.judge.Reads("spender_record", len(spenders))

	if err := l.laneBatch(l.ctx, spenders, l.boundedRead); err != nil {
		l.judge.SlotChecks(lanereader.SlotCheckUnread, len(spenders))

		return
	}

	var owed []OwedSlot

	for k, r := range spenders {
		br := r.BatchRec()
		c := checked[k]

		var aErr aerospike.Error

		switch {
		case br.Err != nil && errors.As(br.Err, &aErr) && aErr.Matches(types.KEY_NOT_FOUND_ERROR):
			l.judge.SlotChecks(lanereader.SlotCheckNoRecord, 1)
		case br.Err != nil || br.Record == nil:
			l.judge.SlotChecks(lanereader.SlotCheckUnread, 1)
		default:
			switch own := binLanePosition(br.Record.Bins[binLanePos]); {
			case own == c.pos:
				l.judge.SlotChecks(lanereader.SlotCheckMatch, 1)
			case own == lane.None:
				l.judge.SlotChecks(lanereader.SlotCheckNoPosition, 1)
			case c.entry != nil && owesInput(br.Record.Bins[binSlotMovesOwed]):
				l.judge.SlotChecks(lanereader.SlotCheckOwed, 1)

				owed = append(owed, OwedSlot{Parent: c.parent, Output: c.output, Entry: c.entry, From: c.pos, To: own})
			default:
				l.judge.SlotChecks(lanereader.SlotCheckMismatch, 1)
			}
		}
	}

	l.moveOwed(owed)
}

// moveOwed moves the owed slots checkUnminedSlots found, within lanePageReadTimeout, unless the
// pass's budget is spent or a read outlives its bound; the slots stay owed for a later pass. The
// store counts each move.
func (l *laneShadow) moveOwed(owed []OwedSlot) {
	if len(owed) == 0 || l.s.moveOwedSlots == nil || l.overBudget() || l.s.lanePageReadsStale.Load() > 0 {
		return
	}

	parent := l.s.ctx
	if parent == nil {
		parent = context.Background()
	}

	ctx, cancel := context.WithTimeout(parent, lanePageReadTimeout)
	defer cancel()

	if err := l.s.moveOwedSlots(ctx, owed); err != nil {
		l.s.logger.Warnf("[pruner] lane rule: %d owed slot moves not all made, a later pass tries again: %v", len(owed), err)
	}
}

// owesInput reports whether the record read counted the checked input in its slotMovesOwed bin.
func owesInput(count interface{}) bool {
	n, ok := count.(int)

	return ok && n > 0
}

// binLanePosition decodes a record's lanePos bin, lane.None when absent or not an integer.
func binLanePosition(v interface{}) uint64 {
	var p uint64

	switch t := v.(type) {
	case int:
		p = lane.FromSigned(int64(t))
	case int64:
		p = lane.FromSigned(t)
	default:
		return lane.None
	}

	if lane.CheckPosition(p) != nil {
		return lane.None
	}

	return p
}

// appendSlotPositions appends the spenders of one record's spent outputs: spent is the record's
// spentUtxos bin, positions its spendLanePos bin, eight bytes per output, zero for none, and
// firstOutput the transaction's index of the record's first output.
//
// Every spend adds one to spentUtxos and, when it carries a position, writes it into the output's
// slot in the same record write; an unspend takes both back, and a freeze touches neither. So each
// valid slot is a spender with its position, and spentUtxos less those is the number of spenders with
// none. Those cannot be told from unspent outputs without the utxos bin, so they are appended as one
// spender with no position, at the record's first slot without a valid position: no spender with no
// position sits before it.
//
// ok is false, and the record cannot be judged settled, when spentUtxos is absent or not an integer,
// or holds fewer spenders than the valid slots. A positions bin that is not a whole number of
// positions gives every spender no position.
func appendSlotPositions(dst []lanereader.PruneSpender, firstOutput uint32, spent, positions interface{}) (_ []lanereader.PruneSpender, ok bool) {
	var count int

	switch t := spent.(type) {
	case int:
		count = t
	case int64:
		count = int(t)
	default:
		return dst, false
	}

	pos, _ := positions.([]byte)
	if len(pos)%lane.PositionSize != 0 {
		pos = nil
	}

	gap := -1 // where in dst the first slot without a valid position falls
	valid := 0

	for i := 0; i < len(pos); i += lane.PositionSize {
		p := binary.LittleEndian.Uint64(pos[i:])
		if p == lane.None || lane.CheckSpenderPosition(p) != nil {
			if gap < 0 {
				gap = len(dst)
			}

			continue
		}

		dst = append(dst, lanereader.PruneSpender{Output: firstOutput + uint32(i/lane.PositionSize), Pos: p}) //nolint:gosec // an output index fits
		valid++
	}

	switch {
	case valid > count:
		return dst, false
	case valid < count:
		if gap < 0 {
			gap = len(dst)
		}

		dst = append(dst, lanereader.PruneSpender{})
		copy(dst[gap+1:], dst[gap:])
		dst[gap] = lanereader.PruneSpender{Output: lanereader.UnknownOutput, Pos: lane.None}
	}

	return dst, true
}
