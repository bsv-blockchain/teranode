package lanereader

import (
	"fmt"
	"strings"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// The pruner's lane rule. At utxostore_laneMigration shadow it is judged beside today's rule and
// only counted (teranode_lane_pruner_verdicts_total): the store deletes or keeps what today's rule
// says. At rows and lanes the Aerospike store makes it a second gate: a record today deletes goes
// only when the lane rule deletes it too, except a conflict loser, which today's rule alone decides
// at rows (PruneVerdict.Fate says what it does with each) and which JudgeLoser decides at lanes. The utxoset store counts it on its journal rows at
// shadow; at lanes it deletes an identity row on the rule alone, judging the transaction's own
// position (Retire).
//
// The rule: a parent may be deleted when its own lane position and every spender's position are
// settled, meaning a row of a main-chain block at least the lane depth deep takes it, or it is below
// its lane's floor, which only holds positions that deep. The lane depth (settings.LaneDepth) is the
// one the index folds at: the larger of the UTXO store retention and the coinbase maturity, 288 at
// the default retention. Take parent P at lane 7 position 500, spent by C at lane 9 position 40, with
// the tip at 1,500. Block 1,150 took P and block 1,190 took C: both are more than 288 deep, so P may
// go. Had block 1,250 taken C, C would be 250 deep: P stays, counted spender_shallow. Had only a fork block
// taken C, P stays, counted spender_off_chain.
//
// The rule fails safe: a position missing from the parent or a slot, an index not loaded yet, a
// position below everything the index saw of its lane (IndexSnapshot.BeforeStart), or a main chain
// holding blocks with no rows (which may hold a position no row takes) all mean keep, counted as
// cannot_judge with the reason. One case reads as unmined instead: a position a block just below
// the index's first loaded block took, inside the range of a loaded row that left it untaken. It
// still means keep, but spender_unmined near the index's start can be such a load artefact.

// The stores the pruner judges, the store label. PruneStoreUtxosetIdentity is the utxoset store's
// retirement of its identity rows at utxostore_laneMigration lanes (PruneJudge.Retire), counted
// apart from its journal rows, which it judges only at shadow.
const (
	PruneStoreUtxoset         = "utxoset"
	PruneStoreAerospike       = "aerospike"
	PruneStoreUtxosetIdentity = "utxoset_identity"
)

// Today's decision, the today label. PruneKeepUndo is a utxoset journal row today carries forward
// only as the undo copy a reorg inside the journal retention may need, because its spender is mined:
// the parent check is not why it is kept, so it is counted apart from PruneKeep.
const (
	PruneDelete   = "delete"
	PruneKeep     = "keep"
	PruneKeepUndo = "keep_undo"
)

// PruneToday is today's decision on a candidate: the only one acted on at shadow, and at rows and
// lanes the first of the two gates on a delete (PruneVerdict.Fate).
type PruneToday uint8

// Today's decisions, named by todayNames.
const (
	TodayDelete PruneToday = iota
	TodayKeep
	TodayKeepUndo
)

var todayNames = [3]string{PruneDelete, PruneKeep, PruneKeepUndo}

// The lane rule's answer, the lanes label: PruneDelete, PruneKeep, or PruneCannotJudge, which keeps
// too.
const PruneCannotJudge = "cannot_judge"

// Reasons, the reason label. ReasonSettled goes with lanes=delete; the next eight with lanes=keep,
// the first seven naming the first position found unsettled; the last six with lanes=cannot_judge.
const (
	ReasonSettled = "settled"

	ReasonParentUnmined   = "parent_unmined"
	ReasonParentOffChain  = "parent_off_chain"
	ReasonParentShallow   = "parent_shallow"
	ReasonSpenderUnmined  = "spender_unmined"
	ReasonSpenderOffChain = "spender_off_chain"
	ReasonSpenderShallow  = "spender_shallow"
	ReasonConflicting     = "conflicting"
	// ReasonUnarchived, with lanes=keep, is a transaction whose own position is settled but whose
	// block is above the height the pruner prunes at, which with the default pruner trigger means
	// the block persister may not have archived it yet (PruneJudge.Retire).
	ReasonUnarchived = "unarchived"

	ReasonNoPosition    = "no_position"
	ReasonNotReady      = "not_ready"
	ReasonNotLoaded     = "not_loaded"
	ReasonNoRows        = "no_rows"
	ReasonSpenderUnread = "spender_unread"
	// ReasonCoinbase is a coinbase parent with a valid position outside the coinbase lane that no
	// loaded row or the floor takes: one stored before coinbases took the coinbase lane, or one an
	// older seeder imported. The mined step does not list such a position, so the rule cannot say it is
	// unmined. It keeps, as any cannot_judge does.
	ReasonCoinbase = "coinbase"
)

// Disagreement directions, for the log.
const (
	directionTodayOnly = "today_deletes_lanes_keeps"
	directionLanesOnly = "lanes_deletes_today_keeps"
)

// PruneSpender is one spent output's spender as its slot names it.
type PruneSpender struct {
	// Hash is the spender's txid, where the store reads it; zero on Aerospike, whose rule reads only
	// the slot positions, so the log names the spender by Output.
	Hash chainhash.Hash
	// Output is the parent's output the spender spent, UnknownOutput when the store cannot say which.
	Output uint32
	// Pos is the spender's packed lane position the slot holds, lane.None for none.
	Pos uint64
}

// UnknownOutput is a PruneSpender's Output when the store knows a spender with no position exists
// but not which output it spent.
const UnknownOutput = ^uint32(0)

// name names the spender in the disagreement log: its txid where the store read it, else its output.
func (s PruneSpender) name() string {
	switch {
	case s.Hash != chainhash.Hash{}:
		return s.Hash.String()
	case s.Output == UnknownOutput:
		return "an output with no position"
	default:
		return fmt.Sprintf("output %d", s.Output)
	}
}

// PruneCandidate is one record today's pruner decided on: the parent and the spender of every spent
// output it holds. A record whose outputs are spread over several (Aerospike's paged records) is one
// candidate with every record's slots.
type PruneCandidate struct {
	Parent chainhash.Hash
	// ParentPos is the parent's own packed lane position, lane.None for none.
	ParentPos uint64
	Spenders  []PruneSpender
	// Conflicting is a conflict loser, which today deletes by its delete-at height and the lane rule
	// keeps, since no main-chain block takes it (at lanes the Aerospike store judges it with JudgeLoser).
	Conflicting bool
	// Coinbase is a coinbase parent, for the parent's ReasonCoinbase (see position).
	Coinbase bool
	// Unread is set when some of the parent's slots could not be read, such as an Aerospike page
	// another worker deleted first: the lane rule cannot say every spender is settled.
	Unread bool
}

// PruneVerdict is the lane rule's answer for one candidate.
type PruneVerdict struct {
	Lanes  string
	Reason string
}

// PruneFate is what a store that gates on the lane rule (Aerospike) does, at utxostore_laneMigration
// rows and lanes, with a parent today's rule deletes, once the lane rule has judged it (PruneVerdict.Fate).
type PruneFate uint8

const (
	// FateDelete: both rules delete the parent.
	FateDelete PruneFate = iota
	// FateRetry: the lane rule cannot judge the parent for a reason that passes (not_ready,
	// not_loaded, no_rows, spender_unread). The store keeps it and writes nothing; its delete height
	// is still due, so the next pass judges it again.
	FateRetry
	// FatePushBack: the lane rule keeps the parent, or cannot judge it for a reason that does not pass
	// (no_position, coinbase, both faults once every record carries a position). The store keeps it
	// and moves its delete height back by the lane depth.
	FatePushBack
)

// Fate is what v means for a parent today's rule deletes at utxostore_laneMigration rows. A conflict
// loser follows today's rule alone there: the lane rule keeps one for good, since no main-chain block
// takes it, and today deletes it at the delete height setConflicting gave it. At lanes the store
// judges a loser with JudgeLoser instead. A zero verdict, from a nil judge, is a retry.
func (v PruneVerdict) Fate(conflicting bool) PruneFate {
	switch {
	case conflicting, v.Lanes == PruneDelete:
		return FateDelete
	case v.Lanes == PruneKeep, v.Reason == ReasonNoPosition, v.Reason == ReasonCoinbase:
		return FatePushBack
	default:
		return FateRetry
	}
}

// What became of a push-back, the outcome label of teranode_lane_pruner_pushbacks_total.
const (
	// PushbackWould: a parent today deletes that the lane rule keeps, at shadow or on a dry run
	// (pruner_skipDeletions) at rows and lanes, so nothing is written.
	PushbackWould = "would_push"
	// PushbackIndexBehind: a parent the lane rule keeps, judged against an index whose tip is below
	// the height the pruner prunes at. Its keep may be the lag, so nothing is written and the next
	// pass judges it again.
	PushbackIndexBehind = "index_behind"
	// PushbackPushed: the delete height was moved back.
	PushbackPushed = "pushed"
	// PushbackChanged: the record's delete height was cleared or moved since the pruner's query read
	// it (an unspend, a new spend, a preservation), so the push-back wrote nothing.
	PushbackChanged = "changed"
	// PushbackGone: the record no longer exists.
	PushbackGone = "gone"
	// PushbackFailed: the write failed; the delete height is still due, so the next pass judges the
	// record again.
	PushbackFailed = "failed"
)

// pruneReason indexes reasonNames, so a verdict is counted in an array, not a map of strings.
type pruneReason uint8

const (
	reasonSettled pruneReason = iota
	// The six reasons a position is unsettled, the parent's three then the spender's three, in the
	// order unmined, off chain, shallow: unsettledBase(who) plus the kind.
	reasonParentUnmined
	reasonParentOffChain
	reasonParentShallow
	reasonSpenderUnmined
	reasonSpenderOffChain
	reasonSpenderShallow
	reasonConflicting
	reasonUnarchived
	reasonNoPosition
	reasonNotReady
	reasonNotLoaded
	reasonNoRows
	reasonSpenderUnread
	reasonCoinbase
	numReasons
	// reasonNone is a settled position.
	reasonNone pruneReason = 255
)

var reasonNames = [numReasons]string{
	ReasonSettled, ReasonParentUnmined, ReasonParentOffChain, ReasonParentShallow, ReasonSpenderUnmined,
	ReasonSpenderOffChain, ReasonSpenderShallow, ReasonConflicting, ReasonUnarchived, ReasonNoPosition, ReasonNotReady,
	ReasonNotLoaded, ReasonNoRows, ReasonSpenderUnread, ReasonCoinbase,
}

// The unsettled kinds, added to unsettledBase.
const (
	kindUnmined pruneReason = iota
	kindOffChain
	kindShallow
)

func unsettledBase(spender bool) pruneReason {
	if spender {
		return reasonSpenderUnmined
	}

	return reasonParentUnmined
}

func (r pruneReason) cannotJudge() bool { return r >= reasonNoPosition }

// The lanes label's index: delete, keep, cannot_judge.
const (
	lanesDelete = iota
	lanesKeep
	lanesCannot
)

var lanesNames = [3]string{PruneDelete, PruneKeep, PruneCannotJudge}

// pruneDecider is the position that decided a verdict, for the disagreement log.
type pruneDecider struct {
	who string
	// spender is the spender that decided, nil for the parent.
	spender *PruneSpender
	pos     uint64
	answer  lane.Answer
}

// name names who decided, for the log: a settled verdict has no decider.
func (d pruneDecider) name(c *PruneCandidate) string {
	switch {
	case d.who == "":
		return chainhash.Hash{}.String()
	case d.spender == nil:
		return c.Parent.String()
	default:
		return d.spender.name()
	}
}

// PruneJudge judges one batch of pruning decisions against one snapshot of the index, so a batch is
// judged against one chain. It counts locally and adds to the metrics in Done; it is not safe for use
// by more than one goroutine. A nil PruneJudge, as Reader.PruneJudge returns at off, does nothing.
type PruneJudge struct {
	r     *Reader
	store string
	snap  *lane.IndexSnapshot
	// depth is the lane depth the index folds at; a row's block this deep or deeper is settled.
	depth uint32
	// noRows is whether the main chain holds a loaded block with no rows.
	noRows bool

	// verdicts counts by today, lanes and reason.
	verdicts [3][3][numReasons]uint64
	vias     [4]uint64
	// checkpointSpenders counts spenders taken as settled by lane.CheckpointSpender, a lookup that
	// needs no index.
	checkpointSpenders uint64
	reads              map[string]uint64
	unjudged           map[string]uint64
	slotChecks         map[string]uint64
	pushbacks          map[[2]string]uint64
	// elapsed is the time the store reported in the lane rule (Time).
	elapsed time.Duration
	// gateKeys are the disagreement log's keys for this store, today-only then lanes-only.
	gateKeys [2]string
}

// PruneJudge returns a judge for one batch of store's pruning decisions, at the Reader's lane depth
// (FoldDepth), against the index's newest snapshot. It returns nil on a nil Reader, so at off a store
// that asks gets nil and does nothing more.
func (r *Reader) PruneJudge(store string) *PruneJudge {
	if r == nil {
		return nil
	}

	initPruneMetrics()

	start := time.Now()

	j := &PruneJudge{r: r, store: store, snap: r.Snapshot(), depth: r.foldDepth,
		gateKeys: [2]string{"pruner/" + store + "/" + directionTodayOnly, "pruner/" + store + "/" + directionLanesOnly}}

	if j.snap != nil {
		j.noRows = j.snap.MainBlocksWithoutRows() > 0
	}

	j.Time(start)

	return j
}

// Depth is the depth at which the judge calls a row's block settled, 0 on a nil judge.
func (j *PruneJudge) Depth() uint32 {
	if j == nil {
		return 0
	}

	return j.depth
}

// Refresh judges against the index's newest snapshot from here on. A store calls it before its
// first Judge when time has passed since it made the judge, so the verdicts see the newest tip.
func (j *PruneJudge) Refresh() {
	if j == nil {
		return
	}

	if snap := j.r.Snapshot(); snap != nil {
		j.snap = snap
		j.noRows = snap.MainBlocksWithoutRows() > 0
	}
}

// Behind reports whether the judge's snapshot is missing or its tip is below height, the height the
// pruner prunes at. A keep judged against such a snapshot may be the index's lag rather than the
// chain's state: a spender mined in a block the index has not loaded yet reads unmined or shallow.
// A settled verdict is not affected: a block at least the rule's depth below the snapshot's tip is at
// least that deep below any later tip of the same chain.
func (j *PruneJudge) Behind(height uint32) bool {
	return j != nil && (j.snap == nil || j.snap.TipHeight() < height)
}

// Judge answers c by the lane rule, counts the answer beside today's decision, and logs the first
// disagreements of each direction. today is today's decision. Its callers run at shadow, where the
// store acts on today's decision alone. It reads no clock except to rate-limit a disagreement's log
// line: the store times each batch it judges, the decoding of the candidates included (Time).
func (j *PruneJudge) Judge(today PruneToday, c *PruneCandidate) PruneVerdict {
	v, _ := j.JudgeSpender(today, c)

	return v
}

// JudgeSpender is Judge that also returns the spender that kept the parent when the reason is
// spender_unmined, nil otherwise; it points into c.Spenders. A store may check that its slot names
// the spender record's own position (SlotChecks): a slot left at a position its spender burned when
// two validators raced keeps the parent for good, since no block ever takes it.
func (j *PruneJudge) JudgeSpender(today PruneToday, c *PruneCandidate) (PruneVerdict, *PruneSpender) {
	v, spender, lanes, d := j.verdict(today, c)

	switch {
	case today == TodayDelete && lanes == lanesKeep:
		j.logDisagreement(0, c, v, d)
	case today == TodayKeep && lanes == lanesDelete:
		j.logDisagreement(1, c, v, d)
	}

	return v, spender
}

// Decide is JudgeSpender without the disagreement log, for a store where the lane rule decides and
// there is no old decision to disagree with. The Aerospike store calls it at rows and lanes and acts
// on the answer (PruneVerdict.Fate). It counts the verdict beside today as JudgeSpender does, so the
// counter and its today label do not change.
func (j *PruneJudge) Decide(today PruneToday, c *PruneCandidate) (PruneVerdict, *PruneSpender) {
	v, spender, _, _ := j.verdict(today, c)

	return v, spender
}

// verdict runs the lane rule on c and counts it beside today. It returns the verdict, the spender
// JudgeSpender returns, and the rule's lanes index and decider, which JudgeSpender needs to log a
// disagreement.
func (j *PruneJudge) verdict(today PruneToday, c *PruneCandidate) (PruneVerdict, *PruneSpender, int, pruneDecider) {
	if j == nil {
		return PruneVerdict{}, nil, lanesCannot, pruneDecider{}
	}

	lanes, reason, d := j.decide(c)

	j.verdicts[today][lanes][reason]++

	v := PruneVerdict{Lanes: lanesNames[lanes], Reason: reasonNames[reason]}

	if reason == reasonSpenderUnmined {
		return v, d.spender, lanes, d
	}

	return v, nil, lanes, d
}

// decide is the lane rule: the lanes index, the reason and the position that decided.
func (j *PruneJudge) decide(c *PruneCandidate) (int, pruneReason, pruneDecider) {
	if j.snap == nil {
		return lanesCannot, reasonNotReady, pruneDecider{}
	}

	var (
		keep, cannot     = reasonNone, reasonNone
		keepBy, cannotBy pruneDecider
	)

	// s is the spender judged; the parent's verdict passes nil.
	judge := func(s *PruneSpender, pos uint64, coinbase bool) {
		reason, a := j.position(s != nil, pos, coinbase)
		who := whoName(s != nil)

		switch {
		case reason == reasonNone:
		case reason.cannotJudge():
			if cannot == reasonNone {
				cannot, cannotBy = reason, pruneDecider{who, s, pos, a}
			}
		default:
			if keep == reasonNone {
				keep, keepBy = reason, pruneDecider{who, s, pos, a}
			}
		}
	}

	judge(nil, c.ParentPos, c.Coinbase)

	if c.Conflicting && (keep == reasonParentUnmined || keep == reasonParentOffChain) {
		keep = reasonConflicting
	}

	var last uint64

	for i := range c.Spenders {
		// A keep is certain once one position is unsettled, so the rest are not looked up.
		if keep != reasonNone {
			break
		}

		// One spender often takes several outputs, and its slots sit together.
		if i > 0 && c.Spenders[i].Pos == last && lane.Valid(last) {
			continue
		}

		last = c.Spenders[i].Pos
		judge(&c.Spenders[i], c.Spenders[i].Pos, false)
	}

	switch {
	case keep != reasonNone:
		return lanesKeep, keep, keepBy
	case cannot != reasonNone:
		return lanesCannot, cannot, cannotBy
	case c.Unread:
		return lanesCannot, reasonSpenderUnread, pruneDecider{}
	default:
		return lanesDelete, reasonSettled, pruneDecider{}
	}
}

// LoserFate is what a store that gates on the lane rule does, at utxostore_laneMigration lanes, with
// a conflict loser whose delete height is due (PruneJudge.JudgeLoser).
type LoserFate uint8

const (
	// LoserRetry: the rule cannot say, so the store writes nothing and judges the loser again.
	LoserRetry LoserFate = iota
	// LoserKeep: a block took the loser's position, so an unresolved conflict or a fork holds it. The
	// store keeps it and moves its delete height back by the lane depth.
	LoserKeep
	// LoserRemove: no block the index holds took the loser's position and nothing hides the answer.
	LoserRemove
)

// JudgeLoser judges a conflict loser's own lane position at the height the pruner prunes at. It
// removes a position read as unmined, keeps one a block took (settled, shallow or off the main
// chain), and retries on a reason that cannot be judged, on no snapshot, and on any answer of a
// snapshot that is Behind(height). It counts the verdict as
// Decide counts a conflicting parent's, with today=delete and lanes=delete for a removal. A nil
// PruneJudge answers retry.
func (j *PruneJudge) JudgeLoser(pos uint64, height uint32) (LoserFate, PruneVerdict) {
	if j == nil {
		return LoserRetry, PruneVerdict{}
	}

	fate, lanes, reason := j.loser(pos, height)

	j.verdicts[TodayDelete][lanes][reason]++

	return fate, PruneVerdict{Lanes: lanesNames[lanes], Reason: reasonNames[reason]}
}

// loser is JudgeLoser's rule: the fate, the lanes index and the reason.
func (j *PruneJudge) loser(pos uint64, height uint32) (LoserFate, int, pruneReason) {
	if j.snap == nil {
		return LoserRetry, lanesCannot, reasonNotReady
	}

	var (
		fate   LoserFate
		lanes  int
		reason pruneReason
	)

	// Only the unmined reason removes: a reason this does not name is judged again.
	switch taken, _ := j.position(false, pos, false); {
	case taken == reasonNone:
		fate, lanes, reason = LoserKeep, lanesKeep, reasonSettled
	case taken == reasonParentShallow:
		fate, lanes, reason = LoserKeep, lanesKeep, taken
	case taken == reasonParentOffChain:
		fate, lanes, reason = LoserKeep, lanesKeep, reasonConflicting
	case taken == reasonParentUnmined:
		fate, lanes, reason = LoserRemove, lanesDelete, reasonConflicting
	default:
		return LoserRetry, lanesCannot, taken
	}

	if j.Behind(height) {
		return LoserRetry, lanesKeep, reason
	}

	return fate, lanes, reason
}

// Retire judges whether the utxoset store may delete a transaction's identity row at
// utxostore_laneMigration lanes, where nothing marks the row mined. pos is the transaction's own
// position, coinbase its coinbase flag, height the height the pruner prunes at. The row may go when
// pos is settled, as the rule judges a parent's own position, and the block that took it is at or
// below height. With pruner_block_trigger=OnBlockPersisted, the default, that height follows the
// blocks the block persister has archived; with OnBlockMined it follows mined blocks and promises no
// archive. A row's block is its height, and a floor
// holds only blocks at or below the index's anchor, so a floor answer needs the anchor at or below
// height. Every other answer keeps the row, the parent reasons naming the transaction's own
// position.
//
// The verdict is counted with today=keep, since today's body carry keeps every waiting row it reads,
// and is never logged as a disagreement: here the lane rule decides alone.
func (j *PruneJudge) Retire(pos uint64, coinbase bool, height uint32) PruneVerdict {
	if j == nil {
		return PruneVerdict{}
	}

	lanes, reason := j.retire(pos, coinbase, height)

	j.verdicts[TodayKeep][lanes][reason]++

	return PruneVerdict{Lanes: lanesNames[lanes], Reason: reasonNames[reason]}
}

// retire is Retire's rule: the lanes index and the reason.
func (j *PruneJudge) retire(pos uint64, coinbase bool, height uint32) (int, pruneReason) {
	if j.snap == nil {
		return lanesCannot, reasonNotReady
	}

	reason, a := j.position(false, pos, coinbase)

	switch {
	case reason == reasonNone:
	case reason.cannotJudge():
		return lanesCannot, reason
	default:
		return lanesKeep, reason
	}

	switch a.Via {
	case lane.ViaRow:
		if a.Height > height {
			return lanesKeep, reasonUnarchived
		}
	case lane.ViaFloor:
		// An index that has folded nothing has no anchor to bound its floors by.
		if anchor := j.snap.AnchorHeight(); anchor == 0 || anchor > height {
			return lanesKeep, reasonUnarchived
		}
	}

	return lanesDelete, reasonSettled
}

func whoName(spender bool) string {
	if spender {
		return "spender"
	}

	return "parent"
}

// position judges one position: reasonNone when settled, else why it is not or cannot be judged.
// coinbase is set for a coinbase parent: a valid position outside the coinbase lane that no row
// or the floor takes, on or off the main chain, is answered reasonCoinbase rather than unmined.
func (j *PruneJudge) position(spender bool, pos uint64, coinbase bool) (pruneReason, lane.Answer) {
	// A spender quick validation stored no record for, in a block at or below the highest
	// checkpoint, which cannot be reorged (lane.CheckpointSpender).
	if spender && pos == lane.CheckpointSpender {
		j.checkpointSpenders++
		return reasonNone, lane.Answer{}
	}

	if !lane.Valid(pos) {
		return reasonNoPosition, lane.Answer{}
	}

	a := j.snap.Main().Lookup(pos)
	j.vias[a.Via]++

	switch a.Via {
	case lane.ViaUnread:
		// A row spilled past the index's budget was not in memory (its read queued or failed).
		return reasonNotLoaded, a
	case lane.ViaFloor:
		// The floor holds only positions of blocks at least the fold depth deep, the rule's depth.
		return reasonNone, a
	case lane.ViaRow:
		if tip := j.snap.TipHeight(); a.Height <= tip && tip-a.Height >= j.depth {
			return reasonNone, a
		}

		return unsettledBase(spender) + kindShallow, a
	}

	switch _, _, ok, judged := j.snap.OffMainTaker(pos); {
	case ok:
		return unsettledBase(spender) + kindOffChain, a
	case !judged:
		// No row on the main chain took pos, and a fork block's spilled row was not in memory (its read queued or failed).
		j.vias[lane.ViaNone]--
		j.vias[lane.ViaUnread]++
		a.Via = lane.ViaUnread

		return reasonNotLoaded, a
	}

	if UnjudgedCoinbase(coinbase, pos) {
		return reasonCoinbase, a
	}

	if j.snap.BeforeStart(pos) {
		return reasonNotLoaded, a
	}

	if j.noRows {
		return reasonNoRows, a
	}

	return unsettledBase(spender) + kindUnmined, a
}

// Reads counts n extra reads of kind the lane rule needed, beyond what today's pruner reads.
func (j *PruneJudge) Reads(kind string, n int) {
	if j == nil || n <= 0 {
		return
	}

	if j.reads == nil {
		j.reads = map[string]uint64{}
	}

	j.reads[kind] += uint64(n) //nolint:gosec // n is positive
}

// What a store found when it checked an unmined spender's slot against the spender's record
// (SlotChecks).
const (
	// SlotCheckMatch: the spender's record holds the position its slot names.
	SlotCheckMatch = "match"
	// SlotCheckMismatch: the spender's record holds another position, so the slot names one its
	// spender burned, and lists no owed move for it. Counted, never repaired.
	SlotCheckMismatch = "mismatch"
	// SlotCheckOwed: the spender's record holds another position and lists the slot's input among
	// the slot moves its create recorded as owed, so the pruner moves the slot to the record's
	// position.
	SlotCheckOwed = "owed"
	// SlotCheckNoRecord: the slot's spender has no record.
	SlotCheckNoRecord = "no_record"
	// SlotCheckNoPosition: the spender's record holds no position, as one written before lane
	// positions does.
	SlotCheckNoPosition = "no_position"
	// SlotCheckUnread: the slot's spender or its record could not be read.
	SlotCheckUnread = "unread"
	// SlotCheckParentDeleted: today's rule deleted the parent before the check, so the slot's spender
	// was not read. At shadow this is most spender_unmined verdicts: a parent today deletes at its
	// delete-at height whatever its slots say.
	SlotCheckParentDeleted = "parent_deleted"
)

// SlotChecks counts n checks of an unmined spender's slot against its record, by outcome.
func (j *PruneJudge) SlotChecks(outcome string, n int) {
	if j == nil || n <= 0 {
		return
	}

	if j.slotChecks == nil {
		j.slotChecks = map[string]uint64{}
	}

	j.slotChecks[outcome] += uint64(n) //nolint:gosec // n is positive
}

// Pushbacks counts n parents the lane rule keeps for reason, by what became of their push-back
// (the Pushback outcomes).
func (j *PruneJudge) Pushbacks(reason, outcome string, n int) {
	if j == nil || n <= 0 {
		return
	}

	if j.pushbacks == nil {
		j.pushbacks = map[[2]string]uint64{}
	}

	j.pushbacks[[2]string{reason, outcome}] += uint64(n) //nolint:gosec // n is positive
}

// Unjudged counts n records today decided on that the lane rule did not judge, by reason.
func (j *PruneJudge) Unjudged(reason string, n int) {
	if j == nil || n <= 0 {
		return
	}

	if j.unjudged == nil {
		j.unjudged = map[string]uint64{}
	}

	j.unjudged[reason] += uint64(n) //nolint:gosec // n is positive
}

// Time adds the time since start to the time spent in the lane rule. A store calls it around each
// stretch of work it does only for the rule, its reads excluded. That work does no I/O, so
// teranode_lane_pruner_judge_seconds_total, a wall time, approximates the CPU the rule adds.
func (j *PruneJudge) Time(start time.Time) {
	if j != nil {
		j.elapsed += time.Since(start)
	}
}

// Ready reports whether the judge has a snapshot of the index to judge against. Before the index's
// first snapshot every verdict is not_ready, so a store reads nothing extra for the rule.
func (j *PruneJudge) Ready() bool {
	return j != nil && j.snap != nil
}

// Elapsed is the time the judge has spent in the lane rule so far, not counting reads.
func (j *PruneJudge) Elapsed() time.Duration {
	if j == nil {
		return 0
	}

	return j.elapsed
}

// Done adds the batch's counts to the metrics. A judge is done once.
func (j *PruneJudge) Done() {
	if j == nil {
		return
	}

	for today, byLanes := range j.verdicts {
		for lanes, byReason := range byLanes {
			for reason, n := range byReason {
				if n > 0 {
					prometheusLanePrunerVerdicts.WithLabelValues(j.store, todayNames[today], lanesNames[lanes], reasonNames[reason]).Add(float64(n))
				}
			}
		}
	}

	for via, n := range j.vias {
		if n > 0 {
			prometheusLanePrunerLookups.WithLabelValues(j.store, lane.Via(via).String()).Add(float64(n)) //nolint:gosec // via is 0 to 3
		}
	}

	if j.checkpointSpenders > 0 {
		prometheusLanePrunerLookups.WithLabelValues(j.store, lanePrunerViaCheckpoint).Add(float64(j.checkpointSpenders))
	}

	for kind, n := range j.reads {
		prometheusLanePrunerReads.WithLabelValues(j.store, kind).Add(float64(n))
	}

	for reason, n := range j.unjudged {
		prometheusLanePrunerUnjudged.WithLabelValues(j.store, reason).Add(float64(n))
	}

	for outcome, n := range j.slotChecks {
		prometheusLanePrunerSlotChecks.WithLabelValues(j.store, outcome).Add(float64(n))
	}

	for key, n := range j.pushbacks {
		prometheusLanePrunerPushbacks.WithLabelValues(j.store, key[0], key[1]).Add(float64(n))
	}

	prometheusLanePrunerSeconds.WithLabelValues(j.store).Add(j.elapsed.Seconds())
}

// logDisagreement logs one disagreement, the first disagreementsLogged of each store and direction
// and then one a minute.
func (j *PruneJudge) logDisagreement(which int, c *PruneCandidate, v PruneVerdict, d pruneDecider) {
	n, ok := j.r.disagree.admit(j.gateKeys[which])
	if !ok {
		return
	}

	direction := [2]string{directionTodayOnly, directionLanesOnly}[which]

	pl, pp := lane.Unpack(c.ParentPos)
	dl, dp := lane.Unpack(d.pos)

	var spenders strings.Builder

	for i, s := range c.Spenders {
		if i == 4 {
			fmt.Fprintf(&spenders, " and %d more", len(c.Spenders)-i)

			break
		}

		sl, sp := lane.Unpack(s.Pos)
		fmt.Fprintf(&spenders, " %s at lane %d position %d", s.name(), sl, sp)
	}

	j.r.logger.Warnf("[lanereader] pruner %s %s (log line %d): parent %s at lane %d position %d, conflicting=%t; lanes %s (%s), decided by %s %s at lane %d position %d: mined=%t via %s block %d height %d; spenders:%s; index tip %d anchor %d start %d, depth %d",
		j.store, direction, n, c.Parent.String(), pl, pp, c.Conflicting, v.Lanes, v.Reason,
		d.who, d.name(c), dl, dp, d.answer.Mined, d.answer.Via, d.answer.BlockID, d.answer.Height,
		spenders.String(), j.snap.TipHeight(), j.snap.AnchorHeight(), j.snap.StartHeight(), j.depth)
}
