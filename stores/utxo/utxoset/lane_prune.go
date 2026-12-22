package utxoset

import (
	"context"
	"fmt"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtree "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/jackc/pgx/v5"
)

// The pruner's lane rule on utxoset, at utxostore_laneMigration shadow (lanes Phase 1, task P4).
//
// utxoset has no delete-at-height sweep. A spend deletes the output's UTXO row and writes its undo
// copy, a spend_journal row naming the parent output and its spender (spending_txid). Once a journal
// partition is older than the journal retention the pruner drops it, after moving forward the rows
// whose spender still waits to be mined or was mined recently (collectCopyForward). So the
// per-record decision the lane rule is judged against is each row of a retiring partition: carried
// forward for a waiting spender is today's keep, dropped with the partition is today's delete. A row
// carried for a recently mined spender is kept as the undo copy a reorg inside the journal retention
// may need, not for the parent check, so it is counted keep_undo. The row is the parent's slot
// for that output: its lane_position is the parent's position (where the lane schema installed the
// column), and the spender's position is not on it, so the rule reads it from the spender's identity
// row, containment rows or preserved copy (teranode_lane_pruner_extra_reads_total kind position).
//
// Every row of a retiring partition is read and judged, in Go, against one snapshot of the lane index
// taken when the carried set is read, before the copy-forward moves the kept rows out and the
// partition drops. The rows today keeps are judged first: the partition is probed for the carried
// set on its ukey index, the probe the copy-forward makes, and only then is it scanned, skipping
// the rows the probe judged. They are the only rows where the lane rule can delete what today keeps,
// the direction that loses a live coin, and on mainnet the scan of a large partition can outlast the
// budget below (spend_journal_3391 did), so in scan order they could go unjudged. The judging must not slow the drops,
// so it is bounded three ways. A pass judges only when it retires a single journal partition, as it
// does at the tip once per journal partition width (288 blocks on a database created at the
// reference retention of 288; the width stays as recorded when the retention changes); a pass
// catching up a backlog judges none of them (unjudged backlog). A pass spends at most
// laneJudgePassBudget judging; an error or the budget ends a partition's judging (unjudged
// leaf_error) and the drop goes on. The rows judged before then stay in the counts, so for that
// partition the counts cover only the rows read before it stopped; its log line says how many of the
// partition's rows that is, against the statistics' live row count, and whether its kept rows were
// judged. And a partition is judged once per process, so a pass that retries a failed drop does not
// count its rows again.
//
// What this does not judge: tx_body partitions and their carry, tx_mined partitions and
// preserved_parent expiry. None of those deletes a parent's slot; each is a copy or a body whose
// retention is set by height alone.
//
// This judge runs at shadow only. At lanes the lane rule decides instead, in the body carry's read
// (retireAndCarry below), and the journal follows what it decides.

// laneJudgePassBudget bounds the time one pruner pass spends judging.
var laneJudgePassBudget = 2 * time.Minute

// laneJudgeBatch is how many journal rows one round of position reads covers; a test lowers it to
// reach the full-batch flush.
var laneJudgeBatch = 10_000

// lanePositionsSQL reads each transaction's own lane position: from its identity row, else any of its
// containment rows, else its preserved copy. Each arm is a fenced primary-key probe, the shape every
// by-txid read here has. A transaction none of them holds, or holds without a position, answers NULL.
const lanePositionsSQL = `
SELECT k.txid, COALESCE(i.lane_position, m.lane_position, p.lane_position)
  FROM unnest($1::smallint[], $2::bytea[]) AS k(leaf, txid)
  LEFT JOIN LATERAL (
       SELECT x.lane_position FROM tx_ident x
        WHERE x.leaf = k.leaf AND x.txid = k.txid
       OFFSET 0) i ON true
  LEFT JOIN LATERAL (
       SELECT x.lane_position FROM tx_mined x
        WHERE x.txid = k.txid AND x.lane_position IS NOT NULL
        LIMIT 1) m ON true
  LEFT JOIN LATERAL (
       SELECT x.lane_position FROM preserved_parent x
        WHERE x.txid = k.txid
       OFFSET 0) p ON true`

// lanePositionsQuery is the statement positions runs, lanePositionsSQL; a test swaps it to make the
// read fail.
var lanePositionsQuery = lanePositionsSQL

// laneJournalJudge judges the rows of one pruner pass's retiring journal partitions.
type laneJournalJudge struct {
	s     *Store
	judge *lanereader.PruneJudge
	// carry is today's carried set, in its order: the waiting spenders' spends first.
	carry *copyForwardSet
	// kept is the carried set, each (output key, parent, spender), true for a waiting spender's.
	kept map[carriedKey]bool
	// backlog is a pass retiring more than one journal partition, which judges none.
	backlog bool
	// deadline ends the pass's judging.
	deadline time.Time
}

// carriedKey is one carried spend: the 16-byte output key, the parent and the spender.
type carriedKey [16 + 32 + 32]byte

func newCarriedKey(ukey, parent, spender []byte) carriedKey {
	var k carriedKey

	copy(k[:16], ukey)
	copy(k[16:48], parent)
	copy(k[48:], spender)

	return k
}

// retiringJournalLeaves counts the spend_journal partitions below cutoff, the ones a pass retires.
func retiringJournalLeaves(leaves []leafState, cutoff uint32) int {
	n := 0

	for _, l := range leaves {
		if l.parent == "spend_journal" && l.leaf < cutoff {
			n++
		}
	}

	return n
}

// newLaneJournalJudge returns the pass's judge, against the index's snapshot now, with carry today's
// keep set, for a pass retiring retiring journal partitions. It returns nil at off, where no Reader
// exists.
func (s *Store) newLaneJournalJudge(carry *copyForwardSet, retiring int) *laneJournalJudge {
	// At lanes the identity rows' retirement decides what the copy-forward carries, so there is no
	// today's rule to count the lane rule beside.
	if s.laneRuleDecides() {
		return nil
	}

	j := lanereader.Current().PruneJudge(lanereader.PruneStoreUtxoset)
	if j == nil {
		return nil
	}

	l := &laneJournalJudge{s: s, judge: j, carry: carry, backlog: retiring > 1, deadline: time.Now().Add(laneJudgePassBudget)}
	if l.backlog {
		return l
	}

	l.kept = make(map[carriedKey]bool, len(carry.ukeys))
	for i := range carry.ukeys {
		l.kept[newCarriedKey(carry.ukeys[i], carry.parents[i], carry.spenders[i])] = i < carry.unmined
	}

	return l
}

// done adds the pass's counts to the metrics.
func (l *laneJournalJudge) done() {
	if l != nil {
		l.judge.Done()
	}
}

// judgeLeaf judges every row of the retiring journal partition for leaf. It never fails the pass.
func (l *laneJournalJudge) judgeLeaf(ctx context.Context, leaf uint32) {
	if l == nil {
		return
	}

	if _, seen := l.s.laneJudgedLeaves.Load(leaf); seen {
		return
	}

	switch {
	case l.backlog:
		l.judge.Unjudged("backlog", 1)

		return
	case !time.Now().Before(l.deadline):
		l.judge.Unjudged("budget", 1)

		return
	case !l.judge.Ready():
		// Every verdict would be not_ready, so the partition is not read for it.
		l.judge.Unjudged("not_ready", 1)

		return
	}

	l.s.laneJudgedLeaves.Store(leaf, struct{}{})

	ctx, cancel := context.WithDeadline(ctx, l.deadline)
	defer cancel()

	start := time.Now()
	ruleBefore := l.judge.Elapsed()

	c, err := l.judgeLeafRows(ctx, leaf)
	if err != nil {
		l.judge.Unjudged("leaf_error", 1)
		l.s.logger.Warnf("[utxoset] lane rule: journal partition %d judged %d of %s rows, %s, then stopped; the drop goes on: %v",
			leaf, c.rows, c.ofTotal(), c.keeps(), err)

		return
	}

	l.s.logger.Infof("[utxoset] lane rule: judged %d of %s rows of journal partition %d, %s, in %s, %s of it in the rule",
		c.rows, c.ofTotal(), leaf, c.keeps(), time.Since(start), l.judge.Elapsed()-ruleBefore)
}

// laneLeafCoverage is how much of one journal partition the lane rule judged.
type laneLeafCoverage struct {
	// rows is the rows judged, the kept rows included.
	rows int
	// total is the partition's live row count by the statistics, -1 when unknown.
	total int64
	// kept is the kept rows judged; keptDone is whether the probe for them finished.
	kept     int
	keptDone bool
	// probed is the carried spends the partition was probed for, counting only those whose rows were
	// judged.
	probed int
}

// ofTotal is the partition's row count with the share judged, for the log.
func (c laneLeafCoverage) ofTotal() string {
	if c.total <= 0 {
		return "an unknown number of"
	}

	return fmt.Sprintf("about %d (%.1f%%)", c.total, 100*float64(c.rows)/float64(c.total))
}

// keeps says whether the rows today keeps were judged, for the log.
func (c laneLeafCoverage) keeps() string {
	if !c.keptDone {
		return fmt.Sprintf("its kept rows not all judged (%d judged, for the first %d carried spends, before it stopped)", c.kept, c.probed)
	}

	return fmt.Sprintf("all %d rows today keeps among them (probed for %d carried spends)", c.kept, c.probed)
}

// laneJournalRow is one journal row as the lane rule reads it.
type laneJournalRow struct {
	ukey, parent, spender []byte
	parentPos             uint64
	// coinbase is the spent output's coinbase flag, which is its parent's.
	coinbase bool
}

// laneJournalKeptSQL reads the rows of one retiring journal partition (%s) that today's carry names,
// the copy-forward's probe (copyForwardSQL) as a read: one ukey index descent per carried spend, so
// its cost follows the carried set and not the partition. The first %s is the lane_position column
// where the partition has it; k has no column of that name, so it needs no qualifier.
const laneJournalKeptSQL = `
SELECT j.ukey, j.txid, j.spending_txid, j.flags%s
  FROM %s j, unnest($1::uuid[], $2::bytea[], $3::bytea[]) AS k(ukey, txid, spender)
 WHERE j.ukey >= k.ukey AND j.ukey <= k.ukey AND j.txid = k.txid AND j.spending_txid = k.spender`

// laneJournalKeptQuery is the statement the kept rows' probe runs, laneJournalKeptSQL; a test swaps it
// to make the probe fail.
var laneJournalKeptQuery = laneJournalKeptSQL

// laneJournalScanSQL reads every row of one retiring journal partition (the second %s); the first %s
// is the lane_position column where the partition has it.
const laneJournalScanSQL = `SELECT ukey, txid, spending_txid, flags%s FROM %s`

// laneJournalScanQuery is the statement the scan runs, laneJournalScanSQL; a test swaps it to make the
// scan outlast the budget.
var laneJournalScanQuery = laneJournalScanSQL

// laneJournalRowsSQL is a retiring partition's live row count by the statistics, for the share of it
// judged: n_live_tup, which inserts keep current without an ANALYZE, else reltuples; -1 when neither
// knows. No scan. A partition split into hash sub-partitions has no statistics of its own, so its
// sub-partitions' counts are summed.
const laneJournalRowsSQL = `
SELECT COALESCE(sum(COALESCE(NULLIF(s.n_live_tup, 0), NULLIF(c.reltuples, -1)::bigint)), -1)::bigint
  FROM pg_class c
  LEFT JOIN pg_stat_user_tables s ON s.relid = c.oid
 WHERE c.relkind = 'r'
   AND c.oid IN (SELECT $1::regclass UNION ALL SELECT relid FROM pg_partition_tree($1::regclass))`

// judgeLeafRows judges the rows of one retiring journal partition, today's kept rows first, then
// every other row, and says how far it got.
func (l *laneJournalJudge) judgeLeafRows(ctx context.Context, leaf uint32) (laneLeafCoverage, error) {
	const readJournalErr = "[utxoset] lane rule: read journal partition %d"
	table := fmt.Sprintf("spend_journal_%d", leaf)
	c := laneLeafCoverage{total: -1}

	// A leaf detached before the lane schema was installed kept its old columns, as the copy-forward
	// also checks.
	withLane := false

	if l.s.laneCoinColumn {
		has, err := schemaHas(ctx, l.s.pool, table, "lane_position")
		if err != nil {
			return c, err
		}

		withLane = has
	}

	laneColumn := ""
	if withLane {
		laneColumn = ", lane_position"
	}

	// The count is only for the log, so a failed read leaves it unknown.
	if err := l.s.pool.QueryRow(ctx, laneJournalRowsSQL, table).Scan(&c.total); err != nil {
		c.total = -1
	}

	judged, err := l.judgeKept(ctx, table, laneColumn, &c)
	if err != nil {
		return c, err
	}

	// The scan holds one connection; the position reads take another. It reads the whole
	// partition by design, so it runs with the planner's scans on.
	scanTx, err := scanByDesign(ctx, l.s.pool)
	if err != nil {
		return c, errors.NewStorageError(readJournalErr, leaf, err)
	}

	defer rollbackScanTx(scanTx)

	scanCtx, cancelScan := context.WithCancel(ctx)
	defer cancelScan()
	q, err := scanTx.Query(scanCtx, fmt.Sprintf(laneJournalScanQuery, laneColumn, table))
	if err != nil {
		return c, errors.NewStorageError(readJournalErr, leaf, err)
	}

	defer func() { cancelScan(); q.Close() }()

	batch := make([]laneJournalRow, 0, laneJudgeBatch)

	for q.Next() {
		r, err := scanLaneJournalRow(q, withLane)
		if err != nil {
			return c, errors.NewStorageError("[utxoset] lane rule: scan journal partition %d", leaf, err)
		}

		// Judged already, with the kept rows.
		if _, done := judged[newCarriedKey(r.ukey, r.parent, r.spender)]; done {
			continue
		}

		batch = append(batch, r)

		if len(batch) == laneJudgeBatch {
			if err := l.judgeBatch(ctx, batch); err != nil {
				return c, err
			}

			c.rows += len(batch)
			batch = batch[:0]
		}
	}

	if err := q.Err(); err != nil {
		return c, errors.NewStorageError(readJournalErr, leaf, err)
	}

	if len(batch) > 0 {
		if err := l.judgeBatch(ctx, batch); err != nil {
			return c, err
		}

		c.rows += len(batch)
	}

	return c, nil
}

// judgeKept judges the rows of table that today's carry names, before any other row, and returns
// their keys so the scan skips them.
func (l *laneJournalJudge) judgeKept(ctx context.Context, table, laneColumn string, c *laneLeafCoverage) (map[carriedKey]struct{}, error) {
	judged := make(map[carriedKey]struct{})

	carry := l.carry
	if carry == nil || len(carry.ukeys) == 0 {
		c.keptDone = true

		return judged, nil
	}

	stmt := fmt.Sprintf(laneJournalKeptQuery, laneColumn, table)
	withLane := laneColumn != ""

	for lo := 0; lo < len(carry.ukeys); lo += copyForwardBatch {
		hi := min(lo+copyForwardBatch, len(carry.ukeys))

		batch, err := l.readKept(ctx, stmt, withLane, carry.ukeys[lo:hi], carry.parents[lo:hi], carry.spenders[lo:hi])
		if err != nil {
			return judged, errors.NewStorageError("[utxoset] lane rule: read the kept rows of %s", table, err)
		}

		if len(batch) > 0 {
			if err := l.judgeBatch(ctx, batch); err != nil {
				return judged, err
			}

			for _, r := range batch {
				judged[newCarriedKey(r.ukey, r.parent, r.spender)] = struct{}{}
			}

			c.kept += len(batch)
			c.rows += len(batch)
		}

		c.probed = hi
	}

	c.keptDone = true

	return judged, nil
}

// readKept reads the journal rows stmt finds for one batch of carried spends.
func (l *laneJournalJudge) readKept(ctx context.Context, stmt string, withLane bool, ukeys, parents, spenders [][]byte) ([]laneJournalRow, error) {
	q, err := l.s.pool.Query(ctx, stmt, ukeys, parents, spenders)
	if err != nil {
		return nil, err
	}

	defer q.Close()

	var batch []laneJournalRow

	for q.Next() {
		r, err := scanLaneJournalRow(q, withLane)
		if err != nil {
			return nil, err
		}

		batch = append(batch, r)
	}

	return batch, q.Err()
}

// scanLaneJournalRow reads one row of ukey, txid, spending_txid, flags and, withLane, lane_position.
func scanLaneJournalRow(q pgx.Rows, withLane bool) (laneJournalRow, error) {
	var (
		r     laneJournalRow
		pos   *int64
		flags int16
	)

	dest := []any{&r.ukey, &r.parent, &r.spender, &flags}
	if withLane {
		dest = append(dest, &pos)
	}

	if err := q.Scan(dest...); err != nil {
		return r, err
	}

	r.coinbase = flags&FlagCoinbase != 0

	r.parentPos = lane.None
	if pos != nil {
		r.parentPos = lane.FromSigned(*pos)
	}

	return r, nil
}

// judgeBatch reads the positions a batch of rows needs and judges each row.
func (l *laneJournalJudge) judgeBatch(ctx context.Context, batch []laneJournalRow) error {
	l.judge.Reads("journal_row", len(batch))

	start := time.Now()
	want := make(map[string]struct{}, len(batch))

	for _, r := range batch {
		want[string(r.spender)] = struct{}{}

		if !lane.Valid(r.parentPos) {
			want[string(r.parent)] = struct{}{}
		}
	}

	// The position reads are I/O, counted as reads, not as the rule's time.
	l.judge.Time(start)

	positions, err := l.positions(ctx, want)
	if err != nil {
		return err
	}

	start = time.Now()

	var c lanereader.PruneCandidate

	for _, r := range batch {
		copy(c.Parent[:], r.parent)

		c.Coinbase = r.coinbase

		c.ParentPos = r.parentPos
		if !lane.Valid(c.ParentPos) {
			c.ParentPos = positions[string(r.parent)]
		}

		var spender chainhash.Hash
		copy(spender[:], r.spender)

		c.Spenders = append(c.Spenders[:0], lanereader.PruneSpender{Hash: spender, Pos: positions[string(r.spender)]})

		today := lanereader.TodayDelete
		if waiting, kept := l.kept[newCarriedKey(r.ukey, r.parent, r.spender)]; kept {
			today = lanereader.TodayKeepUndo
			if waiting {
				today = lanereader.TodayKeep
			}
		}

		l.judge.Judge(today, &c)
	}

	l.judge.Time(start)

	return nil
}

// positions reads the lane position of each transaction in want; one without answers lane.None.
func (l *laneJournalJudge) positions(ctx context.Context, want map[string]struct{}) (map[string]uint64, error) {
	out := make(map[string]uint64, len(want))

	if !l.s.laneColumn || len(want) == 0 {
		return out, nil
	}

	leaves := make([]int16, 0, len(want))
	txids := make([][]byte, 0, len(want))

	for k := range want {
		leaves = append(leaves, LeafFor([]byte(k)))
		txids = append(txids, []byte(k))
	}

	l.judge.Reads("position", len(txids))

	rows, err := l.s.pool.Query(ctx, lanePositionsQuery, leaves, txids)
	if err != nil {
		return nil, errors.NewStorageError("[utxoset] lane rule: read %d lane positions", len(txids), err)
	}

	defer rows.Close()

	for rows.Next() {
		var (
			txid []byte
			pos  *int64
		)

		if err := rows.Scan(&txid, &pos); err != nil {
			return nil, errors.NewStorageError("[utxoset] lane rule: scan lane positions", err)
		}

		if pos != nil {
			out[string(txid)] = lane.FromSigned(*pos)
		}
	}

	if err := rows.Err(); err != nil {
		return nil, errors.NewStorageError("[utxoset] lane rule: read lane positions", err)
	}

	return out, nil
}

// The lane rule decides, at utxostore_laneMigration lanes.
//
// At lanes nothing writes tx_mined above the checkpoint and the stamp does not run, so no stamp
// deletes the identity row of a mined transaction. That covers a transaction whose row is still
// marked unmined (off_chain_since set) and one mined before the move to lanes, whose marker was
// cleared and whose row only the stamp would have deleted. Without the rule, an identity row that
// no explicit Delete removes stays for good, and while it is marked so does everything that follows
// the waiting set: the journal's copy-forward carries the spends of every waiting spender, and the
// body carry copies the body of every waiting transaction.
//
// So the identity rows retire by the lane rule, in the body carry's own read. Before a tx_body
// partition drops, the carry reads the waiting identity rows created below the drop bound
// (carryUnminedBodySQL). At lanes it reads every identity row created below it, marked or not
// (laneIdentsSQL): it walks each leaf's primary key in txid order, with the height as a filter,
// takes each row's lane position and marker, and the lane index judges it
// (lanereader.PruneJudge.Retire) whatever the marker says. Take transaction T created at height
// 1,000 at lane 7 position 500, with the pruner at 1,600, the index tip at 1,620 and a lane depth of
// 288. If block 1,300 took position 500, it is 320 deep and at or below the pruner's height, so T's
// identity row is deleted. Had block 1,350 taken it, that block would be 270 deep and T's row would
// stay, its body carried if the row is marked. A row only a fork block took, no block took, the
// index cannot judge, or with no position stays too.
//
// A row with no marker whose position the index says only a fork block took, or no block took, is
// marked unmined again by the same read (retireBatch), which puts it back in the waiting set.
//
// The rest follows without a rule of its own. The copy-forward carries the spends of every waiting
// identity row, so a retired spender's spends drop with their journal partition, and carried bodies
// are reclaimed by reclaimCarriedBodySQL as today. A surviving row with no marker has its body
// carried only if carryRecentlyMinedBodySQL names it.
//
// Each batch's delete commits on its own, before that batch's survivors' bodies are carried, and
// the carry runs again until it finishes (carryBodiesAhead caches the bound only on success). A kill
// between batches leaves some rows retired and the rest in place, and the rerun judges the rest. A
// kill after the retirement and before the drop loses nothing: a retired row's body drops with its
// partition as planned, and its spends are no longer carried.

// laneRetireBatch is how many identity rows one round of retirement judges, deletes and carries; a
// test lowers it to reach the full-batch flush.
var laneRetireBatch = 10_000

// laneIdentsSQL is one page of the carry's read at lanes: the identity rows of leaf $1 created
// below $3, in txid order after $2, at most $4 of them, with each one's lane position, flags and
// whether it is marked unmined. A page is read whole before its rows are judged, so the read holds
// no connection while they are deleted and carried.
const laneIdentsSQL = `
SELECT i.txid, i.created_height, i.lane_position, i.flags, coalesce(octet_length(i.tx_inpoints), 0),
       i.off_chain_since IS NOT NULL
  FROM tx_ident i
 WHERE i.leaf = $1::smallint
   AND i.txid > $2::bytea
   AND i.created_height < $3::int
 ORDER BY i.txid
 LIMIT $4::int`

// laneIdentsQuery is the statement the read runs, laneIdentsSQL; a test swaps it to make the read
// fail.
var laneIdentsQuery = laneIdentsSQL

// laneIdentsStatement is laneIdentsQuery with leaf written in, so the plan holds that leaf's
// partition alone; the remaining parameters are after, bound and limit.
func laneIdentsStatement(leaf int16) string {
	return inline(laneIdentsQuery, lit{1, int64(leaf)})
}

// laneIdentsCall is the read of one page of leaf's identity rows as it runs: laneIdentsStatement and
// its arguments. The pinned-plan test plans the same text.
func laneIdentsCall(leaf int16, after []byte, bound uint32) (string, []any) {
	return laneIdentsStatement(leaf), []any{after, int32(bound), int32(laneRetireBatch)} //nolint:gosec // a height and the batch fit int32
}

// laneRetireSQL deletes the identity rows of leaf $1 that the lane rule retired, each restated as it
// was judged: the txid ($2) at the position ($3), and not locked ($4 is FlagLocked). The unmined
// marker is not part of that judgement. A row whose position or lock no longer matches is not
// deleted and stays as a survivor. A locked row stays because only its identity row lets the later
// release find and unlock its outputs; the outer conditions are the ones PostgreSQL checks again on
// a row whose lock the delete waited for. Each key is a fenced probe of the identity primary key, the shape every by-txid
// read here has, and the delete names the rows found by key.
const laneRetireSQL = `
DELETE FROM tx_ident i
 WHERE i.leaf = $1::smallint
   AND i.txid = ANY (ARRAY(
         SELECT x.txid
           FROM unnest($2::bytea[], $3::bigint[]) AS k(txid, pos)
          CROSS JOIN LATERAL (
            SELECT x.txid
              FROM tx_ident x
             WHERE x.leaf = $1::smallint
               AND x.txid = k.txid
               AND x.lane_position = k.pos
            OFFSET 0
          ) AS x))
   AND (i.flags & $4::smallint) = 0
RETURNING i.txid`

// laneRetireQuery is the statement the delete runs, laneRetireSQL; a test swaps it to make the
// delete fail.
var laneRetireQuery = laneRetireSQL

// laneRetireStatement is laneRetireQuery with leaf written in; the remaining parameters are the
// txids, their positions and the locked flag.
func laneRetireStatement(leaf int16) string {
	return inline(laneRetireQuery, lit{1, int64(leaf)})
}

// laneRetireCall is the retirement's delete for leaf as it runs: laneRetireStatement and its arguments.
// The pinned-plan test plans the same text.
func laneRetireCall(leaf int16, txids [][]byte, pos []int64) (string, []any) {
	return laneRetireStatement(leaf), []any{txids, pos, FlagLocked}
}

// laneMarkUnminedSQL sets the unmined marker ($4, the pruner height) on the identity rows of leaf $1
// that have none and whose transaction the lane index says is not on the main chain, each restated
// as it was judged: the txid ($2) at the position ($3). Its shape is laneRetireSQL's.
const laneMarkUnminedSQL = `
UPDATE tx_ident i
   SET off_chain_since = $4::int
 WHERE i.leaf = $1::smallint
   AND i.txid = ANY (ARRAY(
         SELECT x.txid
           FROM unnest($2::bytea[], $3::bigint[]) AS k(txid, pos)
          CROSS JOIN LATERAL (
            SELECT x.txid
              FROM tx_ident x
             WHERE x.leaf = $1::smallint
               AND x.txid = k.txid
               AND x.lane_position = k.pos
               AND x.off_chain_since IS NULL
            OFFSET 0
          ) AS x))
   AND i.off_chain_since IS NULL`

// laneMarkUnminedQuery is the statement the marking runs, laneMarkUnminedSQL; a test swaps it to
// make the marking fail.
var laneMarkUnminedQuery = laneMarkUnminedSQL

// laneMarkUnminedCall is the marking of leaf's rows as it runs: laneMarkUnminedQuery with leaf
// written in, and its arguments. The pinned-plan test plans the same text.
func laneMarkUnminedCall(leaf int16, txids [][]byte, pos []int64, height uint32) (string, []any) {
	return inline(laneMarkUnminedQuery, lit{1, int64(leaf)}), []any{txids, pos, int32(height)} //nolint:gosec // a height fits int32
}

// laneCarrySQL is carryUnminedBodySQL for the named transactions, the survivors of one batch: $1
// the txids, $2 their created heights. The body is read by its primary key, and NOT EXISTS and ON
// CONFLICT make a rerun copy nothing twice.
const laneCarrySQL = `
INSERT INTO tx_body_carry (txid, raw_tx)
SELECT k.txid, b.raw_tx
  FROM unnest($1::bytea[], $2::int[]) AS k(txid, h)
 CROSS JOIN LATERAL (
   SELECT b.raw_tx
     FROM tx_body b
    WHERE b.created_height = k.h
      AND b.txid = k.txid
   OFFSET 0
 ) AS b
 WHERE b.raw_tx IS NOT NULL
   AND NOT EXISTS (SELECT 1 FROM tx_body_carry c WHERE c.txid = k.txid OFFSET 0)
ON CONFLICT (txid) DO NOTHING`

// laneCarryQuery is the statement the survivors' carry runs, laneCarrySQL; a test swaps it to kill
// the pass between the retirement and the carry.
var laneCarryQuery = laneCarrySQL

// laneRuleDecides reports whether the store runs at utxostore_laneMigration lanes, read at the call
// so a test can move an open store there.
func (s *Store) laneRuleDecides() bool {
	return s.settings != nil && s.settings.UtxoStore.LaneMigration.StopsMinedWrites()
}

// laneIdentRow is one identity row as the retirement reads it.
type laneIdentRow struct {
	leaf          int16
	txid          []byte
	createdHeight int32
	// pos is the row's own lane position, lane.None for none.
	pos      uint64
	coinbase bool
	// inputs is the size of the row's stored input list, which octet_length reads without fetching it.
	inputs int64
	// waiting is whether the row's unmined marker is set, so a surviving row's body is carried here.
	waiting bool
}

// laneRetirement is what one carry's retirement did, for the log.
type laneRetirement struct {
	read, retired, carried int64
	// marked is how many rows had their unmined marker set again (laneMarkUnminedSQL).
	marked int64
	// young is how many settled rows stayed because they, or a spend they made, are not yet a full
	// retention old, or because the read of their spends failed.
	young int64
}

// retireAndCarry is carryUnminedBodies at lanes: it reads the identity rows created below bound,
// deletes the ones the lane rule retires at the pruner's height, and carries the bodies of the
// waiting ones left. ok is false when the lane rule cannot run here (no lane_position on tx_ident,
// no Reader, or an index not ready), and then it has read nothing and the caller carries as today.
//
// The judge's depth is the lane depth (settings.LaneDepth), so a settled row's block is at least
// the UTXO store retention deep, and the coinbase maturity deep when that is larger unless
// utxostore_allowRetentionBelowReorgDepth is on. At lanes journalKeep is at least the retention,
// and at least 100 unless utxostore_allowRetentionBelowReorgDepth is on, so the depth is never
// longer than the undo copies a retirement stops carrying live.
func (s *Store) retireAndCarry(ctx context.Context, bound, height uint32) (carried int64, ok bool, err error) {
	if !s.laneColumn {
		s.logger.Warnf("[utxoset] lane rule: tx_ident has no lane_position column, so no identity row created below height %d retires on this pass; every waiting body is carried", bound)

		return 0, false, nil
	}

	j := lanereader.Current().PruneJudge(lanereader.PruneStoreUtxosetIdentity)
	if j == nil {
		s.logger.Warnf("[utxoset] lane rule: no lane reader runs in this process, so no identity row created below height %d retires on this pass; every waiting body is carried", bound)

		return 0, false, nil
	}

	defer j.Done()

	if !j.Ready() {
		j.Unjudged(lanereader.ReasonNotReady, 1)
		s.logger.Warnf("[utxoset] lane rule: the lane index is not ready, so no identity row created below height %d retires on this pass; every waiting body is carried", bound)

		return 0, false, nil
	}

	var r laneRetirement

	err = s.readLaneIdents(ctx, bound, func(batch []laneIdentRow) error {
		j.Reads("identity_row", len(batch))

		retired, marked, young, n, err := s.retireBatch(ctx, j, batch, height)
		r.read += int64(len(batch))
		r.retired += retired
		r.marked += marked
		r.young += young
		r.carried += n

		return err
	})

	identitiesRetired.Add(float64(r.retired))
	bodiesCarried.WithLabelValues("unmined").Add(float64(r.carried))

	if err != nil {
		return r.carried, true, err
	}

	if r.read > 0 {
		s.logger.Infof("[utxoset] lane rule: read %d identity rows created below height %d, retired %d settled at or below height %d, kept %d settled that are younger than the retention, made a spend that is, or whose spends could not be read, marked %d not on the main chain as unmined, carried the bodies of %d still waiting",
			r.read, bound, r.retired, height, r.young, r.marked, r.carried)
	}

	return r.carried, true, nil
}

// readLaneIdents passes fn the identity rows created below bound, leaf by leaf, one page of
// at most laneRetireBatch rows at a time. Each page starts after the last txid of the one before,
// so the rows a page keeps are never read again in the pass.
func (s *Store) readLaneIdents(ctx context.Context, bound uint32, fn func([]laneIdentRow) error) error {
	batch := make([]laneIdentRow, 0, laneRetireBatch)

	for leaf := range int16(NumLeaves) {
		after := []byte{}

		for {
			var err error

			batch, err = s.readLaneIdentPage(ctx, leaf, after, bound, batch[:0])
			if err != nil {
				return err
			}

			if len(batch) == 0 {
				break
			}

			after = batch[len(batch)-1].txid

			if err := fn(batch); err != nil {
				return err
			}

			if len(batch) < laneRetireBatch {
				break
			}
		}
	}

	return nil
}

// readLaneIdentPage reads one page of laneIdentsSQL into batch and closes it before returning.
func (s *Store) readLaneIdentPage(ctx context.Context, leaf int16, after []byte, bound uint32, batch []laneIdentRow) ([]laneIdentRow, error) {
	const readErr = "[utxoset] lane rule: read the identity rows of leaf %d created below height %d"

	sql, args := laneIdentsCall(leaf, after, bound)

	q, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return batch, errors.NewStorageError(readErr, leaf, bound, err)
	}

	defer q.Close()

	for q.Next() {
		var (
			r     = laneIdentRow{leaf: leaf}
			pos   *int64
			flags int16
		)

		if err := q.Scan(&r.txid, &r.createdHeight, &pos, &flags, &r.inputs, &r.waiting); err != nil {
			return batch, errors.NewStorageError("[utxoset] lane rule: scan an identity row", err)
		}

		r.coinbase = flags&FlagCoinbase != 0

		r.pos = lane.None
		if pos != nil {
			r.pos = lane.FromSigned(*pos)
		}

		batch = append(batch, r)
	}

	if err := q.Err(); err != nil {
		return batch, errors.NewStorageError(readErr, leaf, bound, err)
	}

	return batch, nil
}

// retireBatch judges one batch of identity rows, deletes the retired ones leaf by leaf, each leaf's
// delete its own commit, and carries the bodies of the waiting rows left. A delete that reports an
// error is logged and its rows are treated as survivors; a failed carry fails the batch, as it fails
// the pass today, and so does a failed marking (below).
//
// A row with no marker was mined with the marker cleared, and at lanes the longest-chain mark does
// not set it again. When the index says no main-chain block took it (parent_unmined or
// parent_off_chain), it is marked unmined before the carry, so its body and spends are carried.
// parent_unmined near the index's start can be a load artefact (lanereader's prune rule), and marks
// the row all the same. Setting the marker when a block has just taken the transaction is harmless,
// since a row mined at lanes keeps its marker until it retires. A marking that fails fails the batch,
// so no body partition drops and the next pass tries again: reclaimCarriedBodySQL would delete the
// carried copy of a row still unmarked whose containment is old.
//
// A settled row is retired only once it was created, and every spend of it is, a full retention below
// height (youngSpenders reads the spends), the journal's recorded height being the clock. Aerospike and Sql count from the
// spender's block instead: they delete it no sooner than the retention plus
// utxostore_unminedTxRetention (432 at the defaults) after that block. The replay refusal reads the
// newest height the journal recorded a spend at, and the copy-forward restamps a spend each time it
// carries it, so a spender carried just before it settles would otherwise be retired with spends a
// replay finds too young to refuse. The refusal's age is half the retention, so while the undo copy is
// kept, a replay up to that many blocks below height (a short fork, or a validator behind the pruner)
// gets 78. A copy stamped late in its journal partition can drop in the retiring pass itself; a replay
// then gets TX_NOT_FOUND when the spender's parent is gone too, and ErrSpent when the parent keeps
// live outputs. Two routes create it again: a below-checkpoint list that also holds its parent
// creates before any spend is read (netBelowChunk), and a create-only conflicting write after
// ErrSpent, when its parent keeps live outputs. A coinbase has no spends to replay, so any create
// writes a retired coinbase again once its outputs are all spent, its outputs unspent. young counts
// the settled rows kept so, and those kept because the read of their spends failed.
func (s *Store) retireBatch(ctx context.Context, j *lanereader.PruneJudge, batch []laneIdentRow, height uint32) (retired, marked, young, carried int64, err error) {
	start := time.Now()

	var byLeaf, offChain [8]laneLeafKeys

	keep := make([]bool, len(batch))

	retention := s.replayRetention()
	wait := retention

	for i, r := range batch {
		if v := j.Retire(r.pos, r.coinbase, height); v.Lanes != lanereader.PruneDelete {
			keep[i] = true

			if !r.waiting && v.Lanes == lanereader.PruneKeep &&
				(v.Reason == lanereader.ReasonParentUnmined || v.Reason == lanereader.ReasonParentOffChain) {
				k := &offChain[r.leaf&7]
				k.txids = append(k.txids, r.txid)
				k.pos = append(k.pos, lane.ToSigned(r.pos))
				k.rows = append(k.rows, i)
			}

			continue
		}

		// A transaction created within the wait stays without a journal read: keeping it only delays
		// its retirement.
		if int64(height)-int64(r.createdHeight) < int64(wait) {
			keep[i] = true
			young++

			continue
		}

		k := &byLeaf[r.leaf&7]
		k.txids = append(k.txids, r.txid)
		k.pos = append(k.pos, lane.ToSigned(r.pos))
		k.rows = append(k.rows, i)
		k.inputs = append(k.inputs, r.inputs)
	}

	j.Time(start)

	// Below the wait no row is a candidate, since each was created at height 0 or later, so the young
	// spend floor stops at 0 there.
	held, probeErr := s.youngSpenders(ctx, byLeaf[:], height-min(height, wait))
	if probeErr != nil {
		s.logger.Warnf("[utxoset] lane rule: read the spends of the settled identity rows: %v; they stay and their bodies are carried", probeErr)
	}

	for leaf := range byLeaf {
		k := &byLeaf[leaf]
		n := 0

		for x, txid := range k.txids {
			if _, ok := held[string(txid)]; ok || probeErr != nil {
				keep[k.rows[x]] = true
				young++

				continue
			}

			k.txids[n], k.pos[n], k.rows[n], k.inputs[n] = txid, k.pos[x], k.rows[x], k.inputs[x]
			n++
		}

		k.txids, k.pos, k.rows, k.inputs = k.txids[:n], k.pos[:n], k.rows[:n], k.inputs[:n]
	}

	for leaf := range byLeaf {
		k := &byLeaf[leaf]
		if len(k.txids) == 0 {
			continue
		}

		gone, err := s.retireLeaf(ctx, int16(leaf), k.txids, k.pos) //nolint:gosec // leaf is 0 to 7
		if err != nil {
			s.logger.Warnf("[utxoset] lane rule: retire %d identity rows of leaf %d: %v; carrying them as survivors", len(k.txids), leaf, err)
		}

		for _, i := range k.rows {
			if _, ok := gone[string(batch[i].txid)]; !ok {
				keep[i] = true
			}
		}

		retired += int64(len(gone))
	}

	// Before the carry, which copies the bodies of marked rows only.
	for leaf := range offChain {
		k := &offChain[leaf]
		if len(k.txids) == 0 {
			continue
		}

		n, err := s.markLeafUnmined(ctx, int16(leaf), k.txids, k.pos, height) //nolint:gosec // leaf is 0 to 7
		if err != nil {
			return retired, marked, young, 0, err
		}

		marked += n

		for _, i := range k.rows {
			batch[i].waiting = true
		}
	}

	var (
		txids   [][]byte
		heights []int32
	)

	for i, r := range batch {
		if keep[i] && r.waiting {
			txids = append(txids, r.txid)
			heights = append(heights, r.createdHeight)
		}
	}

	if len(txids) == 0 {
		return retired, marked, young, 0, nil
	}

	tag, err := s.pool.Exec(ctx, laneCarryQuery, txids, heights)
	if err != nil {
		return retired, marked, young, 0, errors.NewStorageError("[utxoset] carry the bodies of %d waiting transactions", len(txids), err)
	}

	return retired, marked, young, tag.RowsAffected(), nil
}

// laneInpointsSQL reads the inputs of the named identity rows of leaf $1 (inlined), each a fenced
// primary-key probe.
const laneInpointsSQL = `
SELECT x.txid, x.tx_inpoints
  FROM unnest($2::bytea[]) AS k(txid)
 CROSS JOIN LATERAL (
       SELECT i.txid, i.tx_inpoints
         FROM tx_ident i
        WHERE i.leaf = $1::smallint
          AND i.txid = k.txid
       OFFSET 0) AS x`

// youngSpendSQL returns each spender with a journal row of one of its inputs recorded above $4,
// inlined so the planner prunes, at plan time, every journal partition at or below it; each one
// left is probed on its packed-key index.
const youngSpendSQL = `
SELECT DISTINCT k.spender
  FROM unnest($1::uuid[], $2::bytea[], $3::bytea[]) AS k(ukey, txid, spender)
 WHERE EXISTS (SELECT 1 FROM spend_journal j
                WHERE j.ukey >= k.ukey AND j.ukey <= k.ukey AND j.txid = k.txid
                  AND j.spending_txid = k.spender
                  AND j.spent_height > $4::int
               OFFSET 0)`

// youngSpendQuery is the statement youngSpenders probes with, youngSpendSQL; a test swaps it to
// make the probe fail.
var youngSpendQuery = youngSpendSQL

// youngSpenders returns the txids, of those in byLeaf, with a spend the journal recorded above
// cut. Each leaf's inputs are read in pages of about laneInputsBudget bytes, sized from the lengths
// the identity-row page read (inputsPage), each read whole before its probes, and the journal is
// probed in chunks of youngSpendChunk inputs. A transaction with no
// inputs recorded has no spend to read; its spends were never carried, so they sit near its
// created_height, which retireBatch has already checked.
func (s *Store) youngSpenders(ctx context.Context, byLeaf []laneLeafKeys, cut uint32) (map[string]struct{}, error) {
	var ukeys, parents, spenders [][]byte

	held := make(map[string]struct{})

	// flush probes the inputs gathered so far, at most youngSpendChunk of them, so one statement's
	// arrays stay bounded however many inputs the settled transactions hold.
	flush := func() error {
		if len(ukeys) == 0 {
			return nil
		}

		err := s.probeYoungSpends(ctx, ukeys, parents, spenders, cut, held)
		ukeys, parents, spenders = ukeys[:0], parents[:0], spenders[:0]

		return err
	}

	for leaf := range byLeaf {
		if len(byLeaf[leaf].txids) == 0 {
			continue
		}

		// The leaf's inputs are read in pages of about laneInputsBudget bytes (inputsPage), each read
		// whole and its connection released before its probes, which take a connection of their own:
		// on a pool of one, a probe inside the read would wait on it.
		for pending, sizes := byLeaf[leaf].txids, byLeaf[leaf].inputs; len(pending) > 0; {
			n := max(inputsPage(sizes), 1) // a row whose size is missing is read alone

			ids, raws, err := s.readSettledInputs(ctx, int16(leaf), pending[:n]) //nolint:gosec // leaf < 8
			if err != nil {
				return nil, err
			}

			pending, sizes = pending[n:], sizes[min(n, len(sizes)):]

			for i, raw := range raws {
				if len(raw) == 0 {
					continue
				}

				ip, err := subtree.NewTxInpointsFromBytes(raw)
				if err != nil {
					return nil, errors.NewStorageError("[utxoset] lane rule: decode the inputs of %x", ids[i], err)
				}

				for _, in := range ip.GetTxInpoints() {
					k := Pack(in.Hash[:], in.Index)
					parent := in.Hash

					ukeys = append(ukeys, k[:])
					parents = append(parents, parent[:])
					spenders = append(spenders, ids[i])

					if len(ukeys) >= youngSpendChunk {
						if err := flush(); err != nil {
							return nil, err
						}
					}
				}
			}
		}
	}

	if err := flush(); err != nil {
		return nil, err
	}

	return held, nil
}

// youngSpendChunk bounds the inputs one youngSpendSQL statement probes, as copyForwardBatch bounds
// the copy-forward's; a test lowers it.
var youngSpendChunk = copyForwardBatch

// probeYoungSpends adds to held each spender with a journal row of one of the given inputs recorded
// above cut.
func (s *Store) probeYoungSpends(ctx context.Context, ukeys, parents, spenders [][]byte, cut uint32, held map[string]struct{}) error {
	rows, err := s.pool.Query(ctx, inline(youngSpendQuery, lit{4, int64(cut)}), ukeys, parents, spenders)
	if err != nil {
		return errors.NewStorageError("[utxoset] lane rule: probe the journal for young spends", err)
	}

	defer rows.Close()

	for rows.Next() {
		var txid []byte
		if err := rows.Scan(&txid); err != nil {
			return errors.NewStorageError("[utxoset] lane rule: scan a young spender", err)
		}

		held[string(txid)] = struct{}{}
	}

	if err := rows.Err(); err != nil {
		return errors.NewStorageError("[utxoset] lane rule: probe the journal for young spends", err)
	}

	return nil
}

// laneInputsBudget bounds the input lists youngSpenders holds from one read: a read takes the
// transactions whose lists, by the sizes the identity-row page read, come to less than this before
// the last, so it holds at most this plus that last one's list.
var laneInputsBudget int64 = 8 << 20

// inputsPage is how many of sizes, from the start, one read of input lists takes: every transaction
// whose lists before it total less than laneInputsBudget, and at least one.
func inputsPage(sizes []int64) int {
	var before int64

	for n, size := range sizes {
		if n > 0 && before >= laneInputsBudget {
			return n
		}

		before += size
	}

	return len(sizes)
}

// readSettledInputs reads the input lists of txids, identity rows of leaf, and releases the read's
// connection before it returns.
func (s *Store) readSettledInputs(ctx context.Context, leaf int16, txids [][]byte) (ids, raws [][]byte, err error) {
	rows, err := s.pool.Query(ctx, inline(laneInpointsSQL, lit{1, int64(leaf)}), txids)
	if err != nil {
		return nil, nil, errors.NewStorageError("[utxoset] lane rule: read the inputs of %d settled identity rows of leaf %d", len(txids), leaf, err)
	}

	defer rows.Close()

	for rows.Next() {
		var txid, raw []byte
		if err := rows.Scan(&txid, &raw); err != nil {
			return nil, nil, errors.NewStorageError("[utxoset] lane rule: scan the inputs of a settled identity row", err)
		}

		ids, raws = append(ids, txid), append(raws, raw)
	}

	if err := rows.Err(); err != nil {
		return nil, nil, errors.NewStorageError("[utxoset] lane rule: read the inputs of settled identity rows of leaf %d", leaf, err)
	}

	return ids, raws, nil
}

// laneLeafKeys are one leaf's identity rows a batch retires: txid, lane position, place in the batch
// and the size of its stored input list.
type laneLeafKeys struct {
	txids  [][]byte
	pos    []int64
	rows   []int
	inputs []int64
}

// laneRetireLockTimeout bounds how long a retirement delete, or a marking, waits for an identity row
// another writer holds. A delete that times out keeps its rows, and their bodies are carried; a test
// lowers it.
var laneRetireLockTimeout = time.Second

// laneWriteTx runs fn in a transaction of its own under laneRetireLockTimeout and commits it. A
// deadlock with a reader that locks identity rows runs it again.
func (s *Store) laneWriteTx(ctx context.Context, site string, fn func(pgx.Tx) error) error {
	return withDeadlockRetry(ctx, site, func() error {
		dbTx, err := s.pool.Begin(ctx)
		if err != nil {
			return err
		}

		defer func() { _ = dbTx.Rollback(ctx) }()

		if _, err := dbTx.Exec(ctx, fmt.Sprintf(`SET LOCAL lock_timeout = '%dms'`, laneRetireLockTimeout.Milliseconds())); err != nil {
			return err
		}

		if err := fn(dbTx); err != nil {
			return err
		}

		return dbTx.Commit(ctx)
	})
}

// markLeafUnmined sets the unmined marker on the named identity rows of one leaf, as
// laneMarkUnminedSQL restates them, and returns how many it set.
func (s *Store) markLeafUnmined(ctx context.Context, leaf int16, txids [][]byte, pos []int64, height uint32) (int64, error) {
	var n int64

	err := s.laneWriteTx(ctx, "lane_mark_unmined", func(dbTx pgx.Tx) error {
		sql, args := laneMarkUnminedCall(leaf, txids, pos, height)

		tag, err := dbTx.Exec(ctx, sql, args...)
		n = tag.RowsAffected()

		return err
	})
	if err != nil {
		return 0, errors.NewStorageError("[utxoset] lane rule: mark %d identity rows of leaf %d as unmined", len(txids), leaf, err)
	}

	return n, nil
}

// retireLeaf deletes the named identity rows of one leaf, as laneRetireSQL restates them, and
// returns the txids it deleted.
func (s *Store) retireLeaf(ctx context.Context, leaf int16, txids [][]byte, pos []int64) (map[string]struct{}, error) {
	var gone map[string]struct{}

	err := s.laneWriteTx(ctx, "lane_retire", func(dbTx pgx.Tx) error {
		gone = make(map[string]struct{}, len(txids))

		sql, args := laneRetireCall(leaf, txids, pos)

		q, err := dbTx.Query(ctx, sql, args...)
		if err != nil {
			return err
		}

		for q.Next() {
			var txid []byte
			if err := q.Scan(&txid); err != nil {
				q.Close()

				return err
			}

			gone[string(txid)] = struct{}{}
		}

		q.Close()

		return q.Err()
	})
	if err != nil {
		return map[string]struct{}{}, errors.NewStorageError("[utxoset] lane rule: delete %d identity rows of leaf %d", len(txids), leaf, err)
	}

	return gone, nil
}
