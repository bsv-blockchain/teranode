// Package utxoset is a delete-on-spend UTXO-set store.
//
// It inverts what the queue store of PR 684 (not in this repository) indexes. That store records a spend as the
// PRESENCE of a row in an append-only `spends` table and detects a double-spend as a
// unique-constraint violation, which means the indexed structure is the set of
// everything ever spent — measured at 392,884,647 rows and growing with every block.
// This store indexes only the live UNSPENT set — measured at 74,426,411 and roughly
// flat — and detects a double-spend by ABSENCE. A spend becomes a DELETE.
//
// That single DELETE does four jobs at once: it arbitrates the double-spend (zero rows
// affected means the outpoint is already gone), it is the decorate fetch (RETURNING
// hands back satoshis and locking script, so PreviousOutputsDecorate never parses a
// raw transaction), it is the reclaim (no sweep, no pruner, no pending_deletes), and it
// is the write. The DAH sweep, pruner, spent_bits fold, reconciler and stagnation
// monitor do not exist here — on the mainnet box those measured at 76.7% of all disk
// reads, 52% of statement WAL and 25-30% of CPU.
//
// "No background job that can fall behind" is NOT true, and the qualifier matters.
// Autovacuum is that job: this store makes roughly 33,000 dead tuples per block forever,
// each pass is a full scan of a partition index, and it is unmeasured at scale. What
// delete-on-spend removes is the RECLAIM backlog, whose watermark on the old store sat
// 5,567 to 6,227 blocks behind the tip. It does not remove vacuum, and the autovacuum
// threshold below is sized deliberately for that reason.
//
// Measured evidence behind the design (see docs/superpowers/specs/):
//   - index bloat plateaus at exactly 2.00x its bulk-build floor and fully reverses via
//     REINDEX CONCURRENTLY (3.1 s per 10M entries)
//   - a packed 16-byte key costs 63.07 B per index entry at churn equilibrium, against
//     81.3 B for a bytea32 key
//
// Two claims that used to sit here have been REMOVED rather than softened, because
// neither has a source anywhere in this repository:
//
//   - "UTXO index 8.4 GB at the projected tip, vs a 25 GB budget". That figure is the
//     post-REINDEX floor at an assumed UTXO count, not a steady state, and the count it
//     assumed is the least certain input in the whole design. The honest position is that
//     nobody has run gettxoutsetinfo on a synced SV Node, so the tip index size is unknown.
//   - "19x less WAL per spend and 23x fewer full-page images than append-only".
//     Reconstructed from the underlying figures the best case is nearer 11.5x and 12.5x,
//     and the ratio INVERTS at high UTXO counts, because delete-on-spend does not avoid
//     the index write, it defers it to vacuum. Quote no ratio here until one is measured.
//
// M1 scope: the UTXO table, the spend journal and the block/chunk ledger. The tx_meta
// partition arrives in M3.
//
// The journal is undo insurance and nothing else. It once doubled as the prune engine --
// a retiring partition was the list of parents to re-examine -- which made it load-bearing
// from genesis even below the hardcoded checkpoint, where a reorg is impossible by rule.
// It no longer is: a mined transaction claims on tx_mined, its UTXOs carry the height and
// block that made them, and retiring its identity is dropping the partition it lives in. See
// the spend_journal DDL comment below for what that leaves the journal doing.
package utxoset

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// NumLeaves is the partition count. Deliberately 8, matching the queue store of PR 684 (not in this repository).
//
// Partitioning is BY LIST on leaf = txid[0] & 7 — derived from the TXID, not from the
// outpoint and not by hashing ukey. Every output of one transaction must co-locate in a
// single leaf, otherwise the BIP30 probe, SetLocked, freeze and reorg restore each fan
// out across all 8 partitions. That fan-out is the 21x by-hash penalty the PR 684 queue
// store's invariant 6 exists to prevent.
const NumLeaves = 8

// LeafFor returns the partition a txid routes to. Computed Go-side so both sides share
// one routing function and Go never has to reimplement PostgreSQL's hash_any on bytea.
func LeafFor(txid []byte) int16 {
	if len(txid) == 0 {
		return 0
	}

	return int16(txid[0] & (NumLeaves - 1))
}

// Pack builds the UTXO table's key: the first 12 bytes of the txid followed by the vout as
// big-endian uint32. Sixteen bytes, stored as a uuid.
//
// PostgreSQL's uuid is typlen 16 / typalign 'c', so it occupies exactly 16 bytes with no
// padding and compares bytewise — which is what lets prefix-first packing turn "every
// output of parent P" into a range scan rather than a separate index.
//
// The key is NON-UNIQUE by design and this is load-bearing. A 96-bit prefix can collide,
// so identity is established by the full 32-byte txid carried on the row and rechecked in
// every predicate; a collision then costs one extra heap visit and never a wrong answer.
// A UNIQUE 96-bit key would be a consensus bug: 2^48 of attacker work to make a
// legitimate output fail to create.
func Pack(txid []byte, vout uint32) [16]byte {
	var k [16]byte

	copy(k[:12], txid)
	k[12] = byte(vout >> 24)
	k[13] = byte(vout >> 16)
	k[14] = byte(vout >> 8)
	k[15] = byte(vout)

	return k
}

// Flag bits on utxo.flags.
const (
	FlagFrozen      int16 = 1 << 0
	FlagLocked      int16 = 1 << 1
	FlagConflicting int16 = 1 << 2
	FlagCoinbase    int16 = 1 << 3
)

// schemaSQL is the M1 schema: the UTXO table, the spend journal, and the ledger that makes
// block application idempotent. tx_meta is not here yet.
const schemaSQL = `
-- ---------------------------------------------------------------------------
-- THE UTXO TABLE. One row per spendable output. Inserted once, deleted once.
--
-- The UTXO carries the height and block of the transaction that created it, exactly as
-- SV Node's UTXO carries nHeight. mined_height = 0 is the unconfirmed sentinel because no
-- spendable UTXO exists at height 0 -- genesis pays nobody -- so a mempool create can use
-- it without colliding with a real block. block_id = 0 must stay legitimate rather than
-- becoming a second sentinel: the seed tool writes it (cmd/seeder/seeder.go:674-681) and
-- block validation treats it as the genesis block's id (model/Block.go:47).
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS utxo (
    satoshis        BIGINT   NOT NULL,
    created_height  INTEGER  NOT NULL,   -- first sight; keys the tx_body partition; restored verbatim
    spendable_from  INTEGER  NOT NULL,   -- coinbase maturity and ReAssignUTXO delay
    mined_height    INTEGER  NOT NULL DEFAULT 0, -- height of the block containing the creating tx; 0 = unconfirmed
    block_id        INTEGER  NOT NULL DEFAULT 0, -- blockchain store id of that block; 0 is legitimate (genesis, seeder)
    leaf            SMALLINT NOT NULL,   -- txid[0] & 7; the partition key
    flags           SMALLINT NOT NULL DEFAULT 0,
    ukey            UUID     NOT NULL,   -- pack(txid, vout). NON-UNIQUE by design.
    txid            BYTEA    NOT NULL,   -- full 32 bytes: the authorising identity
    script          BYTEA    NOT NULL,   -- locking script; serves decorate directly
    hash_override   BYTEA                -- NULL except after ReAssignUTXO
) PARTITION BY LIST (leaf);

-- ---------------------------------------------------------------------------
-- THE LEDGER. Replay safety.
--
-- The UTXO table's key is non-unique, so there is no ON CONFLICT (txid, vout) to make
-- create idempotent. A block arriving twice, arriving out of order, or being
-- re-applied after a crash must therefore be rejected by ground truth: a durable
-- record written in the SAME transaction as the work it describes. This is what
-- keeps invariant 5 intact — nothing is authorised by a counter.
-- ---------------------------------------------------------------------------
-- ---------------------------------------------------------------------------
-- THE SPEND JOURNAL. svnode's rev*.dat, in a table.
--
-- A delete-on-spend store destroys the row, so a reorg or a conflict resolution has
-- nothing to restore FROM unless the payload is captured at the moment it is deleted.
-- Re-deriving it from the block is not an option: this node retains 696 KB of blocks
-- against 2,838 GB of chain, and the subtree data it does keep is not in extended
-- format, so it records WHICH outpoints a block consumed and none of their satoshis or
-- scripts.
--
-- The journal row is therefore written in the SAME STATEMENT as the delete, not merely
-- the same transaction -- see spendJournalSQL. It carries every field needed to
-- reconstruct the UTXO row byte-for-byte, including hash_override, because
-- ReAssignUTXO splices an operator-supplied utxo hash that is NOT derivable from
-- (txid, vout, satoshis, script); recomputing it on restore would silently reverse a
-- court-ordered reassignment.
--
-- spending_txid is an ownership token, deliberately NOT indexed: a restore must match
-- the spender that actually took the UTXO, so a stale reorg record whose output has
-- since been re-spent by a different transaction matches nothing and is a no-op rather
-- than resurrecting a UTXO someone else now owns.
--
-- RANGE partitioned by spent_height so retiring it is DROP TABLE -- O(1), no scan, no
-- vacuum, no background job that can fall behind. Age clusters by insert time by
-- definition, which is why partition-drop works here and did not for the rejected
-- epoch-slab design (there, garbage clustered by SPEND time, which is decorrelated
-- from creation).
--
-- IT IS UNDO INSURANCE, AND ONLY THAT.
--
-- It used to be the PRUNE ENGINE as well, and that is why it had no off-switch. A spend
-- deletes one UTXO row and signals nothing, so "that transaction's last output has now
-- gone" was a fact about absence recorded nowhere else, and the journal recorded it for
-- free: every spend writes a row, rows are grouped by height, and a retiring partition
-- therefore WAS the list of transactions to re-examine. Retiring an identity needed that
-- list, so the journal was load-bearing even below the hardcoded checkpoint where a reorg
-- is impossible by rule.
--
-- It is not any more. A mined transaction claims on tx_mined, in 288-block partitions, and its
-- UTXOs carry the height and block of the transaction that made them, so retiring its
-- identity is dropping a partition and nothing has to be re-examined at all. What is left here
-- is a restore, by outpoint, of a spend inside the retention window. Measured cost of
-- keeping it: 354.8 bytes of WAL and 12.9 microseconds per spend, about 6% of the per-block
-- budget in the worst band. Cheap enough that it stays on below the checkpoint too, rather
-- than adding a second write path that only the tip exercises.
--
-- IT IS ALSO THE LAST RECORD OF A FULLY-SPENT OLD PARENT.
--
-- mined_height and block_id are copied off the UTXO at the moment the spend destroys it. The
-- rule the design started from was that nothing mutable goes into the journal payload, and
-- that rule is about the RESTORE, which must keep re-resolving block facts at restore time
-- because a reorg can move a still-live parent to a different block. It is not about the
-- READ. These two columns are settled facts by the time anything reads them: a UTXO carries
-- them only once the block path wrote them or partition retirement stamped them, and the only
-- reader is the lookup step that runs when identity, membership, preservation and the UTXO
-- have ALL missed. That is exactly the fully-spent parent older than the membership
-- retention, whose block is at least 1440 deep and cannot change.
--
-- Without them that parent is in no table at all, and model/Block.go's checkParentTransactions
-- asks about it on most blocks above the highest checkpoint: 96 percent of a block's
-- out-of-block parents have no UTXO left by the time block validation asks. getParentTxMetaBlockIDs
-- turns not-found into BlockIncompleteError, which callers retry rather than persist, so the
-- block retries forever. Both the base branch and aerospike keep a fully-spent parent
-- answerable for a window AFTER the spend; this is how that property comes back.
--
-- The two retentions are counted from DIFFERENT clocks and the sets are not nested: membership
-- retires 1440 blocks after the parent was MINED, the journal 1440 blocks after the UTXO was
-- SPENT. A parent mined at 500,000 and spent at 900,001 lost its partition at 501,440 and keeps
-- its journal row until 901,441.
--
-- DEFAULT 0 on both is the unconfirmed sentinel, and the read step filters mined_height > 0
-- for it: a mempool parent's spend journals no block, and reporting block id 0 for it would be
-- a lie block validation cannot tell from genesis, whose id really is 0.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS spend_journal (
    spent_height    INTEGER  NOT NULL,
    spending_vin    INTEGER  NOT NULL DEFAULT 0,
    satoshis        BIGINT   NOT NULL,
    created_height  INTEGER  NOT NULL,
    spendable_from  INTEGER  NOT NULL,
    flags           SMALLINT NOT NULL,
    mined_height    INTEGER  NOT NULL DEFAULT 0,
    block_id        INTEGER  NOT NULL DEFAULT 0,
    ukey            UUID     NOT NULL,
    txid            BYTEA    NOT NULL,
    spending_txid   BYTEA    NOT NULL,
    script          BYTEA    NOT NULL,
    hash_override   BYTEA
) PARTITION BY RANGE (spent_height);

-- spending_vin is WHICH INPUT of spending_txid took the UTXO. GetSpend publishes it through the
-- asset API, and nothing else in the store can recover it: the inpoints on the spender's
-- identity row are parent-major and deduplicated, so they do not keep the input order, and the
-- body is optional and ages out on its own clock.
--
-- It sits second so it costs NO bytes: satoshis is 8-aligned, so the four bytes after
-- spent_height were alignment padding. There is no migration for it, like every other column
-- here: a database whose journal predates it is refused at startup (assertJournalHasVin) and
-- needs a fresh sync.

-- ---------------------------------------------------------------------------
-- CONFLICT BOOKKEEPING. One row per (contested parent, losing child).
--
-- A transaction that loses a double-spend race is kept rather than discarded, because
-- resolving the race later has to find it, and finding it means asking the PARENT whose UTXO
-- was contested. This table IS that route.
--
-- It is a side table rather than a column on tx_ident, and that is a correctness requirement
-- rather than normalisation for its own sake. A contested parent is very often MINED, and a
-- mined transaction has no identity row at all: the longest-chain stamp moved it into
-- tx_mined. A column on tx_ident therefore had nowhere to land the note, so the write was a
-- zero-row update and the route silently did not exist -- and the stamp had to REFUSE to move
-- any row carrying the column, pinning contested transactions in the mempool table forever.
-- Keyed on the txid alone, this answers for a parent in either table, or in neither.
--
-- RANGE partitioned on noted_height, in the SAME 288-block partitions as the spend journal and
-- created by the same DDL statement, so a partition exists whenever its journal leaf does. It is
-- dropped in the same pass and on the same cutoff, which is the honest retention: the journal
-- is what conflict resolution restores the losing spends FROM, so a note whose journal leaf
-- has gone can no longer be acted on.
--
-- noted_height is the store's CURRENT chain height at the moment of noting, not a property of
-- either transaction. It is bookkeeping about a race happening now.
--
-- The uniqueness is PER PARTITION, deliberately, and the reader deduplicates. A unique index on
-- a partitioned table must include the partition key, so a global UNIQUE (parent_txid,
-- child_txid) is not available without noted_height in it -- which would defeat the purpose,
-- since the same pair noted at two heights would then be two legal rows anyway. So each
-- partition carries a plain UNIQUE (parent_txid, child_txid), the inserts are ON CONFLICT DO
-- NOTHING against it, and the read is SELECT DISTINCT: a repeated note inside one partition
-- writes nothing, and the same pair noted in two partitions reads back once.
--
-- That pair index is the partition's ONLY index, and it serves the reads too, because
-- parent_txid leads it and every read here is by parent_txid. See ensureSpendJournalPartition
-- for the DDL and the measurement.
--
-- NO DEFAULT PARTITION, for the reason tx_body gives: a default partition makes
-- ALTER TABLE ... DETACH PARTITION ... CONCURRENTLY impossible on every other partition.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS conflict_children (
    noted_height    INTEGER NOT NULL,
    parent_txid     BYTEA   NOT NULL,
    child_txid      BYTEA   NOT NULL
) PARTITION BY RANGE (noted_height);

-- ---------------------------------------------------------------------------
-- THE CONFLICT-RESOLUTION WRITE-AHEAD LOG. One row per in-flight resolution.
--
-- ProcessConflicting and its reverse mutate several transactions' state in sequence, and a
-- process killed between two of those steps leaves the set half-moved with nothing recording
-- that it was ever asked for. The row goes in BEFORE the first mutation and comes out AFTER
-- the last, so anything still here at startup is work a crash interrupted, and block assembly
-- replays it (BlockAssembler.go:936).
--
-- intent_id is the caller's deterministic hash over kind, block, height and the SORTED tx
-- hashes (utxo.ConflictIntent.IntentID), which is what makes Begin idempotent: a crash-retry
-- of the same operation, in whatever hash order, writes the same key and ON CONFLICT DO
-- NOTHING absorbs it. The length CHECK is there because the id is the primary key and a short
-- one would silently make a different intent addressable.
--
-- tx_hashes is the operation's hash list concatenated, 32 bytes each, in the order the caller
-- gave. Not an array type: the read splits it once at startup and nothing ever queries INTO
-- it, so a bytea costs one column and no per-element overhead.
--
-- Unpartitioned and unindexed beyond the key. In-flight resolutions number in the ones, the
-- table is read exactly once per process start, and every write is by primary key.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS conflict_intents (
    intent_id    BYTEA   PRIMARY KEY CHECK (length(intent_id) = 32),
    kind         TEXT    NOT NULL,
    block_height INTEGER NOT NULL,
    block_hash   BYTEA   NOT NULL,
    tx_hashes    BYTEA   NOT NULL,
    started_at   BIGINT  NOT NULL,
    recovery     BYTEA
);

-- recovery is a forward resolution's checklist (utxo.ConflictRecovery): the before-image of
-- every owner and flag it changes, and how far it got. A database made before the column
-- existed gets it here; the table holds the resolutions in flight, so the change is instant.
ALTER TABLE conflict_intents ADD COLUMN IF NOT EXISTS recovery BYTEA;

CREATE TABLE IF NOT EXISTS applied_block (
    height       INTEGER NOT NULL,
    block_hash   BYTEA   NOT NULL,
    chunk_size   INTEGER NOT NULL,   -- re-offering a block with a different chunk_size
                                     -- must fail loudly, never silently re-cut
    chunk_count  INTEGER NOT NULL,
    completed    BOOLEAN NOT NULL DEFAULT FALSE,
    applied_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (block_hash)
);
CREATE INDEX IF NOT EXISTS applied_block_height ON applied_block (height);

CREATE TABLE IF NOT EXISTS applied_chunk (
    block_hash   BYTEA   NOT NULL,
    chunk_idx    INTEGER NOT NULL,
    PRIMARY KEY (block_hash, chunk_idx)
);

-- ---------------------------------------------------------------------------
-- CONTAINMENT. One row says that block B at height h contains transaction T.
--
-- Several competing blocks can each have a row for the same transaction, and no row says
-- which of them won: a chain switch cannot make "block B contains T" false, so the rows are
-- never rewritten, only inserted (ON CONFLICT DO NOTHING, so any number of writers in any
-- order leave identical contents) and point-deleted by an un-mine of the one block named.
-- The identity row of a transaction seen before its block is NOT moved here when a block
-- records it; the two coexist until the deep stamp of build step 5 writes the block onto the
-- transaction's UTXOs and deletes the identity row.
--
-- It is RANGE partitioned by mined_height in 288-block partitions and dropped whole, so reclaim
-- is a catalog operation with nothing to fall behind on. Until the stamp exists a partition
-- drops on the old rule (upper bound 1440 blocks below the pruner's height) and only while
-- tx_ident is empty; see dropTxMinedWindowsBelow.
--
-- The primary key LEADS with txid. PostgreSQL requires the partition key inside a partitioned
-- table's primary key but not at its head, and a height-leading key cannot be probed by
-- transaction id: on 18 it becomes a skip scan over every distinct height in the partition.
-- Every by-id lookup here is one descent per live partition, six at 288-block partitions.
--
-- There is deliberately NO insertion counter. Reads return a transaction's rows in
-- (mined_height, block_id) order, which for one transaction id is the primary key's own order.
-- Nothing may rank rows by arrival, because more than one caller records the same blocks with
-- no ordering between them, and the old counter was read as "the earliest row is the winner"
-- at three sites, each of which stamped a reorg loser onto a UTXO.
--
-- The payload columns are what a transaction needs if it is un-mined; below the checkpoint
-- tx_inpoints is written NULL because nothing there can un-mine.
--
-- fee is carried because tx_ident carries one and record-mined copies that row's payload here.
-- A transaction un-mined back to the unmined set is handed to block assembly, which prices it,
-- so dropping the column would silently zero the fee of every reorged transaction. It is
-- nullable because the block path has no fee to carry: a create below the checkpoint writes
-- NULL, exactly as the identity claim does.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS tx_mined (
    txid            BYTEA    NOT NULL,
    mined_height    INTEGER  NOT NULL,
    block_id        INTEGER  NOT NULL,
    subtree_idx     INTEGER  NOT NULL,
    created_height  INTEGER  NOT NULL,
    size_in_bytes   INTEGER,
    fee             BIGINT,
    tx_inpoints     BYTEA,
    locktime        INTEGER,
    created_at      BIGINT,
    flags           SMALLINT NOT NULL DEFAULT 0,
    CONSTRAINT tx_mined_ck CHECK (length(txid) = 32),
    PRIMARY KEY (txid, mined_height, block_id)
) PARTITION BY RANGE (mined_height);

-- The three floors of the containment table, on one row held to one by CHECK (id = 0).
--
-- floor is the highest tx_mined partition ever dropped, plus one, and it is a PARTITION NUMBER.
-- ensureTxMinedPartition refuses to create a partition at or below it: a block re-offered more
-- than 1440 blocks after its first application would otherwise recreate its partition and claim
-- every transaction in it afresh, and the UTXO table has no uniqueness on the outpoint to
-- stop the UTXOs doubling.
--
-- stamp_fence and stamp_complete_floor are HEIGHTS, the exclusive upper bound of the highest
-- partition whose deep stamp has started and completed respectively. They are created now and
-- written by nothing until the stamp of build step 5 exists, except by the interim drop, which
-- raises all three together so that the ordering constraint holds on a database the interim
-- build made: W x floor <= stamp_complete_floor <= stamp_fence, W being the database's tx_mined
-- partition width (288 at the default retention, written in by schemaFor). The constraint is in the DDL
-- from the first build that has the columns because there is no migration, so a constraint
-- added later would never reach a database an earlier build created.
CREATE TABLE IF NOT EXISTS tx_mined_floor (
    id                    SMALLINT PRIMARY KEY CHECK (id = 0),
    floor                 INTEGER  NOT NULL,
    stamp_fence           INTEGER  NOT NULL DEFAULT 0,
    stamp_complete_floor  INTEGER  NOT NULL DEFAULT 0,
    CONSTRAINT tx_mined_floor_order
        CHECK (floor * 288 <= stamp_complete_floor AND stamp_complete_floor <= stamp_fence)
);
INSERT INTO tx_mined_floor (id, floor) VALUES (0, 0) ON CONFLICT DO NOTHING;

-- One row per tx_mined partition that has been stamped and not yet dropped: the tip height
-- at which the partition's stamp completed, plus the margin section 6 of the design defines.
-- Only the stamp writes it and only the drop reads and deletes it; no reorg, un-mine,
-- invalidation or unspend path touches it, which is what keeps it from being the per-partition
-- marker table that was rejected. Created now, unused until the stamp of build step 5.
CREATE TABLE IF NOT EXISTS tx_mined_stamped (
    window_start  INTEGER PRIMARY KEY CHECK (window_start >= 0 AND window_start % 288 = 0),
    stamped_at    INTEGER NOT NULL
);

-- ---------------------------------------------------------------------------
-- THE PRESERVED PARENT. One row per transaction the pruner asked to keep alive past the
-- tx_mined partition that would otherwise have retired it.
--
-- It exists for one case, the lingering unmined child. A parent whose partition has been dropped
-- and whose UTXOs are all spent is GONE, and that is right: nothing on the consensus path can
-- ask about a transaction that is 1440 blocks buried and has no live output. The exception is
-- an unmined child still sitting in block assembly, which will be validated again the day it
-- is finally mined and needs its parent's facts to be validated against. The pruner names
-- exactly those parents each cycle -- see PreserveParentsOfOldUnminedTransactions -- and this
-- table is where the answer for them survives.
--
-- It is TINY, and by construction rather than by hope. Nothing writes here on the block path
-- or the validator's path; the only writer is the pruner's phase 1, and it names only the
-- parents of transactions that have been waiting longer than the retention window. An
-- ordinary mempool that keeps up puts nothing in it at all.
--
-- The payload is the FULL membership payload, not just the block, because this row has to
-- answer exactly what the tx_mined row it copies would have answered: a thinner row would
-- hand block assembly a parent with no fee, no size and no inputs, which is a different
-- record rather than a slower one. See readPreserved for the read and minedRow.toMeta for
-- the conversion the two share.
--
-- This is the store-side version of what aerospike does with its preserveUntil bin: same
-- pruner, same two calls, same expiry height, but expressed as a row that outlives a dropped
-- partition instead of a bin that suppresses a delete. preserve_until is that height, and
-- ProcessExpiredPreservations deletes every row that has reached it.
--
-- NOT partitioned, deliberately. It is keyed by transaction id alone and read by primary key,
-- its rows leave by an expiry height that has nothing to do with any partition's bounds, and it
-- is small enough that a delete plus autovacuum costs nothing worth a catalog operation.
--
-- The primary key is its ONLY index. Every read is by transaction id, which the key serves,
-- and the expiry sweep is a once-per-block scan of a table this small; an index on
-- preserve_until would be write amplification for a plan that has nothing to gain.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS preserved_parent (
    txid            BYTEA    PRIMARY KEY CHECK (length(txid) = 32),
    mined_height    INTEGER  NOT NULL,
    block_id        INTEGER  NOT NULL,
    subtree_idx     INTEGER  NOT NULL,
    created_height  INTEGER  NOT NULL,
    fee             BIGINT,
    size_in_bytes   INTEGER,
    tx_inpoints     BYTEA,
    locktime        INTEGER,
    created_at      BIGINT,
    flags           SMALLINT NOT NULL DEFAULT 0,
    preserve_until  INTEGER  NOT NULL
);

-- ---------------------------------------------------------------------------
-- THE IDENTITY TABLE. One row per transaction the store saw BEFORE any block contained it.
--
-- A row here does not mean the transaction is unmined. The marker, off_chain_since, says
-- that: NULL means the last thing the store was told is that a main-chain block contains the
-- transaction. A row with a NULL marker is a mined transaction waiting for the deep stamp, or
-- at utxostore_laneMigration lanes for the pruner's lane rule.
--
-- Recording a block against a transaction does NOT move the row anywhere. Containment is one
-- row per (transaction, block) in tx_mined and has that one home; the identity row stays
-- until the stamp of build step 5 writes the block onto the transaction's UTXOs and deletes
-- it, until Delete removes the transaction outright, or at utxostore_laneMigration lanes until
-- the pruner's lane rule deletes it. Nothing else deletes an identity row, and nothing but the
-- unmined create inserts one. The packed block list this table used to carry is gone with the
-- move it drove.
--
-- Conflict bookkeeping used to pin a row here too, because it lived in a column of this table
-- and tx_mined had nowhere to put it. It is a side table now (see conflict_children above),
-- keyed on the txid alone.
--
-- Partitioned BY LIST (leaf), the same eight-way split as utxo, and never by
-- created_height. Three reasons, worst first:
--
--   1. created_height is NOT a property of the transaction. A mempool create writes
--      tip+1, a guess; a block-application create of the SAME transaction writes the
--      block's height. One block of mempool residency makes them differ, so a key
--      including created_height admits the ordinary mempool-then-mined duplicate --
--      which is the "two outputs became four" failure this table exists to stop.
--   2. Fifteen Store methods take a txid and no height at all, and two of the
--      highest-volume ones have no height field in their argument type, so they could
--      not supply one even after an interface change.
--   3. Height only ever bought a partition drop, and a partition holds transactions whose
--      UTXOs are still unspent, so it could never fire.
--
-- leaf is a REAL stored column. PARTITION BY LIST ((get_byte(txid,0) & 7)) is accepted
-- but then postgres bans every unique constraint on the table, and a GENERATED column
-- cannot be a partition key -- verified on 17.11 and 18.6, including 18's new VIRTUAL
-- generated columns.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS tx_ident (
    leaf                 SMALLINT NOT NULL,   -- txid[0] & 7; the partition key
    txid                 BYTEA    NOT NULL,   -- full 32 bytes: THE identity
    created_height       INTEGER  NOT NULL,   -- first sight; immutable
    off_chain_since      INTEGER,             -- see the comment on the index below
    fee                  BIGINT,
    size_in_bytes        INTEGER,
    tx_inpoints          BYTEA,
    locktime             INTEGER,
    created_at           BIGINT,
    flags                SMALLINT NOT NULL DEFAULT 0,

    -- LOAD-BEARING, and not defensive tidiness: this IS the global uniqueness rule.
    --
    -- Postgres enforces PRIMARY KEY (leaf, txid) only WITHIN a partition. Verified on
    -- 17.11 and 18.6: the same txid under leaf 0 and leaf 1 is ACCEPTED, two rows, and
    -- ON CONFLICT (leaf, txid) DO NOTHING reports the second as a fresh insert. Seven of
    -- the eight wrong values are in range, so no mistake fails safe.
    --
    -- The length test must come first and share the AND. get_byte on an empty bytea
    -- RAISES, where LeafFor returns 0 for an empty txid; the short-circuit turns that
    -- divergence into a clean constraint violation instead of an error from inside the
    -- expression.
    CONSTRAINT tx_ident_ck CHECK (length(txid) = 32 AND leaf = (get_byte(txid, 0) & 7)),
    PRIMARY KEY (leaf, txid)
) PARTITION BY LIST (leaf);

-- ---------------------------------------------------------------------------
-- THE BODY. Serialized transaction bytes, and nothing else.
--
-- This is the ONE part of a transaction whose life is bounded by a horizon rather
-- than by its UTXOs. Everything on tx_ident is pinned while any output is unspent,
-- at any age, because the validator reads the parent's block ids and heights for
-- every input it spends. Keeping the bytes there too would make the transaction
-- archive permanent for that whole population: measured at 136 GB of out-of-line
-- storage today against roughly 95 GB free on the mainnet box, and past the disk
-- at the projected tip.
--
-- RANGE partitioned on created_height so reclaim is dropping a file. Measured on
-- 18.6: a partition drop returned 883 MB to the operating system for 228 KB of
-- crash-recovery journal, where the equivalent delete plus vacuum returned 128 KB
-- for 1.75 GB.
--
-- Uniqueness here is LOCAL to a partition, and that is fine rather than a
-- compromise: tx_ident already guarantees the txid appears once globally, and the
-- claim gates this insert, so two rows for one txid cannot be written.
--
-- NO DEFAULT PARTITION, ever. On 18.6 a default partition makes
-- ALTER TABLE ... DETACH PARTITION ... CONCURRENTLY impossible on every other
-- partition of the table, and the concurrent form is what keeps a drop from
-- blocking readers.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS tx_body (
    created_height  INTEGER NOT NULL,
    txid            BYTEA   NOT NULL,
    raw_tx          BYTEA,
    PRIMARY KEY (created_height, txid)
) PARTITION BY RANGE (created_height);

-- ---------------------------------------------------------------------------
-- THE CARRIED BODY. The bytes of a transaction that is still waiting to be mined when its
-- tx_body partition ages out.
--
-- A waiting transaction can still be mined, and for a block this node assembled no subtree
-- data file exists until the block persister builds one from this store's bodies. Dropping
-- the bytes with the partition failed that block for good. SQL and Aerospike keep an unmined
-- transaction's body for as long as it waits; this table is how this store does the same.
--
-- A side table, not a copy into a newer tx_body partition, because a body is found by
-- (created_height, txid) from the identity or containment row, and created_height is
-- immutable there: a copy under a newer height would be unreachable, and moving the pointer
-- instead races SetMined, which copies created_height into tx_mined in its own statement.
--
-- Keyed by txid alone, so a second carry of the same transaction is a conflict rather than a
-- second row, and a read is one primary-key probe. The pruner writes it (carryUnminedBodies)
-- and deletes from it (reclaimCarriedBodies); nothing on the block or validator path does. It
-- holds the transactions that waited longer than the body horizon, the ones mined recently, and
-- at utxostore_laneMigration lanes those that still have an identity row. NOT partitioned, for the
-- reasons preserved_parent gives.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS tx_body_carry (
    txid    BYTEA PRIMARY KEY CHECK (length(txid) = 32),
    raw_tx  BYTEA NOT NULL
);

-- The height below which the last reclaim of tx_body_carry deleted the carried bodies of mined
-- transactions: the pruner's height, which is the block persister's archived height, less the
-- body horizon. One row, held to one by CHECK (id = 0), written by the reclaim in the statement
-- that deletes. A carried body of a transaction that is not waiting (at utxostore_laneMigration
-- lanes, that has no identity row) exists only if one of its blocks is above this height, so the
-- lookup reads it to decide whether a body-less record is
-- worth a probe of the carry table, in place of the chain tip, which a lagging persister leaves
-- arbitrarily far ahead of the reclaim. Absent until the first reclaim, which reads as 0.
CREATE TABLE IF NOT EXISTS tx_body_carry_floor (
    id               SMALLINT PRIMARY KEY CHECK (id = 0),
    reclaimed_below  INTEGER  NOT NULL
);
`

// partitionSQL is applied per leaf.
//
// fillfactor is 90, not 100. The only routine UPDATE is the two-phase-commit SetLocked
// release; at fillfactor 100 that becomes a non-HOT update which must write into the
// UTXO index. The tuple never changes size (flags and spendable_from are fixed
// width), so page slack keeps it HOT with zero index writes. This costs disk, not index
// budget. The box has never run block assembly with a mempool, so there is no local
// evidence either way — this is measurement M4.
const partitionSQL = `
CREATE TABLE IF NOT EXISTS utxo_p%[1]d PARTITION OF utxo FOR VALUES IN (%[1]d)
  WITH (fillfactor = 90,
        autovacuum_vacuum_scale_factor  = 0,
        -- Sized to the index, not pinned to a round number. This store makes roughly
        -- 33,000 dead tuples per block forever, so autovacuum is the one background job
        -- it does have, and unlike a pruner it CAN fall behind. Each pass is a full scan
        -- of this partition's index. At fat-band density 200,000 fires every 19 blocks,
        -- about 1.13 GB/block of index scanning, capping the node near 2.65 blk/s on that
        -- term alone; 1,000,000 gives ~0.23 GB/block for ~1.6 GB of resident dead rows.
        -- scale_factor stays 0 because the dead-row rate is proportional to block
        -- production, not to table size.
        autovacuum_vacuum_threshold     = 1000000,
        autovacuum_vacuum_cost_delay    = 0,
        autovacuum_vacuum_cost_limit    = 10000,
        autovacuum_analyze_scale_factor = 0.02);

-- The ONE index. There is deliberately no index on txid: every by-txid access is a
-- ukey range scan with a full-txid heap recheck. A (leaf, txid) index would cost
-- roughly 385M x 63 B = 24 GB and take the budget past 1.4x the entire allowance. Any query filtering on
-- txid without a ukey range bound is a review failure.
CREATE INDEX IF NOT EXISTS utxo_p%[1]d_ukey ON utxo_p%[1]d (ukey);

-- The identity partitions take the UTXO table's autovacuum block, for the same reason. This is
-- the MEMPOOL table now, and the ordinary mempool row is deleted at row level the moment a
-- longest-chain stamp moves it to tx_mined, so the dead-row rate here tracks block production
-- exactly as the UTXO table's does. The rows that stay behind on a stamp -- the ones naming
-- two blocks, and the ones carrying conflicting children -- are the fork and conflict
-- residue, a rounding error against a block's worth of ordinary transactions, so they do not
-- change that rate. The shipped default (20 percent dead tuples,
-- default throttling) meant a pass every twenty minutes or so per partition with the primary
-- key drifting toward its 2x bloat plateau between passes. The ALTER makes an existing
-- database converge; SET is catalog-only.
CREATE TABLE IF NOT EXISTS tx_ident_l%[1]d PARTITION OF tx_ident FOR VALUES IN (%[1]d)
  WITH (autovacuum_vacuum_scale_factor  = 0,
        autovacuum_vacuum_threshold     = 1000000,
        autovacuum_vacuum_cost_delay    = 0,
        autovacuum_vacuum_cost_limit    = 10000,
        autovacuum_analyze_scale_factor = 0.02);
ALTER TABLE tx_ident_l%[1]d
  SET (autovacuum_vacuum_scale_factor  = 0,
       autovacuum_vacuum_threshold     = 1000000,
       autovacuum_vacuum_cost_delay    = 0,
       autovacuum_vacuum_cost_limit    = 10000,
       autovacuum_analyze_scale_factor = 0.02);
`

// txIdentIndexSQL is the ONE secondary index tx_ident should ever carry.
//
// off_chain_since is a CACHED ANSWER TO A CHAIN QUESTION, not a timer, and it can never be
// derived here. An index only answers questions about columns on the row it indexes, and
// "is any block containing me on the main chain" is not one: the answer changes when a
// block is invalidated and no row changes. This store cannot see the chain at all -- it
// holds a pool, a pushed-in height and journal state -- so the answer has to be written
// down by the four paths that already learned it. NULL means the last thing we were told is
// that a MAIN-CHAIN block contains this transaction.
//
// The index is PARTIAL, covering only the mempool. Measured on PG 18.6 at 43,000,000 rows
// with a 43,100-transaction mempool: 524,288 bytes, which is 0.0122 bytes per table row and
// 0.016% of the primary key beside it. The reload it serves costs 3,484 page fetches with a
// fresh mempool against 978,145 for the sequential scan it would otherwise need.
//
// Do NOT add INCLUDE columns to make it index-only. Measured on 18.6: including
// tx_inpoints refuses any transaction with 82 or more inputs at INSERT time --
// "index row size 2720 exceeds btree version 4 maximum 2704" -- which is transaction
// intake down, not a slow path.
const txIdentIndexSQL = `
CREATE INDEX IF NOT EXISTS tx_ident_off_chain_idx ON tx_ident (off_chain_since)
    WHERE off_chain_since IS NOT NULL;

`

// CreateSchema installs the M1 schema with the database's partition widths. Idempotent. The widths
// reach only a database whose tables it creates: an existing table keeps the constraints it was
// created with, which is why the widths are the database's and never change.
func CreateSchema(ctx context.Context, pool *pgxpool.Pool, widths PartitionWidths) error {
	schema, err := schemaFor(widths)
	if err != nil {
		return err
	}

	if _, err := pool.Exec(ctx, schema); err != nil {
		return err
	}

	for i := 0; i < NumLeaves; i++ {
		if _, err := pool.Exec(ctx, fmt.Sprintf(partitionSQL, i)); err != nil {
			return err
		}
	}

	// After the partitions: an index on a partitioned parent is created on every existing
	// partition, and postgres adds it to any created later.
	if _, err := pool.Exec(ctx, txIdentIndexSQL); err != nil {
		return err
	}

	return assertSchemaShape(ctx, pool)
}

// widthLiterals are the two constraints in schemaSQL that name the tx_mined width, in the form the
// schema writes them at the reference width.
var widthLiterals = []string{
	"floor * 288 <= stamp_complete_floor",
	"window_start % 288 = 0",
}

// schemaFor is schemaSQL with the database's tx_mined width written into the constraints that name
// it. A constraint that holds only at 288 would refuse the first partition drop, or the first
// completion record, of a narrower database.
func schemaFor(widths PartitionWidths) (string, error) {
	schema := schemaSQL
	width := strconv.FormatUint(uint64(widths.TxMined), 10)

	for _, lit := range widthLiterals {
		if n := strings.Count(schema, lit); n != 1 {
			return "", errors.NewProcessingError("[utxoset] the schema names %q %d times, not once; the width cannot be written into it", lit, n)
		}

		schema = strings.Replace(schema, lit, strings.Replace(lit, "288", width, 1), 1)
	}

	return schema, nil
}

// openLaneColumns reports whether this database has lane_position on its identity tables, adding
// those three columns first when add is set, which New does at shadow. The columns are not in the
// schema, because a NULL in a row that has no other NULL adds a null bitmap, which is 8 bytes of
// heap and WAL per row with nothing to show for them. A database that has never had lane positions on keeps the
// rows main writes, until an operator installs the lane schema with PrepareLaneSchema. The other
// five lane columns arrive only that way, and this build writes them only once PrepareLaneSchema
// has installed them, so a start at shadow adds only those three identity columns.
//
// A process with lane positions off still looks, because the columns outlive the flag: on a database
// where they exist, the statements that copy a record's payload keep carrying the position. A process
// started before another one added the columns does not see them until it restarts, so move to
// shadow, or install the lane schema, with every process of a node stopped.
func openLaneColumns(ctx context.Context, pool *pgxpool.Pool, add bool) (bool, error) {
	if add {
		if err := addLanePositionColumns(ctx, pool, laneColumnMigrationLimit); err != nil {
			return false, err
		}

		return true, nil
	}

	for _, table := range laneColumnTables {
		found, err := schemaHas(ctx, pool, table, "lane_position")
		if err != nil || !found {
			return false, err
		}
	}

	return true, nil
}

// openLaneCopyColumns reports whether the database has the lane columns the copies need, beyond the
// three openLaneColumns opens: parent_lane_positions on every table that carries a record's
// payload (parents), and lane_position on utxo and spend_journal (coins). It only looks. These
// columns arrive with PrepareLaneSchema, run as the table owner with the node stopped, so a store
// opened at shadow without them writes what it can and counts the rest, and New refuses to open at
// lanes without them. Each needs the identity columns too, because the statements that write them are
// the lane forms.
func openLaneCopyColumns(ctx context.Context, pool *pgxpool.Pool, laneColumn bool) (parents, coins bool, err error) {
	if !laneColumn {
		return false, false, nil
	}

	if parents, err = schemaHasAll(ctx, pool, laneColumnTables, "parent_lane_positions"); err != nil {
		return false, false, err
	}

	if coins, err = schemaHasAll(ctx, pool, []string{"utxo", "spend_journal"}, "lane_position"); err != nil {
		return false, false, err
	}

	return parents, coins, nil
}

// schemaHasAll reports whether every one of tables has column.
func schemaHasAll(ctx context.Context, pool *pgxpool.Pool, tables []string, column string) (bool, error) {
	for _, table := range tables {
		found, err := schemaHas(ctx, pool, table, column)
		if err != nil || !found {
			return false, err
		}
	}

	return true, nil
}

// laneColumnTables are the identity and containment tables that carry the record's own
// lane_position, which the create path writes.
var laneColumnTables = []string{"tx_ident", "tx_mined", "preserved_parent"}

// laneOwnPositionColumns are the lane_position columns of laneColumnTables: the only lane columns
// that opening the store at shadow adds.
func laneOwnPositionColumns() []laneSchemaColumn {
	cols := make([]laneSchemaColumn, 0, len(laneColumnTables))
	for _, table := range laneColumnTables {
		cols = append(cols, laneSchemaColumn{table, "lane_position", "BIGINT"})
	}

	return cols
}

// laneSchemaColumn is one nullable lane column of the utxoset schema.
type laneSchemaColumn struct{ table, column, sqlType string }

// laneSchemaColumns are every lane column, in the order they are added. Each is nullable with no
// default, so adding it changes only the catalog and every row already stored reads NULL: no
// position, and nothing is rewritten.
//
//   - lane_position on tx_ident, tx_mined and preserved_parent is the record's own position.
//   - parent_lane_positions beside each tx_inpoints is the child's copy of its parents' positions,
//     eight bytes per distinct parent in tx_inpoints parent order (util/lane), so a lookup of the
//     child answers them without reading a parent.
//   - utxo.lane_position is the position of the transaction that created the output, and
//     spend_journal.lane_position the copy a spend takes of it, so a fully spent parent answered
//     from the journal, and an output Unspend restores from it, keep their position.
//
// Opening the store never adds the last five; PrepareLaneSchema does. Where they exist the store
// writes them, and each copy carries them where its source row has them (openLaneCopyColumns), with
// lane positions on or off, as it does lane_position; a create with lane positions off has none to
// write, so it writes NULL, and so does a create on the list path, which names no parents' positions.
var laneSchemaColumns = []laneSchemaColumn{
	{"tx_ident", "lane_position", "BIGINT"},
	{"tx_mined", "lane_position", "BIGINT"},
	{"preserved_parent", "lane_position", "BIGINT"},
	{"tx_ident", "parent_lane_positions", "BYTEA"},
	{"tx_mined", "parent_lane_positions", "BYTEA"},
	{"preserved_parent", "parent_lane_positions", "BYTEA"},
	{"utxo", "lane_position", "BIGINT"},
	{"spend_journal", "lane_position", "BIGINT"},
}

// laneColumnMigrationLimit is how long one addLaneColumns pass keeps retrying, across all its
// columns, before the store refuses to open, or PrepareLaneSchema fails, with the error. It only
// matters beside another process that keeps a transaction open on one of the tables for that long.
const laneColumnMigrationLimit = 5 * time.Minute

// PrepareLaneSchema installs every lane column of the utxoset schema on a database at any lane
// migration step, including off, before the historical conversion numbers anything. It writes no
// row. A database role that does not own the tables cannot add them; the database owner runs it,
// or runs the same ALTER TABLE ... ADD COLUMN IF NOT EXISTS statements by hand. Restart every
// process of the node afterwards so each one sees the same schema.
func PrepareLaneSchema(ctx context.Context, pool *pgxpool.Pool) error {
	return addLaneColumns(ctx, pool, laneSchemaColumns, laneColumnMigrationLimit)
}

// PrepareLaneSchema installs this store's lane columns; see the package function.
func (s *Store) PrepareLaneSchema(ctx context.Context) error {
	return PrepareLaneSchema(ctx, s.pool)
}

// LaneSchemaInstalled reports whether every lane column is installed. It implements
// utxo.LaneSchemaChecker, which teranode-cli prepare-lane-schema checks after the install.
func (s *Store) LaneSchemaInstalled(ctx context.Context) (bool, error) {
	for _, c := range laneSchemaColumns {
		found, err := schemaHas(ctx, s.pool, c.table, c.column)
		if err != nil || !found {
			return false, err
		}
	}

	return true, nil
}

// addLanePositionColumns gives the database the lane_position column of each of laneColumnTables,
// which is all that opening the store at shadow adds.
func addLanePositionColumns(ctx context.Context, pool *pgxpool.Pool, limit time.Duration) error {
	return addLaneColumns(ctx, pool, laneOwnPositionColumns(), limit)
}

// addLaneColumns gives the database the lane columns cols, nullable, with no default, no rewrite
// and no backfill. A row already stored reads NULL with no change to it. ADD COLUMN on a
// partitioned parent adds it to every attached partition, and a partition made later copies the
// parent's columns. A spend-journal leaf the pruner has detached and not yet dropped keeps its old
// columns; nothing reads it but the copy-forward, which names its columns.
//
// It does not live in schemaSQL because that script runs as one implicit transaction, and a lock
// taken there is held to its end. Altering the tables in it holds ACCESS EXCLUSIVE on tx_ident
// while waiting for tx_mined, so a node starting beside a running one stalls every query on
// tx_ident behind the longest transaction on tx_mined, and deadlocks against unMine, which takes
// those two tables in the other order. Here each column is its own transaction with a
// lock_timeout, so no table is held while waiting on another, and a query queued behind the ALTER
// waits at most the timeout for each lock it takes.
//
// The catalog check comes first because ALTER TABLE takes its lock before it looks, and every
// process that opens the store with lane positions on runs this. Once the columns exist this is
// catalog reads and no lock.
func addLaneColumns(ctx context.Context, pool *pgxpool.Pool, cols []laneSchemaColumn, limit time.Duration) error {
	// One deadline for the whole pass, as the SQL store does, so a pass of eight columns waits at
	// most limit, not eight times it.
	deadline := time.Now().Add(limit)

	for _, c := range cols {
		if err := addLaneColumn(ctx, pool, c, deadline); err != nil {
			return errors.NewStorageError("[utxoset] add %s to %s", c.column, c.table, err)
		}
	}

	return nil
}

func addLaneColumn(ctx context.Context, pool *pgxpool.Pool, c laneSchemaColumn, deadline time.Time) error {
	backoff := fenceRetryBackoffMin

	for {
		found, err := schemaHas(ctx, pool, c.table, c.column)
		if err != nil || found {
			return err
		}

		err = tryAddLaneColumn(ctx, pool, c)
		if err == nil || !isLockTimeout(err) || time.Now().After(deadline) {
			return err
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}

		backoff = min(2*backoff, fenceRetryBackoffMax)
	}
}

// tryAddLaneColumn is one attempt, in a transaction of its own.
func tryAddLaneColumn(ctx context.Context, pool *pgxpool.Pool, c laneSchemaColumn) error {
	dbTx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}

	defer func() { _ = dbTx.Rollback(ctx) }()

	if _, err := dbTx.Exec(ctx, fmt.Sprintf(`SET LOCAL lock_timeout = '%dms'`, fenceLockTimeout.Milliseconds())); err != nil {
		return err
	}

	if _, err := dbTx.Exec(ctx, `ALTER TABLE `+c.table+` ADD COLUMN IF NOT EXISTS `+c.column+` `+c.sqlType); err != nil {
		return err
	}

	return dbTx.Commit(ctx)
}

// spendJournalTablesMissingVinSQL names every spend-journal table that has no spending_vin
// column and is not a partition: the parent, and any leaf left standalone by a pruner pass
// interrupted between its DETACH and its DROP. An attached leaf always has its parent's columns.
// The standalone leaf matters because the next pruner pass copies forward out of it by name,
// reading spending_vin, so a database that passed on the parent alone would fail on that pass
// instead of at startup.
const spendJournalTablesMissingVinSQL = `
SELECT c.relname
  FROM pg_class c
  JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = current_schema()
   AND c.relkind IN ('r', 'p')
   AND c.relname ~ '^spend_journal(_[0-9]+)?$'
   AND NOT c.relispartition
   AND NOT EXISTS (SELECT 1 FROM pg_attribute a
                    WHERE a.attrelid = c.oid AND a.attname = 'spending_vin' AND NOT a.attisdropped)
 ORDER BY c.relkind DESC, c.relname
 LIMIT 1`

// assertJournalHasVin refuses a database whose spend journal predates spending_vin. Without
// the column every spend fails on its journal insert, so the refusal belongs at startup, with a
// message that says what to do. There is no in-place migration, by the same rule as every other
// column in this schema.
func assertJournalHasVin(ctx context.Context, pool *pgxpool.Pool) error {
	var name string

	err := pool.QueryRow(ctx, spendJournalTablesMissingVinSQL).Scan(&name)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}

	if err != nil {
		return errors.NewStorageError("[utxoset] check spend_journal for spending_vin", err)
	}

	return errors.NewConfigurationError(
		"[utxoset] this database's schema predates spend_journal.spending_vin (%s has no such column); there is no migration by design, so the node needs a fresh sync into a new database",
		name)
}

// requiredColumns are the facts that distinguish this schema from the one before it. A
// database missing any of them cannot serve this binary.
//
// A table name with an empty column asserts the table itself. tx_mined did not exist at all in
// the previous shape, so a database old enough to be missing it has to be refused by name
// rather than by column: information_schema.columns simply returns nothing for a table that is
// not there, and "tx_mined.txid is missing" would send an operator looking for a column.
var requiredColumns = []struct{ table, column string }{
	{"utxo", "mined_height"},
	{"utxo", "block_id"},
	{"tx_mined", ""},
	{"tx_mined_floor", "stamp_fence"},
	{"tx_mined_floor", "stamp_complete_floor"},
	{"tx_mined_stamped", ""},
	{"spend_journal", "mined_height"},
	{"spend_journal", "block_id"},
	{"conflict_intents", ""},
}

// forbiddenColumns are the facts that distinguish this schema from the one before it the
// other way round: columns the containment change DELETED. A database that still has one was
// written by the older schema, and every one of this binary's containment statements would
// fail against it at run time, not at startup.
//
// The distinguishing change of the containment build is mostly deletion, so without this list
// an unreset database would pass the required-columns loop above and fail on its first
// by-txid read instead. The insertion counter on tx_mined and the packed block list on
// tx_ident are the two columns that went.
var forbiddenColumns = []struct{ table, column string }{
	{"tx_mined", "seq"},
	{"tx_ident", "membership"},
}

// assertSchemaShape refuses to start against a database written by the previous schema.
//
// Fresh-sync-only is by design and there is no migration, but that design needs a gate. Every
// statement in CreateSchema is CREATE TABLE IF NOT EXISTS, so against a database from the
// previous shape it is a complete no-op on utxo -- the table is there, without mined_height
// and block_id -- creates tx_mined, tx_mined_floor, preserved_parent and conflict_children
// beside it, installs the functions, and reports success. New then returns a healthy store,
// and the first create to run fails with `column "mined_height" of relation "utxo" does not
// exist`. Every batch after it fails the same way, forever, and the columns the reshape
// removed are all nullable or defaulted, so nothing fails earlier or louder.
//
// One query converts that flood into a single startup refusal naming what is missing, and a
// second names what is still present when it should be gone. Both run as part of CreateSchema
// rather than beside it so that no caller can install the schema and skip the check.
func assertSchemaShape(ctx context.Context, pool *pgxpool.Pool) error {
	for _, req := range requiredColumns {
		found, err := schemaHas(ctx, pool, req.table, req.column)
		if err != nil {
			return errors.NewStorageError("[utxoset] check schema shape for %s", req.table, err)
		}

		if found {
			continue
		}

		return errors.NewConfigurationError(
			"[utxoset] this database was written by an older schema: %s is missing. There is no migration by design -- the store needs a fresh database, and the chain has to be re-synced into it",
			schemaName(req.table, req.column))
	}

	for _, gone := range forbiddenColumns {
		found, err := schemaHas(ctx, pool, gone.table, gone.column)
		if err != nil {
			return errors.NewStorageError("[utxoset] check schema shape for %s", gone.table, err)
		}

		if !found {
			continue
		}

		return errors.NewConfigurationError(
			"[utxoset] this database was written by an older schema: %s is still present. There is no migration by design -- the store needs a fresh database, and the chain has to be re-synced into it",
			schemaName(gone.table, gone.column))
	}

	return assertJournalHasVin(ctx, pool)
}

// schemaHas reports whether the current schema holds the table, or the column of the table
// when column is not empty.
func schemaHas(ctx context.Context, pool *pgxpool.Pool, table, column string) (bool, error) {
	var found bool

	if column == "" {
		err := pool.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM information_schema.tables
			                WHERE table_schema = current_schema() AND table_name = $1)`,
			table).Scan(&found)

		return found, err
	}

	err := pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM information_schema.columns
		                WHERE table_schema = current_schema() AND table_name = $1
		                  AND column_name = $2)`,
		table, column).Scan(&found)

	return found, err
}

// schemaName is the operator-facing name of a table or a column of it.
func schemaName(table, column string) string {
	if column == "" {
		return table
	}

	return table + "." + column
}
