package utxoset

import (
	"bytes"
	"context"
	"encoding/binary"
	"sort"
	"strconv"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/jackc/pgx/v5"
	"golang.org/x/sync/errgroup"
)

// The below-checkpoint netted write.
//
// Below the highest hardcoded checkpoint quick validation hands the store each block as lists of
// fixed ranges of transaction positions, with outpoint-only spends. This write applies such a
// list as chunks with no order between them, each chunk one database transaction that writes,
// for each new transaction of the chunk:
//
//   - its mined record, which is also the claim: inserted ON CONFLICT DO NOTHING, and a
//     transaction whose record already exists was written by an earlier attempt and is skipped;
//   - the deletes of the coins it spends from outside the list;
//   - its outputs that nothing in the list spends, as coins.
//
// It writes no spend-journal rows. Below the checkpoint no reader needs them: un-mine is refused
// there, the pruner reads no rows, and the two readers that used them on a repeat (the
// same-spender acceptance and the parent read of a fall-through to normal validation) are not
// reached, because a transaction that exists writes nothing and quick validation never falls
// through below the checkpoint.
//
// What makes any order of chunk commits safe is that the netting is computed from the list
// alone, never from what the store holds. A parent and its child in the list are the same
// pair on every attempt, so the parent's output the child spends is never a coin, whichever of
// the two committed first. Each chunk commits a transaction's record, deletes and coins together,
// so a transaction is either fully written or not at all, and a repeat writes exactly the ones
// that are missing.
//
// A transaction of the list can hold coins this write never wrote: one that reached the store
// unmined before its chunk (the identity route), which holds every output as a coin and has made
// its spends. It is not written again. Its chunk deletes its own outputs the list spends instead,
// so only the parent's chunk ever touches the parent's coins, a child never does, and the result
// is the same whichever commits first or whether the child's record already exists, as it can
// when the parent arrives between two attempts.
//
// Other writers can store a transaction of the list while this write runs. The node does not
// stop them during the sync: unsolicited legacy tx messages, propagation and the validator's
// Kafka consumer all store transactions in CATCHINGBLOCKS and LEGACYSYNCING. Two rules keep
// such a writer from leaving an output the list spends as a live coin.
//
//   - Each chunk takes the transaction lock of every transaction it holds, the lock every create
//     takes before its claim, and reads the identity rows again under that lock. A transaction
//     stored unmined before the lock takes the identity route. A writer that comes after it
//     waits for the chunk to commit.
//   - Each chunk writes the mined record of every transaction it holds, so a writer that comes
//     after the commit finds the record and its claim does not take. Without the record, a
//     transaction with no coin to write would be stored a second time as unmined, with every
//     output a coin, while its parent's chunk still runs.
//
// The first identity probe, before any chunk, only sizes the work. The read under the lock
// decides.
//
// A list that asks for locked creates writes its coins locked, exactly as the ordinary create
// does, because the plan takes the flag from the list's options. Netted outputs are never
// written, so they have nothing to lock, and a transaction that writes nothing has no coin for
// SetLocked to find, which it treats as nothing to do. SetLocked reaches a coin by its txid and
// key range alone, so the unlock needs no mined record, and finds the coins this write made.
//
// A coinbase is never in the list. Its create path is the one that refuses the historic
// duplicate coinbases, and that check is not repeated here.

// nettedBelowChunkTxs, when positive, fixes the transactions per chunk of the below-checkpoint
// netted write. Zero chooses the size from the list. A variable so a test can force one
// transaction per chunk.
var nettedBelowChunkTxs = 0

// nettedBelowMaxChunkOutputs is the most outputs a chunk of the below-checkpoint netted write
// holds; a chunk has one transaction at least. The chunks run in parallel and each holds its
// outputs several times while it writes: in its plan, in the sorted copies and in the encoded
// statement. On mainnet at block 814,043 on 2026-10-08 the chunks of a 30,595-transaction block
// held about 28 million outputs, the write used 13 GB, and the OOM killer stopped the node. At
// 200,000 the same block still peaked at about 7.7 GB, against the 6 GB target: 16 chunks held
// 3.2 million outputs at about 1.4 KB each. At 50,000 they hold 800,000, about 1.1 GB. A variable
// so a test can set a small limit.
var nettedBelowMaxChunkOutputs = 50_000

// nettedCoinsBatchRows is the most coin rows one statement of netBelowCoins writes, so a single
// transaction with millions of outputs does not build one statement of all of them. A variable
// so a test can set a small limit.
var nettedCoinsBatchRows = 50_000

// nettedCoinsBatchBytes is the most bytes one statement of netBelowCoins sends, each row counted at
// its script and batchRowOverhead. Postgres refuses a protocol message of 1 GB or more: on mainnet
// at block 863,817 on 2026-10-09, 50,000 rows with large scripts failed with "message body too
// large" on every attempt. A variable so a test can set a small limit.
var nettedCoinsBatchBytes int64 = 256 << 20

// nettedBodiesBatchRows and nettedBodiesBatchBytes bound one statement of the bodies netBelowCoins
// writes, each row counted at its body and batchRowOverhead, and one block-path create of the
// transactions a chunk finds stored unmined (planBatches). On mainnet at block 736,085 the
// bodies of one chunk went past the 1 GB message limit in a single statement and the block failed
// on every attempt. Variables so a test can set small limits.
var (
	nettedBodiesBatchRows        = 50_000
	nettedBodiesBatchBytes int64 = 256 << 20
)

// batchRowOverhead is the bytes of a row beside its one variable-width value: the fixed columns,
// the txid and the array framing of each value.
const batchRowOverhead = 128

// maxMessageBody is the largest protocol message body pgx sends, Postgres's own limit
// (PQ_LARGE_MESSAGE_LIMIT); a larger one fails with "message body too large" before it is sent.
// A variable so a test can set a small limit.
var maxMessageBody int64 = 0x3fffffff - 1

// rowBatches cuts rows, in sequence, into batches of at most maxRows rows and maxBytes bytes, each
// row counted at the length of its value and batchRowOverhead; a batch has one row at least, so a
// row larger than maxBytes is a batch of its own.
func rowBatches(rows []int, values [][]byte, maxRows int, maxBytes int64) [][]int {
	return sizedBatches(rows, func(r int) int64 { return int64(len(values[r])) + batchRowOverhead }, maxRows, maxBytes)
}

// planBatches cuts plan rows, in sequence, into batches of at most maxRows transactions and
// maxBytes bytes, each transaction counted at its body, its coins' scripts and batchRowOverhead
// for itself and each coin: what one createMinedPlanSQL statement of it sends.
func planBatches(p *createPlan, rows []int, maxRows int, maxBytes int64) [][]int {
	coins := make(map[string]int64, len(rows))
	for c, id := range p.utxoTxids {
		coins[string(id)] += int64(len(p.utxoScripts[c])) + batchRowOverhead
	}

	return sizedBatches(rows, func(r int) int64 {
		return int64(len(p.bodies[r])) + batchRowOverhead + coins[string(p.txids[r])]
	}, maxRows, maxBytes)
}

// sizedBatches cuts rows, in sequence, into batches of at most maxRows rows and maxBytes bytes,
// each row counted at size(row); a batch has one row at least.
func sizedBatches(rows []int, size func(int) int64, maxRows int, maxBytes int64) [][]int {
	var (
		batches [][]int
		start   int
		bytes   int64
	)

	for i, r := range rows {
		n := size(r)

		if i > start && (i-start >= maxRows || bytes+n > maxBytes) {
			batches = append(batches, rows[start:i])
			start, bytes = i, 0
		}

		bytes += n
	}

	if start < len(rows) {
		batches = append(batches, rows[start:])
	}

	return batches
}

// nettedBelowFault is a test hook called before each chunk of the below-checkpoint netted write
// commits, with the list positions of the chunk's transactions. An error from it stops that
// chunk there, as a crash would. nil in production.
var nettedBelowFault func(chunk []int) error

// nettedBelowHold is a test hook called before each chunk of the below-checkpoint netted write
// opens its database transaction, with the list positions of the chunk's transactions. nil in
// production.
var nettedBelowHold func(chunk []int)

const (
	nettedBelowMinChunk = 32
	nettedBelowMaxChunk = 256
)

// nettedBelowGate reports whether the list takes the below-checkpoint netted write. It does when
// it carries a block at or below the highest hardcoded checkpoint and its spends are
// outpoint-only, which is quick validation's fast path. A list that qualifies but asks for
// something this write does not model is refused with an error rather than written another,
// slower way.
//
// A list that asks for locked creates is not refused: quick validation sends one below the
// checkpoint whenever blockvalidation_quick_validate_skip_utxo_lock is off, which is its default,
// and unlocks the block's transactions with SetLocked once the block commits. The write gives
// each coin it writes the locked flag, as the ordinary locked create does (see netBelowCoins).
func (s *Store) nettedBelowGate(o *utxo.CreateOptions) (bool, error) {
	mi, mined := minedBlock(o.MinedBlockInfos)
	if !mined || !model.BelowCheckpoint(s.checkpoints, mi.BlockHeight) {
		return false, nil
	}

	if !o.IgnoreFlags.SkipUTXOHashCheck || !o.SkipExtendedInputs {
		return false, nil
	}

	if o.Frozen || o.Conflicting || o.SpendOnly || o.CreateOnly {
		return true, errors.NewProcessingError("[utxoset][SpendAndCreateMulti] a list below the checkpoint is netted, and the netted write does not model frozen, conflicting, create-only or spend-only creates")
	}

	// At lanes the write needs to know whether an earlier attempt at the block may have written it.
	if s.stopsMinedWrites() && o.BlockAttempt == nil {
		return true, errors.NewProcessingError("[utxoset][SpendAndCreateMulti] a list below the checkpoint at utxostore_laneMigration lanes needs utxo.WithBlockAttempt")
	}

	return true, nil
}

// nettedBelowWorkers is how many chunks run at once: the setting, at most half the pool.
func (s *Store) nettedBelowWorkers() int {
	n := 16
	if s.settings != nil && s.settings.UtxoStore.NettedBelowWorkers > 0 {
		n = s.settings.UtxoStore.NettedBelowWorkers
	}

	return max(1, min(n, int(s.pool.Config().MaxConns)/2))
}

// nettedBelowChunkSize spreads a list over the workers: at least nettedBelowMinChunk and at most
// nettedBelowMaxChunk transactions per chunk.
func nettedBelowChunkSize(n, workers int) int {
	if nettedBelowChunkTxs > 0 {
		return nettedBelowChunkTxs
	}

	size := (n + workers - 1) / workers

	return max(nettedBelowMinChunk, min(nettedBelowMaxChunk, size))
}

// netBelowChunks cuts items, in list order, into chunks of at most size transactions and at most
// maxOutputs outputs; a chunk has one transaction at least.
func netBelowChunks(items []*netBelowTx, size, maxOutputs int) [][]*netBelowTx {
	var (
		chunks  [][]*netBelowTx
		start   int
		outputs int
	)

	for i, it := range items {
		n := len(it.tx.Outputs)

		if i > start && (i-start >= size || outputs+n > maxOutputs) {
			chunks = append(chunks, items[start:i])
			start, outputs = i, 0
		}

		outputs += n
	}

	if start < len(items) {
		chunks = append(chunks, items[start:])
	}

	return chunks
}

type netBelowTx struct {
	pos   int
	tx    *bt.Tx
	txid  chainhash.Hash
	ident bool
	// burn says why the transaction's lane position burned once its chunk failed: outcome_unknown,
	// set before the chunk sends its COMMIT, since a failure from then on may have landed; refused
	// when a closed or dropped tx_below partition rejected the chunk; rolled_back for any other
	// failure before the COMMIT. A byte in ident's padding, so the struct does not grow. Each chunk writes only its own transactions', and they are read
	// after every chunk ends.
	burn listBurn
	// netted[vin] is true when input vin spends an output of an earlier transaction of the
	// list. nil when none does.
	netted []bool
	// listSpent are the transaction's own outputs a later transaction of the list spends.
	listSpent []uint32
	result    utxo.SpendAndCreateMultiResult
}

// writtenBefore reports, from the chunk's probe to its commit, that an earlier attempt at the block
// wrote the transaction's tx_below row. The probe then holds that row's lane position in the
// result's Meta, which the result keeps, so the struct does not grow for it.
func (it *netBelowTx) writtenBefore() bool { return it.result.Meta != nil }

func (s *Store) netBelow(ctx context.Context, txs []*bt.Tx, list *utxo.SpendAndCreateMultiList,
	blockHeight uint32, positions []uint64) ([]utxo.SpendAndCreateMultiResult, error) {
	mi, _ := minedBlock(list.Options.MinedBlockInfos)

	// Every position taken for the list that no record carries burns, whichever way the list
	// ends. A failure before the items exist burns them all; after, the chunks that committed
	// gave their transactions results even when the list as a whole failed.
	var items []*netBelowTx

	defer func() {
		var outcome func(int) (utxo.SpendAndCreateMultiResult, string)

		if items != nil {
			outcome = func(i int) (utxo.SpendAndCreateMultiResult, string) {
				if items[i] == nil {
					return utxo.SpendAndCreateMultiResult{}, ""
				}

				return items[i].result, items[i].burn.String()
			}
		}

		s.burnList(list, positions, utxo.LaneBurnListFailed, outcome)
	}()

	for i, tx := range txs {
		if tx.IsCoinbase() {
			return nil, errors.NewProcessingError("[utxoset][SpendAndCreateMulti] transaction %d of a list below the checkpoint is a coinbase, which keeps its own create path", i)
		}
	}

	// At lanes the identity probe also records the block attempt, in the same round trip, and says
	// whether the chunks have to look for what an earlier attempt wrote.
	lanes := s.stopsMinedWrites()

	var (
		ident map[chainhash.Hash]bool
		look  bool
		err   error
	)

	if lanes {
		if len(positions) != len(txs) {
			return nil, errors.NewProcessingError("[utxoset][SpendAndCreateMulti] a list below the checkpoint at utxostore_laneMigration lanes needs a lane position for every transaction")
		}

		ident, look, err = s.markBelowAttempt(ctx, list, mi.BlockHeight)
		// A block half written before the switch to lanes has no mark, so while a tx_mined
		// partition is left every chunk looks.
		look = look || s.oldMined.Load()
	} else {
		ident, err = s.identityHeld(ctx, s.pool, list.TxIDs)
	}

	if err != nil {
		return nil, err
	}

	position := make(map[chainhash.Hash]int, len(txs))
	for i := range txs {
		position[list.TxIDs[i]] = i
	}

	items = make([]*netBelowTx, len(txs))
	spender := make(map[nettedKey]nettedSpender)

	for i, tx := range txs {
		it := &netBelowTx{pos: i, tx: tx, txid: list.TxIDs[i], ident: ident[list.TxIDs[i]]}

		for vin, in := range tx.Inputs {
			p, ok := position[*in.PreviousTxIDChainHash()]
			if !ok {
				continue
			}

			if int(in.PreviousTxOutIndex) >= len(txs[p].Outputs) {
				return nil, errors.NewProcessingError("[utxoset][SpendAndCreateMulti] transaction %s spends output %d of %s, which has %d outputs",
					it.txid.String(), in.PreviousTxOutIndex, list.TxIDs[p].String(), len(txs[p].Outputs))
			}

			if it.netted == nil {
				it.netted = make([]bool, len(tx.Inputs))
			}

			it.netted[vin] = true
			items[p].listSpent = append(items[p].listSpent, in.PreviousTxOutIndex)

			parent := list.TxIDs[p]
			spender[newNettedKey(parent[:], Pack(parent[:], in.PreviousTxOutIndex))] =
				nettedSpender{txid: it.txid[:], vin: int32(vin)} //nolint:gosec // an input index fits int32
		}

		items[i] = it
	}

	// The records go to tx_below at lanes and to tx_mined below it. A partition refused here
	// burns the list's positions rather than handing them out again.
	if lanes {
		err = s.ensureBelowPartitions(ctx, positions)
	} else {
		err = s.ensureTxMinedPartition(ctx, mi.BlockHeight)
	}

	if err != nil {
		return nil, err
	}

	if err := s.ensureTxBodyPartition(ctx, blockHeight); err != nil {
		return nil, err
	}

	workers := s.nettedBelowWorkers()
	size := nettedBelowChunkSize(len(items), workers)

	g, gCtx := errgroup.WithContext(ctx)
	g.SetLimit(workers)

	for _, chunk := range netBelowChunks(items, size, nettedBelowMaxChunkOutputs) {
		g.Go(func() error {
			// A chunk admitted after a sibling failed never starts: it would fail at its begin
			// anyway, and left untouched its positions count as list_failed, not rolled_back.
			if err := gCtx.Err(); err != nil {
				return err
			}

			// A transaction with no reason yet failed before its chunk sent the COMMIT (see
			// netBelowChunk), so nothing of it was written.
			err := s.netBelowChunk(gCtx, chunk, list, blockHeight, spender, positions, look)
			if err != nil {
				burn := listBurnRolledBack
				if lanes && isCheckViolation(err) {
					// A closed or a dropped tx_below partition refused the chunk, and its positions
					// are not offered again.
					burn = listBurnRefused
				}

				for _, it := range chunk {
					if it.burn == listBurnNone {
						it.burn = burn
					}
				}
			}

			return err
		})
	}

	err = g.Wait()

	refused := lanes && isCheckViolation(err)

	// A transaction its chunk rolled back whole before sending the COMMIT wrote nothing, so its
	// position also goes back once every chunk has ended. The deferred burnList counts it as burned.
	// None goes back from a list a tx_below partition refused: a chunk the failure cancelled may hold
	// positions of that partition.
	s.returnRolledBackList(positions, func(i int) bool {
		return !refused && items[i].burn == listBurnRolledBack && items[i].result.Status == utxo.MultiTxNotAttempted
	})

	if err != nil {
		if refused {
			// A tx_below partition was closed or dropped under this process's cache.
			s.forgetBelowPartitions(positions)
		}

		return nil, err
	}

	results := make([]utxo.SpendAndCreateMultiResult, len(items))
	for i, it := range items {
		results[i] = it.result
	}

	return results, nil
}

// identityHeldSQL returns which of the given transactions have an identity row: they reached
// the store unmined.
const identityHeldSQL = `
SELECT t.txid FROM unnest($1::smallint[], $2::bytea[]) AS t(leaf, txid)
 WHERE EXISTS (SELECT 1 FROM tx_ident i WHERE i.leaf = t.leaf AND i.txid = t.txid OFFSET 0)`

// identityHeld reads the identity rows of txids through q: the pool for the first probe, and a
// chunk's database transaction for the read under the chunk's locks.
func (s *Store) identityHeld(ctx context.Context, q querier, txids []chainhash.Hash) (map[chainhash.Hash]bool, error) {
	leaves := make([]int16, len(txids))
	ids := make([][]byte, len(txids))

	for i := range txids {
		leaves[i] = LeafFor(txids[i][:])
		ids[i] = txids[i][:]
	}

	rows, err := q.Query(ctx, identityHeldSQL, leaves, ids)
	if err != nil {
		return nil, errors.NewStorageError("[utxoset][SpendAndCreateMulti] identity probe", err)
	}

	defer rows.Close()

	held := map[chainhash.Hash]bool{}

	for rows.Next() {
		var id []byte
		if err := rows.Scan(&id); err != nil {
			return nil, errors.NewStorageError("[utxoset][SpendAndCreateMulti] identity probe scan", err)
		}

		var h chainhash.Hash
		copy(h[:], id)
		held[h] = true
	}

	if err := rows.Err(); err != nil {
		return nil, errors.NewStorageError("[utxoset][SpendAndCreateMulti] identity probe rows", err)
	}

	return held, nil
}

// nettedOwnSpentSQL deletes coins a transaction of the list holds for outputs the list spends.
// A coin that is not there was never written, or is already gone, and is no fault.
const nettedOwnSpentSQL = `
DELETE FROM utxo u USING unnest($1::smallint[], $2::uuid[], $3::bytea[]) AS k(leaf, ukey, txid)
 WHERE u.leaf = k.leaf
   AND u.ukey >= k.ukey AND u.ukey <= k.ukey
   AND u.txid = k.txid`

// nettedOwnSpentLaneSQL is nettedOwnSpentSQL returning the txid and packed key of each deleted coin
// that holds no valid lane position (lane.Valid), for the strict lane check (Store.laneStrict).
var nettedOwnSpentLaneSQL = `WITH d AS (` + nettedOwnSpentSQL + `
RETURNING u.txid, u.ukey, u.lane_position)
SELECT txid, ukey FROM d WHERE lane_position IS NULL OR (lane_position & ` + strconv.FormatUint(lane.MaxPosition, 10) + `) = 0`

// nettedMinedSQL is the claim: the mined record of each transaction, inserted unless it exists.
// The returned txids are the transactions this attempt writes.
const nettedMinedSQL = `
INSERT INTO tx_mined (txid, mined_height, block_id, subtree_idx, created_height,
                      size_in_bytes, fee, tx_inpoints, locktime, created_at, flags)
SELECT t.txid, t.mined_height, t.block_id, t.subtree_idx, t.created_height,
       t.size_in_bytes, t.fee, NULL, NULL, t.created_at, t.flags
  FROM unnest($1::bytea[], $2::int[], $3::int[], $4::int[], $5::int[], $6::int[],
              $7::bigint[], $8::bigint[], $9::smallint[])
    AS t(txid, mined_height, block_id, subtree_idx, created_height, size_in_bytes,
         fee, created_at, flags)
ON CONFLICT (txid, mined_height, block_id) DO NOTHING
RETURNING txid`

// nettedMinedLaneSQL is nettedMinedSQL with lane_position added, for a database with the column. It
// looks at no existing row, unlike the create statements, because a coinbase is never in a netted
// list and any other transaction below the checkpoint is contained in one block under one id.
var nettedMinedLaneSQL = laneStatement(nettedMinedSQL,
	"size_in_bytes, fee, tx_inpoints, locktime, created_at, flags)", "size_in_bytes, fee, tx_inpoints, locktime, created_at, flags, lane_position)",
	"t.size_in_bytes, t.fee, NULL, NULL, t.created_at, t.flags\n", "t.size_in_bytes, t.fee, NULL, NULL, t.created_at, t.flags,\n       NULLIF(t.lane_position, 0)\n",
	"$7::bigint[], $8::bigint[], $9::smallint[])", "$7::bigint[], $8::bigint[], $9::smallint[], $10::bigint[])",
	"fee, created_at, flags)\nON CONFLICT", "fee, created_at, flags, lane_position)\nON CONFLICT",
)

// nettedDeleteSQL deletes the coins the chunk's new transactions spend from outside the list. It
// is spendJournalSQL's delete with the same predicates (the full txid recheck, the per-key flag
// mask written as an inequality the planner can estimate, the maturity test) and without the
// journal insert: below the checkpoint nothing reads the journal.
const nettedDeleteSQL = `
WITH k AS (
    SELECT * FROM unnest($1::smallint[], $2::uuid[], $3::bytea[], $4::int[], $5::int[], $6::smallint[])
        AS t(leaf, ukey, txid, k, spent_height, mask)
)
DELETE FROM utxo u USING k
 WHERE u.leaf           = k.leaf
   AND u.ukey           >= k.ukey AND u.ukey <= k.ukey
   AND u.txid           = k.txid
   AND (u.flags & k.mask) < 1
   AND u.spendable_from <= k.spent_height
RETURNING k.k`

// nettedDeleteLaneSQL is nettedDeleteSQL also returning each deleted coin's lane position, its
// creating transaction's, for the strict lane check (Store.laneStrict) on a database with
// lane_position on utxo (Store.laneCoinColumn).
var nettedDeleteLaneSQL = laneStatement(nettedDeleteSQL, "RETURNING k.k", "RETURNING k.k, u.lane_position")

// nettedCoinsSQL writes the chunk's surviving outputs as coins.
const nettedCoinsSQL = `
INSERT INTO utxo (satoshis, created_height, spendable_from, mined_height, block_id,
                  leaf, flags, ukey, txid, script)
SELECT * FROM unnest($1::bigint[], $2::int[], $3::int[], $4::int[], $5::int[],
                     $6::smallint[], $7::smallint[], $8::uuid[], $9::bytea[], $10::bytea[])`

// nettedCoinsLaneSQL is nettedCoinsSQL with each coin's lane position, the creating transaction's,
// for a database with lane_position on utxo (Store.laneCoinColumn).
const nettedCoinsLaneSQL = `
INSERT INTO utxo (satoshis, created_height, spendable_from, mined_height, block_id,
                  leaf, flags, ukey, txid, script, lane_position)
SELECT o.satoshis, o.created_height, o.spendable_from, o.mined_height, o.block_id,
       o.leaf, o.flags, o.ukey, o.txid, o.script, NULLIF(o.lane_position, 0)
  FROM unnest($1::bigint[], $2::int[], $3::int[], $4::int[], $5::int[],
              $6::smallint[], $7::smallint[], $8::uuid[], $9::bytea[], $10::bytea[], $11::bigint[])
    AS o(satoshis, created_height, spendable_from, mined_height, block_id, leaf, flags, ukey, txid,
         script, lane_position)`

// nettedBodiesSQL writes the bodies the plan carries, which is none below the checkpoint when
// utxostore_skipTxBodyBelowCheckpoint is on.
const nettedBodiesSQL = `
INSERT INTO tx_body (created_height, txid, raw_tx)
SELECT * FROM unnest($1::int[], $2::bytea[], $3::bytea[])`

func (s *Store) netBelowChunk(ctx context.Context, chunk []*netBelowTx, list *utxo.SpendAndCreateMultiList,
	blockHeight uint32, spender map[nettedKey]nettedSpender, positions []uint64, look bool) error {
	createItems := make([]*createItem, len(chunk))
	for k, it := range chunk {
		createItems[k] = &createItem{tx: it.tx, blockHeight: blockHeight, options: listItemOptions(list, positions, it.pos)}
	}

	plan := s.planCreates(createItems)

	for k := range chunk {
		if plan.errs[k] != nil {
			return plan.errs[k]
		}
	}

	for i := range plan.owner {
		if !plan.minedRows[i] {
			return errors.NewProcessingError("[utxoset][SpendAndCreateMulti] a transaction of a list below the checkpoint did not take the block-path create")
		}
	}

	// Outputs the list spends are never coins.
	_ = plan.takeNetted(spender)

	if nettedBelowHold != nil {
		nettedBelowHold(chunkPositions(chunk))
	}

	dbTx, err := s.pool.Begin(ctx)
	if err != nil {
		return errors.NewStorageError("[utxoset][SpendAndCreateMulti] begin netted chunk", err)
	}

	committed := false

	defer func() {
		if !committed {
			_ = dbTx.Rollback(ctx)
		}
	}()

	// The transaction locks come before the fence, the order runMinedPlan relies on in every
	// other create. The reverse order deadlocks: this chunk holds the fence shared and waits on a
	// transaction lock, while the writer that holds that lock waits for the fence behind the
	// stamp's exclusive request.
	if err = s.netBelowLockAndProbe(ctx, dbTx, chunk, look, list.Options.BlockAttempt); err != nil {
		return err
	}

	fence, err := s.takeFenceShared(ctx, dbTx)
	if err != nil {
		return err
	}

	var identRows, newRows []int

	for i, owner := range plan.owner {
		switch {
		case chunk[owner].ident:
			identRows = append(identRows, i)
		case chunk[owner].writtenBefore():
			// An earlier attempt wrote the transaction: nothing of it is written again.
		default:
			newRows = append(newRows, i)
		}
	}

	if err = s.judgeFencedCreates(ctx, dbTx, plan, fence); err != nil {
		return err
	}

	// A transaction stored unmined before its block takes today's block-path create, which
	// records its containment from the identity row and writes nothing else. The statement still
	// carries each transaction's body and scripts, so it goes out in batches bounded like the
	// bodies, in this database transaction. At lanes there is no containment to record.
	if len(identRows) > 0 && !s.stopsMinedWrites() {
		for _, rows := range planBatches(plan, identRows, nettedBodiesBatchRows, nettedBodiesBatchBytes) {
			if err = s.runMinedPlan(ctx, dbTx, plan.subset(rows)); err != nil {
				return err
			}
		}
	}

	claimed, err := s.netBelowClaim(ctx, dbTx, plan.subset(newRows))
	if err != nil {
		return err
	}

	if err = s.netBelowDeletes(ctx, dbTx, chunk, claimed, list.Options.IgnoreFlags, blockHeight); err != nil {
		return err
	}

	if err = s.netBelowOwnSpent(ctx, dbTx, chunk); err != nil {
		return err
	}

	if err = s.netBelowCoins(ctx, dbTx, plan.subset(newRows), claimed); err != nil {
		return err
	}

	if err = s.netBelowFault(chunk); err != nil {
		return err
	}

	// Marked before the COMMIT is sent: from then on a failure may have landed, so the chunk's
	// positions must not count as rolled_back, which would send them back. A chunk that commits
	// gives every transaction a result, which burnList reads first.
	for _, it := range chunk {
		it.burn = listBurnOutcomeUnknown
	}

	if err = commitCreates(ctx, dbTx); err != nil {
		return errors.NewStorageError("[utxoset][SpendAndCreateMulti] commit netted chunk", err)
	}

	committed = true

	for k, it := range chunk {
		if !it.ident && claimed[string(it.txid[:])] {
			it.result = utxo.SpendAndCreateMultiResult{Status: utxo.MultiTxCreated, Meta: plan.perItem[k]}
			continue
		}

		// Meta stays nil, except the first position of a record an earlier attempt wrote; the
		// position offered now burns.
		it.result.Status = utxo.MultiTxExisted
	}

	return nil
}

// netBelowFault calls the test hook, if one is set, with the list positions of the chunk.
func (s *Store) netBelowFault(chunk []*netBelowTx) error {
	if nettedBelowFault == nil {
		return nil
	}

	return nettedBelowFault(chunkPositions(chunk))
}

// chunkPositions is the list position of each transaction of the chunk.
func chunkPositions(chunk []*netBelowTx) []int {
	positions := make([]int, len(chunk))
	for k, it := range chunk {
		positions[k] = it.pos
	}

	return positions
}

// netBelowLockAndProbe takes the transaction lock of every transaction of the chunk and then
// reads their identity rows again, in the chunk's database transaction. A transaction that
// another writer stored unmined after the first probe is marked ident here, so the chunk takes
// the identity route for it and deletes its own outputs that the list spends. The lock is the one
// every create takes before its claim, so no such writer can commit between this read and the
// chunk's commit. One call locks all the chunk's transactions in key order, so two chunks cannot
// wait on each other in a cycle.
//
// Every transaction of the chunk then writes its mined record, also one with no coin to write and
// no coin to delete. A writer that comes after the commit finds that record and its claim does
// not take. Without the record, such a transaction could be stored a second time as unmined, with
// every output a coin, while the chunk of its parent still runs.
func (s *Store) netBelowLockAndProbe(ctx context.Context, dbTx pgx.Tx, chunk []*netBelowTx, look bool,
	attempt *utxo.BlockAttempt) error {
	ids := make([][]byte, len(chunk))

	var unknown []chainhash.Hash

	for k, it := range chunk {
		ids[k] = it.txid[:]

		if !it.ident {
			unknown = append(unknown, it.txid)
		}
	}

	if err := s.lockTxids(ctx, dbTx, ids); err != nil {
		return err
	}

	if len(unknown) == 0 {
		return nil
	}

	// An earlier attempt at the block may have written some of them.
	if look {
		return s.belowHeld(ctx, dbTx, chunk, unknown)
	}

	var (
		held map[chainhash.Hash]bool
		err  error
	)

	if s.stopsMinedWrites() {
		var ours bool

		if held, ours, err = s.belowProbe(ctx, dbTx, unknown, attempt); err != nil {
			return err
		}

		// Another attempt has marked the block since this list did. It commits its mark before it
		// writes, and this statement's snapshot is taken after the txid locks (READ COMMITTED), so
		// a row it wrote of the chunk comes with the changed mark.
		if !ours {
			return s.belowHeld(ctx, dbTx, chunk, unknown)
		}
	} else if held, err = s.identityHeld(ctx, dbTx, unknown); err != nil {
		return err
	}

	for _, it := range chunk {
		if held[it.txid] {
			it.ident = true
		}
	}

	return nil
}

// netBelowClaim inserts the mined records, tx_below rows at lanes, and returns the txids whose
// record is new.
func (s *Store) netBelowClaim(ctx context.Context, dbTx pgx.Tx, p *createPlan) (map[string]bool, error) {
	claimed := make(map[string]bool, len(p.owner))
	if len(p.owner) == 0 {
		return claimed, nil
	}

	s.countCreatesAheadOfTip(p)

	var (
		stmt string
		args []any
	)

	switch {
	case s.stopsMinedWrites():
		stmt = belowClaimSQL
		args = []any{p.lanes, p.createdAt, p.fees, p.sizes, p.heights, p.txFlags, p.txids}
	case s.laneColumn:
		stmt = nettedMinedLaneSQL
		args = []any{p.txids, p.minedHeight, p.blockID, p.subtreeIdx, p.heights, p.sizes, p.fees, p.createdAt, p.txFlags, p.lanes}
	default:
		stmt = nettedMinedSQL
		args = []any{p.txids, p.minedHeight, p.blockID, p.subtreeIdx, p.heights, p.sizes, p.fees, p.createdAt, p.txFlags}
	}

	rows, err := dbTx.Query(ctx, stmt, args...)
	if err != nil {
		return nil, errors.NewStorageError("[utxoset][SpendAndCreateMulti] claim netted chunk", err)
	}

	defer rows.Close()

	for rows.Next() {
		var id []byte
		if err := rows.Scan(&id); err != nil {
			return nil, errors.NewStorageError("[utxoset][SpendAndCreateMulti] claim scan", err)
		}

		claimed[string(id)] = true
	}

	if err := rows.Err(); err != nil {
		return nil, errors.NewStorageError("[utxoset][SpendAndCreateMulti] claim rows", err)
	}

	// The netted claim writes no inpoints, so its records are counted for their own position only,
	// as the block-path claim's are. A chunk that rolls back and runs again counts twice.
	if s.laneShadow {
		for k, id := range p.txids {
			if claimed[string(id)] {
				utxo.CountLaneRecord(laneStoreName, p.lanes != nil && p.lanes[k] != 0, false, false)
			}
		}
	}

	return claimed, nil
}

// netBelowDeletes deletes the outside coins of the chunk's newly claimed transactions. Every one
// must be there: a new transaction has never spent before, so a missing coin is a store fault.
func (s *Store) netBelowDeletes(ctx context.Context, dbTx pgx.Tx, chunk []*netBelowTx, claimed map[string]bool,
	flags utxo.IgnoreFlags, blockHeight uint32) error {
	if s.laneStrict() {
		if err := s.checkIdentityLanes(ctx, dbTx, chunk, claimed); err != nil {
			return err
		}
	}

	var items []*spendItem

	for _, it := range chunk {
		if it.ident || !claimed[string(it.txid[:])] {
			continue
		}

		items = append(items, &spendItem{tx: it.tx, blockHeight: blockHeight, ignoreFlags: flags, skip: it.netted})
	}

	if len(items) == 0 {
		return nil
	}

	plan := planSpends(items)
	if len(plan.idx) == 0 {
		return nil
	}

	plan.sortRows()

	// Under strict lane input every coin this write deletes must carry its creating transaction's
	// lane position. The netted write reads no parent and stores no copy, so the coin row is the
	// one place it can learn that the parent has none; a coin without one fails the chunk, which
	// rolls back whole, so a repeat meets the same refusal.
	strict := s.laneStrict()
	if strict && !s.laneCoinColumn {
		in := plan.itemTxs[plan.owner[0]].Inputs[plan.ownerVin[0]]
		return utxo.NewLaneParentMissingError(in.PreviousTxIDChainHash(), in.PreviousTxOutIndex)
	}

	stmt := nettedDeleteSQL
	if strict {
		stmt = nettedDeleteLaneSQL
	}

	rows, err := dbTx.Query(ctx, stmt, plan.leaves, plan.ukeys, plan.txids, plan.idx, plan.heights, plan.masks)
	if err != nil {
		return errors.NewStorageError("[utxoset][SpendAndCreateMulti] spend netted chunk", err)
	}

	done := make(map[int32]struct{}, len(plan.idx))

	var unpositioned []int32

	for rows.Next() {
		var (
			k            int32
			lanePosition *int64
		)

		if strict {
			err = rows.Scan(&k, &lanePosition)
		} else {
			err = rows.Scan(&k)
		}

		if err != nil {
			rows.Close()
			return errors.NewStorageError("[utxoset][SpendAndCreateMulti] spend scan", err)
		}

		done[k] = struct{}{}

		if strict && !validLanePosition(lanePosition) {
			unpositioned = append(unpositioned, k)
		}
	}

	rows.Close()

	if err := rows.Err(); err != nil {
		return errors.NewStorageError("[utxoset][SpendAndCreateMulti] spend rows", err)
	}

	if len(unpositioned) > 0 {
		for i, k := range plan.idx {
			if k == unpositioned[0] {
				in := plan.itemTxs[plan.owner[i]].Inputs[plan.ownerVin[i]]
				return utxo.NewLaneParentMissingError(in.PreviousTxIDChainHash(), in.PreviousTxOutIndex)
			}
		}
	}

	if len(done) == len(plan.idx) {
		return nil
	}

	for i, k := range plan.idx {
		if _, ok := done[k]; ok {
			continue
		}

		tx := plan.itemTxs[plan.owner[i]]
		in := tx.Inputs[plan.ownerVin[i]]

		return errors.NewStorageError("[utxoset][SpendAndCreateMulti] below the checkpoint, transaction %s spends %s:%d, which is not a spendable coin in the store; %d of %d spends of the chunk missing",
			tx.TxIDChainHash().String(), in.PreviousTxIDChainHash().String(), in.PreviousTxOutIndex, len(plan.idx)-len(done), len(plan.idx))
	}

	return nil
}

// netBelowOwnSpent deletes, for each transaction of the chunk that reached the store unmined
// (the identity route), its own coins for outputs the list spends. Only its chunk deletes them,
// never its child's, so the outcome does not depend on which chunk commits first or on whether
// the child was written by an earlier attempt.
func (s *Store) netBelowOwnSpent(ctx context.Context, dbTx pgx.Tx, chunk []*netBelowTx) error {
	type key struct {
		leaf int16
		ukey [16]byte
		txid []byte
	}

	var keys []key

	for _, it := range chunk {
		if !it.ident || len(it.listSpent) == 0 {
			continue
		}

		leaf := LeafFor(it.txid[:])

		for _, vout := range it.listSpent {
			keys = append(keys, key{leaf: leaf, ukey: Pack(it.txid[:], vout), txid: it.txid[:]})
		}
	}

	if len(keys) == 0 {
		return nil
	}

	sort.Slice(keys, func(a, b int) bool {
		if keys[a].leaf != keys[b].leaf {
			return keys[a].leaf < keys[b].leaf
		}

		return bytes.Compare(keys[a].ukey[:], keys[b].ukey[:]) < 0
	})

	leaves := make([]int16, len(keys))
	ukeys := make([][16]byte, len(keys))
	txids := make([][]byte, len(keys))

	for i, k := range keys {
		leaves[i], ukeys[i], txids[i] = k.leaf, k.ukey, k.txid
	}

	// Under strict lane input a coin without its transaction's lane position is a fault, as in
	// netBelowDeletes; the chunk rolls back whole. On a database without the coin column the
	// chunk's stored transactions were refused already (checkIdentityLanes).
	if !s.laneStrict() || !s.laneCoinColumn {
		if _, err := dbTx.Exec(ctx, nettedOwnSpentSQL, leaves, ukeys, txids); err != nil {
			return errors.NewStorageError("[utxoset][SpendAndCreateMulti] delete list-spent coins of an existing transaction", err)
		}

		return nil
	}

	rows, err := dbTx.Query(ctx, nettedOwnSpentLaneSQL, leaves, ukeys, txids)
	if err != nil {
		return errors.NewStorageError("[utxoset][SpendAndCreateMulti] delete list-spent coins of an existing transaction", err)
	}

	var (
		unpositioned    []byte
		unpositionedKey [16]byte
	)

	for rows.Next() {
		if unpositioned != nil {
			continue
		}

		if err = rows.Scan(&unpositioned, &unpositionedKey); err != nil {
			rows.Close()
			return errors.NewStorageError("[utxoset][SpendAndCreateMulti] list-spent coins scan", err)
		}
	}

	rows.Close()

	if err = rows.Err(); err != nil {
		return errors.NewStorageError("[utxoset][SpendAndCreateMulti] list-spent coins rows", err)
	}

	if unpositioned != nil {
		var h chainhash.Hash
		copy(h[:], unpositioned)

		// Pack keeps the output index in the key's last four bytes, big-endian.
		return utxo.NewLaneParentMissingError(&h, binary.BigEndian.Uint32(unpositionedKey[12:]))
	}

	return nil
}

// netBelowCoins writes the surviving outputs and bodies of the newly claimed transactions,
// sorted by leaf and packed key. Each coin carries the flags the plan gave it, which include the
// locked flag when the list asks for locked creates.
func (s *Store) netBelowCoins(ctx context.Context, dbTx pgx.Tx, p *createPlan, claimed map[string]bool) error {
	var rows []int

	for c, id := range p.utxoTxids {
		if claimed[string(id)] {
			rows = append(rows, c)
		}
	}

	if len(rows) > 0 {
		sort.Slice(rows, func(a, b int) bool {
			x, y := rows[a], rows[b]
			if p.utxoLeaves[x] != p.utxoLeaves[y] {
				return p.utxoLeaves[x] < p.utxoLeaves[y]
			}

			return bytes.Compare(p.utxoUkeys[x][:], p.utxoUkeys[y][:]) < 0
		})

		// In batches of nettedCoinsBatchRows rows and nettedCoinsBatchBytes bytes, in the sorted
		// sequence: the driver builds each statement in memory, several times the size of its
		// rows, and Postgres refuses a message of 1 GB or more.
		// Each coin's lane position, the creating transaction's, when the database has the column
		// and a transaction of the plan has one.
		var coinLanes []int64

		if lanes := p.lanesByTxid(); s.laneCoinColumn && lanes != nil {
			coinLanes = make([]int64, len(p.utxoTxids))
			for c, id := range p.utxoTxids {
				coinLanes[c] = lanes[string(id)]
			}
		}

		// At lanes a coin records no block, as tx_below records none.
		minedHeights, blockIDs := p.utxoMined, p.utxoBlockIDs
		if s.stopsMinedWrites() {
			minedHeights, blockIDs = make([]int32, len(p.utxoTxids)), make([]int32, len(p.utxoTxids))
		}

		for _, batch := range rowBatches(rows, p.utxoScripts, nettedCoinsBatchRows, nettedCoinsBatchBytes) {
			stmt := nettedCoinsSQL
			args := []any{
				permute(p.utxoSats, batch), permute(p.utxoHeights, batch), permute(p.utxoSpendable, batch),
				permute(minedHeights, batch), permute(blockIDs, batch), permute(p.utxoLeaves, batch),
				permute(p.utxoFlags, batch), permute(p.utxoUkeys, batch), permute(p.utxoTxids, batch),
				permute(p.utxoScripts, batch),
			}

			if coinLanes != nil {
				stmt = nettedCoinsLaneSQL
				args = append(args, permute(coinLanes, batch))
			}

			if _, err := dbTx.Exec(ctx, stmt, args...); err != nil {
				return errors.NewStorageError("[utxoset][SpendAndCreateMulti] coins of netted chunk", err)
			}
		}
	}

	return s.netBelowBodies(ctx, dbTx, p, claimed)
}

// netBelowBodies writes the bodies of the newly claimed transactions in batches of
// nettedBodiesBatchRows rows and nettedBodiesBatchBytes bytes, inside the chunk's database
// transaction, so the chunk still commits whole.
func (s *Store) netBelowBodies(ctx context.Context, dbTx pgx.Tx, p *createPlan, claimed map[string]bool) error {
	var rows []int

	for i, id := range p.txids {
		if !claimed[string(id)] || p.bodies[i] == nil {
			continue
		}

		// A body that alone does not fit one message fails here, by name, rather than as "message
		// body too large" on every retry. A body within the consensus limit of 1,000,000,000
		// bytes always fits.
		if int64(len(p.bodies[i]))+batchRowOverhead > maxMessageBody {
			return errors.NewProcessingError("[utxoset][SpendAndCreateMulti] body of transaction %s is %d bytes, more than one Postgres message carries",
				chainhash.Hash(id).String(), len(p.bodies[i]))
		}

		rows = append(rows, i)
	}

	for _, batch := range rowBatches(rows, p.bodies, nettedBodiesBatchRows, nettedBodiesBatchBytes) {
		if _, err := dbTx.Exec(ctx, nettedBodiesSQL, permute(p.heights, batch), permute(p.txids, batch), permute(p.bodies, batch)); err != nil {
			return errors.NewStorageError("[utxoset][SpendAndCreateMulti] bodies of netted chunk", err)
		}
	}

	return nil
}
