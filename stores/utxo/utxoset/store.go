package utxoset

import (
	"context"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-batcher/v2"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// querier is satisfied by both *pgxpool.Pool and pgx.Tx, so the create and spend
// statements run unchanged whether they are issued standalone or composed inside one
// transaction by SpendAndCreate. That composition is the whole reason this abstraction
// exists: it is what lets a failed create undo its spends with a ROLLBACK instead of
// compensating logic.
type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// Store is the delete-on-spend UTXO-set store.
//
// It satisfies the same utxo.Store contract as the aerospike and sql stores,
// so the store-agnostic conformance suite in stores/utxo/tests applies to it unchanged.
// That suite is the specification: M1 is complete when it passes.
type Store struct {
	utxo.LanePositions

	// laneColumn is whether this database has lane_position, read once at open. Without it the
	// store runs the statements main runs and writes no position. See openLaneColumns.
	laneColumn bool

	// laneParentColumn is whether this database also has parent_lane_positions on tx_ident,
	// tx_mined and preserved_parent, and laneCoinColumn whether it has lane_position on utxo and
	// spend_journal; both need laneColumn. They are read once at open, at any step, because the
	// copies follow the columns: teranode-cli prepare-lane-schema installs them, and opening the
	// store never adds them. See openLaneCopyColumns.
	laneParentColumn bool
	laneCoinColumn   bool

	// laneShadow is whether lane positions are on (utxostore_laneMigration shadow or later). Only
	// then does ParentOutputsForValidation read each parent's own position, and does the store
	// count lane position coverage.
	laneShadow bool

	// laneJudgedLeaves holds the journal partitions the pruner's lane rule judged, so a pass that
	// retries a failed drop does not count them twice (lane_prune.go).
	laneJudgedLeaves sync.Map

	logger   ulogger.Logger
	settings *settings.Settings
	pool     *pgxpool.Pool

	// seeding is set by seeding=true on the store URL, for a seed from a UTXO snapshot only.
	// See seedingCreate.
	seeding bool

	// utxo.BlockStateFields supplies the chain-tip pair — block height and median
	// block time — and the six Store methods that read and write it, over a single
	// atomic snapshot. Embedding the shared implementation rather than carrying two
	// independent atomics here is what keeps GetBlockHeight and GetBlockState
	// reading the same memory, so they cannot disagree (issue 1443).
	utxo.BlockStateFields

	// journalLeaf is the spend-journal leaf the last spend landed in, so the catalog is only
	// touched when it changes.
	journalLeaf atomic.Uint32

	// aheadJournal, aheadBody and aheadMined are the ranges the pruner last created one range ahead
	// (createPartitionsAhead), plus one, so each range is created once. They are
	// separate from journalLeaf, bodyWindow and minedWindow so that creating ahead never moves the
	// cache the write paths check.
	aheadJournal, aheadBody, aheadMined atomic.Uint32

	// journalDDL serialises spend-journal partition creation within this process.
	// CREATE TABLE IF NOT EXISTS is not concurrency-safe in PostgreSQL.
	journalDDL sync.Mutex

	// journalRetention is how far back spends stay undoable, in blocks, as configured. Readers use
	// journalKeep, which raises it at lanes.
	journalRetention uint32

	// journalRaised logs, once, that journalKeep raised the journal retention.
	journalRaised sync.Once

	// bodyWindow is the tx_body partition the last create landed in, so the catalog is only
	// touched when it changes.
	bodyWindow atomic.Uint32

	// carryBound is the carry bound, a partition number plus one, that carryUnminedBodies last
	// ran to completion for, so the unmined set is read once per new partition rather than per
	// block. Zero means not yet in this process.
	carryBound atomic.Uint32

	// carryFloorValue is the tx_body_carry_floor height last read, and carryFloorTip the tip it
	// was read at plus one, so the lookup reads the floor again once per tip at most. Zero means
	// not yet read in this process. See carryFloor.
	carryFloorValue atomic.Uint32
	carryFloorTip   atomic.Uint64

	// bodyDDL serialises tx_body partition creation within this process, for the same
	// reason journalDDL does: CREATE TABLE IF NOT EXISTS is not concurrency-safe.
	bodyDDL sync.Mutex

	// minedWindow is the tx_mined partition the last block-path create landed in, so the
	// catalog is only touched when it changes. Holds its number plus one, so zero means "nothing yet".
	minedWindow atomic.Uint32

	// leadingSkipLogged is set once the stamp has logged that it is skipping the partitions below
	// the lowest tx_mined partition, so a seeded store says so once rather than per partition.
	leadingSkipLogged atomic.Bool

	// minedDDL serialises tx_mined partition creation within this process.
	minedDDL sync.Mutex

	// indexMaintenance keeps the pruner's REINDEX CONCURRENTLY and the statistics refresh, of the
	// stamp worker or at lanes of the prune pass, from running against the database at the same time,
	// which deadlocks: the rebuild waits for the ANALYZE's transaction and the ANALYZE waits for
	// the partition lock the rebuild holds. See rebuildOneBloatedUTXOIndex and
	// refreshStatistics.
	indexMaintenance sync.Mutex

	// statisticsPending is set when a due statistics refresh was skipped for an index rebuild or
	// failed, so each later stamped partition tries it again until one succeeds. It is not kept across a restart.
	statisticsPending atomic.Bool

	// prunedStatistics is one more than the 288-block range (height/TxMinedPartitionBlocks) the prune
	// pass last refreshed the statistics in at utxostore_laneMigration lanes, or zero before its first.
	prunedStatistics atomic.Uint64

	// bodyRetention is how long the serialized transaction bytes are kept, in blocks.
	bodyRetention uint32

	// checkpoints is the active network's chain checkpoint list, the store's own copy of the
	// boundary two rules test against. A create that carries a block writes the pair onto its
	// UTXOs at birth only at or below the highest checkpoint, where the chain is header-proven
	// and the value is final; above it such a create writes an identity row and a containment
	// row and leaves the UTXOs at (0,0) for the deep stamp, exactly as a create that carries no
	// block does. And an un-mine of a block at or below the highest checkpoint is refused,
	// because "final at birth" is only true if nothing un-mines a checkpoint-certified block.
	// Nil on a network with no checkpoints, where BelowCheckpoint is false at every height, so
	// every block-carrying create there takes the identity route and no un-mine is refused.
	checkpoints []chaincfg.Checkpoint

	// oldestUndoLeaf is the lowest attached spend_journal partition, plus one, so zero means
	// "none attached". The create claims' containment probe is bounded below by the first
	// height of that partition as well as by the fixed 2,016-block reach (see claimFloor): a
	// fully spent transaction can be re-offered as itself only while the undo copies of its
	// inputs live, and those live in the attached undo partitions. It is kept in step by the
	// two paths that change the set, the leaf creation and the leaf drop, so the block path
	// never reads the catalog to compute a floor.
	oldestUndoLeaf atomic.Uint32

	// bodyCheckpoints is the checkpoint list a MINED create's height is tested against to
	// decide whether it writes serialized bytes at all: the active network's list, when
	// utxostore_skipTxBodyBelowCheckpoint is on, and nil otherwise.
	//
	// The LIST is kept rather than a height, because the test is model.BelowCheckpoint and not
	// a comparison written here. model/checkpoint.go is the single boundary definition every
	// below-checkpoint gate shares -- the outpoint-only spend gate this rides behind included
	// -- and re-deriving it locally is how two gates end up disagreeing. They would already
	// disagree at genesis: BelowCheckpoint excludes height 0, a bare `height <= highest` does
	// not, so the coinbase of the genesis block keeps its body under the shared rule and lost
	// it under the local one.
	//
	// NIL MEANS OFF, and it means off for two reasons that utxocide rather than one standing
	// in for the other: the setting being off leaves it nil, and a network with no checkpoints
	// (regtest, teratestnet) has nothing to be below. BelowCheckpoint answers false for both,
	// because it requires a highest checkpoint above 0, so one predicate covers both without a
	// second flag to keep in step with this one.
	//
	// See the setting's longdesc for why below the checkpoint the bytes are not needed: the
	// subtree data files hold them, the outpoint-only spend route reads no parent body, and
	// this store's decorate reads the UTXO row.
	bodyCheckpoints []chaincfg.Checkpoint

	// stampDepth is how many blocks deep a tx_mined partition must be before the stamp writes
	// its blocks onto UTXOs: twice the network's coinbase maturity, rounded up to a whole
	// reference partition, scaled with the retention and rounded up to a whole partition of this
	// database. See deriveHorizons.
	stampDepth uint32

	// widths are this database's partition widths, recorded when its schema was first created.
	// See PartitionWidths.
	widths PartitionWidths

	// claimReach is how far below the store's height the create claims' containment probe reads,
	// in blocks. See claimFloor.
	claimReach uint32

	// retainIndefinitely is the operator's explicit request to keep every tx_mined partition
	// and undo partition. Below utxostore_laneMigration lanes the stamp still runs; only the drops are
	// skipped, and a gauge shows the request so the growth is visible.
	retainIndefinitely bool

	// stampPageHook, when set by a test in this package, is called after each stamp page
	// commits with the page number, and once more after the last page and before the
	// completion transaction with page -1. Returning an error abandons the pass as a crash
	// would. It performs no write.
	stampPageHook func(wLo uint32, page int) error

	// dropHook, when set by a test in this package, is called between a tx_mined partition's
	// detach and its drop, so a test can record the order of drops or stand in for a crash.
	dropHook func(window string)

	// belowWidth is the positions each tx_below partition spans, and belowPartitions the ones this
	// process has made or seen. openBelow sets the width, at utxostore_laneMigration lanes.
	belowWidth      uint64
	belowPartitions sync.Map

	// oldMined is set at utxostore_laneMigration lanes while a tx_mined partition is attached: a
	// database switched to lanes keeps the records written before the switch until they age out.
	// The statements that read tx_mined on their own run only while it is set. Open and this
	// process's prune pass set it; a process that does not prune keeps the value it opened with.
	oldMined atomic.Bool

	// laneFloors is where the pruner pass reads the lane floors it drops tx_below partitions by.
	// Without one it drops none. See SetLaneFloorSource.
	laneFloors LaneFloorSource

	// stuckFlagReadHook, when set, runs in a stuck-flag clear between its read and its row locks.
	// Tests only.
	stuckFlagReadHook func()

	// minedReleaseHook, when set, runs in recordMined after its lock release, inside its
	// transaction. Tests only.
	minedReleaseHook func()

	// markReleaseHook, when set, runs in mark-on after its lock release, inside its transaction.
	// Tests only.
	markReleaseHook func()

	// lookupStepHook, when set, runs in lookupManyLane after step 1 (the identity and first
	// containment reads) and after step 2 (the UTXO read), with the step's number. Tests only.
	lookupStepHook func(step int)

	// utxoIndexDecider decides whether a utxo_pN_ukey index has bloated past the point
	// worth a REINDEX CONCURRENTLY. New sets it to utxoIndexNeedsRebuild; it exists as a
	// field, rather than the pruner calling that function directly, so a test can swap in a
	// stub and observe that the pruner consulted it, without needing a real index bloated
	// past the threshold or a real REINDEX to complete.
	utxoIndexDecider func(indexBytes, rows int64) bool

	// createBatcher collects Create calls arriving from many goroutines and sends them as
	// one pipelined round trip.
	//
	// Without it every Create was three separate round trips and this store ran at roughly
	// 470 creates a second on a local instance, because the cost was round trips rather than
	// rows. Both other implementations of this interface batch, the sql store through four
	// batchers and aerospike through six, and the measured difference on the one call that
	// already took a slice was 19x: 52 microseconds per transaction batched against 1,008
	// unbatched.
	//
	// nil when the configured size is 1 or less, which is how a caller asks for the
	// unbatched path.
	createBatcher *batcher.Batcher[createItem]

	// createInFlight counts batches whose database work has started but not finished.
	//
	// The batcher's own Close guarantees every queued item has been HANDED TO the callback,
	// not that the callback has returned. With background dispatch the callback hands the
	// work to a pool and returns immediately, so writes were still landing after Close. That
	// is wrong on its own terms, and it showed up as one test's batch inserting into tables
	// the next test had already dropped and recreated.
	createInFlight sync.WaitGroup

	// spendAndCreateBatcher collects SpendAndCreate calls, which is every production write,
	// and applies each batch in one database transaction. See spend_and_create_batch.go.
	// nil when the configured size is 1 or less.
	spendAndCreateBatcher  *batcher.Batcher[spendAndCreateItem]
	spendAndCreateInFlight sync.WaitGroup

	// closed is set at the top of Close, under closeMu's write lock, so a call arriving after
	// it takes the direct path and gets the pool's error rather than a send on a batcher's
	// closed channel. closeMu is what makes that hold: enqueue keeps the read lock from its
	// check of closed until the item is on the channel, so Close cannot close a batcher between
	// the two.
	closed  atomic.Bool
	closeMu sync.RWMutex

	// getBatcher funnels single reads into one BatchDecorate call. Reads take no locks, so
	// batches may run concurrently.
	getBatcher  *batcher.Batcher[getItem]
	getInFlight sync.WaitGroup

	// lockBatcher collects the single-hash lock changes that two-phase commit produces, one
	// per mempool transaction. Serialised, because two batches can name the same transaction
	// and the update touches its UTXO rows.
	lockBatcher  *batcher.Batcher[lockItem]
	lockInFlight sync.WaitGroup
}

// poolTracer, when set, is installed on the connection pool of every store New opens. A test and
// benchmark seam; nil in production.
var poolTracer pgx.QueryTracer

// New opens the store and installs the schema.
//
// The store is reached by its own URL scheme, utxoset://, so that an operator selecting it
// has to mean it rather than flipping a query parameter on a postgres:// URL that points at
// an incompatible schema. pgx knows nothing about that scheme, and given it will not fail
// cleanly: it folds the entire URL into a config parameter and falls back to a unix socket,
// which surfaces as a baffling "unrecognized configuration parameter" against the wrong
// host. So normalise it here, at the one place that owns the connection.
func New(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, storeURL *url.URL) (*Store, error) {
	// A stamping step this build does not implement is refused before any connection, so a tool
	// that opens the store without the daemon never adds the lane columns for it.
	if tSettings.UtxoStore.LaneMigration.Stamps() {
		if err := settings.CheckLaneMigration(tSettings.UtxoStore.LaneMigration); err != nil {
			return nil, err
		}
	}

	cfg, seeding, err := poolConfig(storeURL)
	if err != nil {
		return nil, err
	}

	// Postgres must not JIT-compile this store's queries, and the reason is the row estimates
	// rather than anything about JIT itself.
	//
	// Every hot statement here hands its batch over as an array and unpacks it with unnest, so
	// the planner has no statistics for the values it will be given. It guesses, and because
	// every table is partitioned the guess is then multiplied by the partition count. On the
	// mainnet soak box the live-UTXO probe reads about twenty index pages and is costed at
	// 679,043, and the decorate read is costed at 1,465,539. Postgres compiles above 100,000 and inlines
	// and optimises above 500,000, so both clear every threshold on every execution.
	//
	// The compile is not the flat cost it looks like. The same statement took 1,430,530 ms, then
	// 499 ms on the very next execution in the same session, against 28 ms with JIT off. Nothing
	// caches compiled code between executions, so what varied was whether LLVM's own pages were
	// still resident. Under memory pressure they are not, and faulting them back in costs
	// minutes. At its best JIT makes this query eighteen times slower, at its worst fifty
	// thousand. There is no state in which it wins.
	//
	// This rides on the pool rather than the server because the blockchain store shares the same
	// postgres instance. Its heaviest statement is costed at 37,422, well under the threshold, so
	// it neither gains nor loses from JIT and should not have the choice made on its behalf.
	//
	// RuntimeParams travels in the startup packet, so a reconnect carries it too. jit is a
	// USERSET setting, which is what makes that legal.
	cfg.ConnConfig.RuntimeParams["jit"] = "off"

	// Every statement is planned once per connection and the plan reused: planning every
	// execution was 11% of the server's CPU on the mixed load. A reused (generic) plan cannot see
	// the batch width or the table sizes of the moment, so the plan's shape is pinned here
	// instead of left to estimates.
	//
	// The estimates fail in two ways. unnest of an array parameter is always estimated at 10
	// rows, so a join of the keys against a partition is costed as if the batch were tiny; and a
	// plan made while a partition was empty, or analysed empty, stays cached as the partition
	// grows, until an ANALYZE or DDL invalidates it. Measured with an analysed empty UTXO
	// partition: the cached plan of a fenced 500-key read scanned the whole partition per key
	// once 200,000 rows had been loaded, 3,689 ms against 0.65 ms; the spend hash-joined a
	// sequential scan of all eight partitions. That is the 2026-10-23 mainnet shape, a hash join
	// over a sequential scan of 4.56 billion UTXO rows.
	//
	// With sequential scans, hash joins and merge joins switched off, a keyed statement is left
	// with nested loops and index reads. Three shapes keep those reads keyed when a partition was
	// analysed empty and reading it whole looks free: a join on the leading index column is
	// written as a range (u.ukey >= k.ukey AND u.ukey <= k.ukey), which is not mergeable and so
	// gives a whole-index read no sort order worth having; a per-row read of another table goes in
	// a LATERAL subquery or an EXISTS fenced with OFFSET 0, so it is planned per outer row; and a
	// join between two sets the statement built itself goes through a hashed subquery
	// (x IN (SELECT ...)) IS TRUE, which these switches do not touch, so it stays linear. A
	// whole-table scan runs inside scanByDesign, which turns the switches back on for its own
	// transaction. The small preserved_parent expiry sweep runs on the pool: it has no index
	// on the expiry height, so a sequential scan is its only path even with the switch off.
	// TestStorePinsEveryStatementPlan checks the inventoried keyed statements.
	//
	// A value that decides which partitions a statement touches -- a leaf, a height floor, the
	// body flag -- is written into the text (inline), so the reused plan is pruned and locked at
	// plan time as the custom plan was. These ride on the pool for the same reason jit does: the
	// settings are USERSET, travel in the startup packet, and do not touch the blockchain store
	// sharing the instance.
	cfg.ConnConfig.RuntimeParams["plan_cache_mode"] = "force_generic_plan"
	cfg.ConnConfig.RuntimeParams["enable_seqscan"] = "off"
	cfg.ConnConfig.RuntimeParams["enable_hashjoin"] = "off"
	cfg.ConnConfig.RuntimeParams["enable_mergejoin"] = "off"

	// Each distinct statement text is prepared once per connection and kept with its plan, about
	// 140 KB each on Postgres 16 and 19. The written-in leaf and body flag make up to 386 live
	// texts, and each 288-block floor step brings up to 112 new ones, which take the place of the
	// old floor's texts as those go unused: pgx evicts the least recently used. A larger cache
	// would hold the dead floors' plans on every connection instead.
	cfg.ConnConfig.StatementCacheCapacity = statementCacheCapacity

	// A test seam: a benchmark counts the statements and commits a write issues. nil in production.
	if poolTracer != nil {
		cfg.ConnConfig.Tracer = poolTracer
	}

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, errors.NewStorageError("[utxoset] open pool", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, errors.NewStorageError("[utxoset] ping", err)
	}

	s := &Store{logger: logger, settings: tSettings, pool: pool,
		utxoIndexDecider: utxoIndexNeedsRebuild,
		seeding:          seeding}

	s.NameLaneBurns(laneStoreName)
	s.NameLaneReturns(laneStoreName)

	if seeding {
		logger.Warnf("[utxoset] seeding mode is on (seeding=true on the store URL): seeded creates write coins only, with their block height and no containment or identity row. Use it only for a seed from a UTXO snapshot, never for a running node")
	}

	// The SAME checkpoint list the outpoint-only spend gate tests against
	// (model.OutpointOnlyEligible -> model.BelowCheckpoint), so the heights at which this store
	// stops writing bodies cannot drift from the heights at which spends stop reading them.
	// The height in the log line is for the operator; the gate itself never uses it.
	if tSettings.UtxoStore.SkipTxBodyBelowCheckpoint && tSettings.ChainCfgParams != nil {
		s.bodyCheckpoints = tSettings.ChainCfgParams.Checkpoints

		logger.Infof("[utxoset] skipping the tx_body write for transactions mined below the highest hardcoded checkpoint, at height %d; block persister and the asset service need the subtree data files for those blocks, and no body is ever written retroactively", model.HighestCheckpointHeight(s.bodyCheckpoints))
	}

	// The stamp depth follows the network's coinbase maturity, 100 on every network today, and
	// the UTXO store retention: 288 at the default retention.
	maturity := uint32(100)

	if tSettings.ChainCfgParams != nil {
		s.checkpoints = tSettings.ChainCfgParams.Checkpoints
		maturity = uint32(tSettings.ChainCfgParams.CoinbaseMaturity)
	}

	if tSettings.UtxoStore.RetainWindowsIndefinitely {
		s.retainIndefinitely = true
		retainIndefinitelyGauge.Set(1)

		logger.Warnf("[utxoset] utxostore_retainWindowsIndefinitely is on: no tx_mined partition and no undo partition will be dropped; the stamp still runs below utxostore_laneMigration lanes and the disk grows without bound")
	} else {
		retainIndefinitelyGauge.Set(0)
	}

	// Refused BEFORE the schema is installed and before any write, beside the schema gate. On
	// this store the pruner is not only the drop: under the block-facts design it also runs
	// the deep stamp, the pass that writes each block onto the UTXOs of transactions seen
	// before their block and deletes their identity rows. Skipping the pruner during catch-up
	// would switch off both the stamp and every partition drop for the whole of catch-up, and
	// the disk would fill in silence. Below utxostore_laneMigration lanes the stamp always runs on
	// this store and has no off switch. An operator who wants to keep every partition has a different
	// lever: utxostore_retainWindowsIndefinitely, which skips the drops and nothing else.
	if tSettings.Pruner.SkipDuringCatchup {
		pool.Close()

		return nil, errors.NewConfigurationError(
			"[utxoset] pruner_skipDuringCatchup is true, and the utxoset store refuses to start with it: on this store the pruner also runs the stamp, so skipping it during catch-up switches off the stamp and every partition drop for the whole catch-up and fills the disk in silence. Below utxostore_laneMigration lanes the stamp always runs and has no off switch. To keep partitions past their retention set utxostore_retainWindowsIndefinitely instead of skipping the pruner")
	}

	// The partition widths are the database's, and the horizons follow the retention against them.
	// Refused, like the catch-up skip above, before the store writes anything.
	if err := s.openRetention(ctx, maturity); err != nil {
		pool.Close()
		return nil, err
	}

	if err := CreateSchema(ctx, pool, s.widths); err != nil {
		pool.Close()
		return nil, errors.NewStorageError("[utxoset] create schema", err)
	}

	// At lanes it only looks: prepare-lane-schema has added every column by then, or the store refuses below.
	laneColumn, err := openLaneColumns(ctx, pool, tSettings.UtxoStore.LaneMigration.Stamps() && !tSettings.UtxoStore.LaneMigration.StopsMinedWrites())
	if err != nil {
		pool.Close()
		return nil, errors.NewStorageError("[utxoset] lane position columns", err)
	}

	s.laneColumn = laneColumn
	s.laneShadow = tSettings.UtxoStore.LaneMigration.Stamps()

	if s.laneParentColumn, s.laneCoinColumn, err = openLaneCopyColumns(ctx, pool, laneColumn); err != nil {
		pool.Close()
		return nil, errors.NewStorageError("[utxoset] lane copy columns", err)
	}

	// Lane input is strict at lanes: without lane_position on utxo and spend_journal, every spend of a
	// stored output would be refused, and without parent_lane_positions new records would keep no copy
	// of their parents' positions. So the store refuses to open. A database missing an identity column is
	// refused too: openLaneCopyColumns then reports neither copy.
	if tSettings.UtxoStore.LaneMigration.StopsMinedWrites() && (!s.laneParentColumn || !s.laneCoinColumn) {
		pool.Close()

		return nil, errors.NewConfigurationError("[utxoset] utxostore_laneMigration=%s needs the lane schema (parent_lane_positions %t, utxo and spend_journal lane_position %t); run teranode-cli prepare-lane-schema with the node stopped",
			tSettings.UtxoStore.LaneMigration, s.laneParentColumn, s.laneCoinColumn)
	}

	if tSettings.UtxoStore.LaneMigration.StopsMinedWrites() {
		if err := s.openBelow(ctx); err != nil {
			pool.Close()
			return nil, err
		}

		if err := s.loadOldMined(ctx); err != nil {
			pool.Close()
			return nil, err
		}
	}

	if s.laneShadow && (!s.laneParentColumn || !s.laneCoinColumn) {
		logger.Warnf("[utxoset] lane positions are on but the lane schema is not fully installed (parent_lane_positions %t, utxo and spend_journal lane_position %t): records go without the missing copies, counted in teranode_lane_record_positions_total and teranode_lane_spend_positions_total; run teranode-cli prepare-lane-schema with the node stopped to install them",
			s.laneParentColumn, s.laneCoinColumn)
	}

	if err := s.loadOldestUndoLeaf(ctx); err != nil {
		pool.Close()
		return nil, err
	}

	// The create batcher, sized from the same settings the sql and aerospike stores use, so
	// one knob tunes every implementation.
	//
	// Dispatch is serialised rather than backgrounded, which differs from the sql store's
	// create batcher. See newCreateBatcher for why: this callback may also run DDL, and
	// Close can only be honest about drained work if the callback has actually returned.
	if size := tSettings.UtxoStore.StoreBatcherSize; size > 1 {
		d := time.Duration(tSettings.UtxoStore.StoreBatcherDurationMillis) * time.Millisecond
		s.createBatcher = newCreateBatcher(s, size, d,
			tSettings.UtxoStore.StoreBatcherDrainMode, tSettings.UtxoStore.StoreBatcherGreedyAccumulate)

		// The production write path. Same width and window as the create batcher, because
		// they carry the same statement; concurrency from the bound every other store's
		// batchers share.
		s.spendAndCreateBatcher = newSpendAndCreateBatcher(s, size, d, tSettings.BatcherBackground,
			tSettings.UtxoStore.BatcherMaxConcurrent,
			tSettings.UtxoStore.StoreBatcherDrainMode, tSettings.UtxoStore.StoreBatcherGreedyAccumulate)
	}

	if size := tSettings.UtxoStore.GetBatcherSize; size > 1 {
		d := time.Duration(tSettings.UtxoStore.GetBatcherDurationMillis) * time.Millisecond
		s.getBatcher = newGetBatcher(s, size, d,
			tSettings.UtxoStore.GetBatcherDrainMode, tSettings.UtxoStore.GetBatcherGreedyAccumulate)
	}

	if size := tSettings.UtxoStore.LockedBatcherSize; size > 1 {
		d := time.Duration(tSettings.UtxoStore.LockedBatcherDurationMillis) * time.Millisecond
		s.lockBatcher = newLockBatcher(s, size, d, tSettings.BatcherBackground, tSettings.UtxoStore.BatcherMaxConcurrent,
			tSettings.UtxoStore.LockedBatcherDrainMode, tSettings.UtxoStore.LockedBatcherGreedyAccumulate)
	}

	metricsPool.Store(pool)

	return s, nil
}

// SupportsOutpointOnlySpend reports that this store can spend by outpoint alone.
//
// This gates the below-checkpoint fast path (model.OutpointOnlyEligible). It is true
// here for a structural reason rather than as an optimisation: the UTXO table IS the
// outpoint set, so a spend needs nothing but the outpoint to be authorised.
func (s *Store) SupportsOutpointOnlySpend() bool { return true }

// NetsBelowCheckpoint is true: SpendAndCreateMulti writes a below-checkpoint outpoint-only list,
// locked or not, through the order-free netted write, with no spend-journal rows
// (netted_below.go).
func (s *Store) NetsBelowCheckpoint() bool { return true }

// SetBlockHeight records the chain height.
//
// It deliberately does NOT decide whether spends are reversible. An earlier version of
// this drove sync mode from model.BelowCheckpoint here, switching the journal off for
// the whole initial sync on the reasoning that a reorg is impossible below the
// checkpoint. That reasoning is sound and still irrelevant, because the journal's
// second job outweighs its first: see the spend_journal comment in schema.go for why it
// has no off-switch.
func (s *Store) SetBlockHeight(height uint32) error {
	return s.BlockStateFields.SetBlockHeight(height)
}

func (s *Store) PoolMaxConns() int { return int(s.pool.Config().MaxConns) }

// enqueue runs put, which hands one item to a batcher, unless the store is closing. It reports
// whether put ran; a caller told false takes its direct path instead. The read lock is held
// across put so Close, which takes the write lock before it closes any batcher, cannot close
// the channel between the check and the send.
func (s *Store) enqueue(put func()) bool {
	s.closeMu.RLock()
	defer s.closeMu.RUnlock()

	if s.closed.Load() {
		return false
	}

	put()

	return true
}

func (s *Store) Close(_ context.Context) error {
	s.closeMu.Lock()
	s.closed.Store(true)
	s.closeMu.Unlock()

	// Stop the batcher BEFORE the pool, and stop it at all.
	//
	// Without this the batcher's goroutine outlives the store: a batch still queued when
	// Close returns flushes afterwards, into a pool that is gone or, worse, into whatever
	// schema exists by then. That surfaced as "no partition of relation tx_body found for
	// row" in a test whose predecessor's batch landed after the tables had been dropped and
	// recreated. Close drains what is queued and shuts the worker down, so a caller that has
	// closed the store has genuinely finished with it.
	if s.createBatcher != nil {
		s.createBatcher.Close() // every queued item has now been handed to the callback
		s.createInFlight.Wait() // and now every callback has actually finished
	}

	if s.spendAndCreateBatcher != nil {
		s.spendAndCreateBatcher.Close()
		s.spendAndCreateInFlight.Wait()
	}

	// getBatcher and lockBatcher take no schema-changing locks, but the same rule applies:
	// a batch still in flight when Close returns would run against a pool that Close is
	// about to close underneath it.
	if s.getBatcher != nil {
		s.getBatcher.Close()
		s.getInFlight.Wait()
	}

	if s.lockBatcher != nil {
		s.lockBatcher.Close()
		s.lockInFlight.Wait()
	}

	metricsPool.CompareAndSwap(s.pool, nil)
	s.pool.Close()

	return nil
}

func (s *Store) Health(ctx context.Context, _ bool) (int, string, error) {
	if err := s.pool.Ping(ctx); err != nil {
		return 503, "utxoset: unreachable", errors.NewStorageError("[utxoset][Health] ping", err)
	}

	return 200, "utxoset: ok", nil
}

// openRetention derives the store's horizons from the UTXO store retention (global_blockHeightRetention
// plus utxostore_blockHeightRetentionAdjustment, the value block assembly's deep-reorg halt uses) against this
// database's partition widths, refuses a value below its floor unless the override is on, and
// records the widths on a database that has none. It reads before it writes, so a refusal leaves
// nothing behind. An opener that loses the race to record writes nothing and re-derives on the
// winner's widths, which cannot refuse a retention its own widths passed (TestRetentionDerivation).
func (s *Store) openRetention(ctx context.Context, maturity uint32) error {
	cfg := retentionConfig{
		retention:      s.settings.GetUtxoStoreBlockHeightRetention(),
		global:         s.settings.GlobalBlockHeightRetention,
		adjustment:     s.settings.UtxoStore.BlockHeightRetentionAdjustment,
		journalSetting: s.settings.UtxoStore.SpendJournalRetentionBlocks,
		maturity:       maturity,
		allowLow:       s.settings.UtxoStore.AllowRetentionBelowReorgDepth,
	}

	implied := WidthsFor(cfg.retention)

	widths, err := databaseWidths(ctx, s.pool, implied)
	if err != nil {
		return err
	}

	h, warnings, err := deriveHorizons(cfg, widths)
	if err != nil {
		return err
	}

	// Another service may have recorded first, with other widths.
	recorded, err := recordWidths(ctx, s.pool, widths)
	if err != nil {
		return err
	}

	if recorded != widths {
		if h, warnings, err = deriveHorizons(cfg, recorded); err != nil {
			return err
		}
	}

	for _, w := range warnings {
		s.logger.Warnf("[utxoset] %s", w)
	}

	if recorded != implied {
		s.logger.Infof("[utxoset] this database's partitions are %s blocks wide, fixed when it was created; %s implies %s, which a reset of the UTXO store adopts",
			recorded, cfg.name(), implied)
	}

	s.widths = recorded
	s.bodyRetention = h.bodyRetention
	s.journalRetention = h.journalRetention
	s.stampDepth = h.stampDepth
	s.claimReach = h.claimReach

	s.logger.Infof("[utxoset] retention %d: partitions %s blocks wide; tx_body retention %d, spend journal retention %d, stamp depth %d, create probe reach %d",
		cfg.retention, recorded, h.bodyRetention, h.journalRetention, h.stampDepth, h.claimReach)

	s.journalKeep() // logs a raise at lanes once, at open

	return nil
}

// poolConfig is the driver configuration a store URL names, with the utxoset scheme read as
// postgres. seeding is this store's own argument, not the driver's: left on the URL, the driver
// would send it to the server as a runtime parameter, which the server refuses. So it is taken off
// and returned.
func poolConfig(storeURL *url.URL) (*pgxpool.Config, bool, error) {
	dsn := *storeURL
	if dsn.Scheme == utxo.NettingStoreScheme {
		dsn.Scheme = "postgres"
	}

	q := dsn.Query()
	seeding := q.Get("seeding") == "true"
	q.Del("seeding")
	dsn.RawQuery = q.Encode()

	cfg, err := pgxpool.ParseConfig(dsn.String())
	if err != nil {
		return nil, false, errors.NewStorageError("[utxoset] parse dsn", err)
	}

	return cfg, seeding, nil
}
