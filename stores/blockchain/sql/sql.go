// Package sql implements the blockchain.Store interface using SQL database backends.
// It provides concrete SQL-based implementations for all blockchain operations
// defined in the interface, with support for different SQL engines including PostgreSQL
// and SQLite.
//
// The implementation includes:
// - Efficient block and transaction storage and retrieval
// - Block header caching for performance optimization
// - Support for chain reorganization
// - Block validation status tracking
// - Chain state management
// - Database schema creation and migration
// - Performance optimizations for bulk imports
//
// The SQL store can be configured with different caching strategies and
// performance settings based on the deployment requirements.
// Package sql implements the ledger store on a SQL database.
//
// Three mechanisms in this package are written for a topology no deployment
// in this repository currently runs - more than one Blockchain process
// against one database:
//
//   - the durable block-ID reservation table (assign_block_id.go), whose
//     entries "survive ttlcache TTL expiry, restart, and a second instance";
//   - the fixed advisory lock serialising schema creation (createPostgresSchema,
//     a number two processes must agree on);
//   - the catalog-probe fast path that keeps a concurrent instance's
//     on_main_chain rebuild from queuing every reader behind DDL locks
//     (the cascade described at createPostgresSchema, rebuilt from an incident).
//
// They are not speculative. The in-process halves of the same races are
// real in a single instance - two ingestion paths (legacy netsync and
// catch-up) can bring the same block in during IBD, and reservations must
// survive a restart to keep promised ids honest across it - so the table
// and the probe pay their way even where only one process runs. What they
// additionally buy is readiness for multi-instance operation; whether that
// topology is actually coming is open question 59 (reconciliation notes
// section 83), and if the answer is no, the cross-process layers can be
// simplified - deliberately, with this comment removed.
package sql

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/csv"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/usql"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jellydator/ttlcache/v3"
	"github.com/lib/pq"
	"golang.org/x/sync/singleflight"
	_ "modernc.org/sqlite"
)

// chainWalkCacheTTL is the time-to-live for chain walk cache entries (GetBlockHeaderIDs,
// GetBlockHeaders). Set to 10 minutes because block validation in production can take
// several minutes, and the cached results (parent_id walks) are immutable.
const chainWalkCacheTTL = 10 * time.Minute

const errCouldNotCreateBlocksTable = "could not create blocks table"

const errCouldNotCreateHeightIndex = "could not create idx_height index"

// blockIDReservationTTL bounds how long a block-id reservation (AssignBlockID)
// survives in the in-memory L1 cache without a commit. Reservations are normally
// cleared on commit; the TTL only reclaims L1 entries for blocks that are fetched
// but never committed. The durable L2 table (block_id_reservations) outlives this
// TTL; the sweep below reclaims a row only once its block is stored.
const blockIDReservationTTL = 10 * time.Minute

// staleReservationSweepAge is how old a durable block-id reservation (block_id_reservations)
// must be before reservationSweepLoop may reclaim it, and it reclaims one only when its block is
// stored. A reservation of a block that is not stored is kept however old it is: quick validation
// takes it before it writes any of the block's records, so it marks a run that may have stopped
// part way. While it exists StoreBlock refuses a non-genesis block stored without an id, valid or
// invalid; a store that passes the reserved id, and a block already stored, still go through.
const staleReservationSweepAge = 1 * time.Hour

// rebuildOffChainSetTimeout bounds the duration of rebuildOffChainSet calls made with
// context.Background() (in InvalidateBlock, RevalidateBlock). This prevents the rebuild
// from blocking indefinitely if the DB is slow/unhealthy while still surviving caller
// context cancellation.
const rebuildOffChainSetTimeout = 30 * time.Second

// migrationFullRebuildTimeout bounds the one-shot full-chain rebuildOnMainChainFlag
// that runs at startup the first time the on_main_chain column is populated.
// Unlike a bounded-window rebuild, which walks 10×CoinbaseMaturity blocks below
// the tip, extended down to any recorded floor, under rebuildOffChainSetTimeout,
// the migration walks the full chain via a recursive CTE and its runtime scales
// with chain length. A floor can lie as low as genesis, so the background repair
// hands a bounded walk that runs out of rebuildOffChainSetTimeout to the full
// walk and this budget (see attemptOnMainChainRepair). On a
// multi-million-block chain on an undersized VM the full walk can take several minutes,
// so the 30 s window used elsewhere is too short: if the migration times out,
// the column is left unpopulated and CheckBlockIsInCurrentChain's fast path
// returns no rows, silently breaking validation for any block below the
// windowed-rebuild floor. 30 minutes is generous enough for any realistic
// chain while still providing a safety net against a truly stuck query.
const migrationFullRebuildTimeout = 30 * time.Minute

// SQL implements the blockchain.Store interface using SQL database backends.
// It provides a complete implementation of blockchain data storage and retrieval
// operations with support for different SQL engines, caching mechanisms, and
// performance optimizations.
type SQL struct {
	// db is the underlying SQL database connection pool
	db *usql.DB
	// reconcileHook, when set by a test, replaces the result of the on_main_chain
	// reconciliation that StoreBlock runs inside the fork-path transaction. It is
	// per store rather than package-global, so tests cannot leak it into each other.
	// Always nil in production.
	reconcileHook func() error
	// rebuildTxHook, when set by a test, replaces the transaction that each attempt of
	// rebuildOnMainChainFlag runs, so a test can fail the on_main_chain rebuild without a
	// database fault. Per store for the same reason as reconcileHook. Always nil in
	// production.
	rebuildTxHook func(ctx context.Context, full bool, floor int64) error
	// rebuildSnapshotHook, when set by a test, runs inside each on_main_chain rebuild
	// transaction once it has read the best block, so a test can hold a walk at its
	// snapshot while another writer commits. Always nil in production.
	rebuildSnapshotHook func(full bool)
	// forkBestReadHook, when set by a test, runs on StoreBlock's fork path after the best
	// height is read and before the transaction takes the chain write lock, so a test can move
	// the best chain from another process in between. Always nil in production.
	forkBestReadHook func()

	// newestFloorsReadHook, when set by a test, runs in NewestLaneFloors after it reads the newest
	// anchored height and before it reads the floors there.
	newestFloorsReadHook func()
	// storedHook, when set by a test, runs in StoreBlock once the block's row is committed and
	// before the reservation is dropped, so a test can read the attempt's state after its INSERT.
	// Always nil in production.
	storedHook func()
	// unlockedFullRepair is true when the background on_main_chain repair runs its full
	// walk without slowPathMu. Only PostgreSQL, which lets other writers in while the walk
	// runs; see attemptOnMainChainRepair.
	unlockedFullRepair bool
	// onMainChainRepair records a failed on_main_chain write that the running process
	// still owes a repair for. See on_main_chain_repair.go.
	onMainChainRepair onMainChainRepairState
	// engine identifies which SQL engine is being used (PostgreSQL, SQLite, etc.)
	engine util.SQLEngine
	// logger provides structured logging capabilities
	logger ulogger.Logger
	// responseCache provides a time-based cache for frequently accessed query results
	// with automatic generation tracking to prevent stale results from being cached
	responseCache *GenerationalCache
	// cacheTTL defines the time-to-live duration for cached items
	cacheTTL time.Duration
	// chainParams contains the blockchain network parameters (mainnet, testnet, etc.)
	chainParams *chaincfg.Params

	// catchupCheckpointHeight is catch-up's checkpoint override height when both its height and hash
	// are set (blockvalidation_catchup_checkpoint_height and _hash), or 0.
	catchupCheckpointHeight uint32
	// rawMinerTag controls whether miner tags are returned raw (true) or sanitized (false)
	rawMinerTag bool
	// offChainBlockIDs holds the set of block IDs known to NOT be on the main chain
	// (fork/orphan blocks). This set is tiny (a few hundred entries on all of mainnet)
	// and allows CheckBlockIsInCurrentChain to answer with a pure in-memory lookup
	// instead of an expensive recursive CTE.
	// Rebuilt via rebuildOffChainSet() on fork detection, invalidation, or revalidation.
	offChainBlockIDs   map[uint32]struct{}
	offChainBlockIDsMu sync.RWMutex
	// maxBlockID tracks the highest block ID ever stored. Any requested block ID above
	// this value cannot exist in the database, so CheckBlockIsInCurrentChain returns
	// false without consulting the off-chain set. This prevents non-existent/garbage
	// block IDs from being incorrectly treated as on-chain.
	maxBlockID atomic.Uint64
	// blockIDReservations maps a not-yet-committed block hash to the block ID
	// reserved for it. Two ingestion paths (legacy netsync + blockvalidation
	// catchup) can race on the same block during IBD; without a shared authority
	// each calls nextval and gets a DIFFERENT id, one of which is written into the
	// block's UTXO mined-info while the block commits under the other — orphaning
	// the first id (a phantom that later fails checkOldBlockIDs and wedges sync).
	// This cache makes assignment idempotent per hash. Entries are deleted on
	// commit (StoreBlock) and auto-expire to bound growth from abandoned blocks.
	blockIDReservations *ttlcache.Cache[chainhash.Hash, uint64]
	// blockIDReservationMu serializes the check-then-reserve critical section so
	// concurrent callers for the same hash converge on one id.
	blockIDReservationMu sync.Mutex
	// chainWalkCache is a dedicated cache for chain-walking queries (GetBlockHeaderIDs,
	// GetBlockHeaders) that follow parent_id links. Unlike responseCache, this is only
	// invalidated on chain reorganizations (InvalidateBlock/RevalidateBlock), because
	// parent_id links are immutable once stored. This prevents the cache-thrashing
	// problem where responseCache is wiped 5+ times per block by StoreBlock and
	// SetBlock* operations during sync.
	chainWalkCache *GenerationalCache
	// rebuildGroup deduplicates concurrent rebuildOffChainSet calls using singleflight.
	// When multiple StoreBlock calls detect forks simultaneously, only one rebuild
	// executes and the others wait for its result. This prevents race conditions where
	// concurrent rebuilds could produce inconsistent off-chain sets.
	rebuildGroup singleflight.Group
	// lastSuccessfulRebuild records the unix timestamp of the last successful
	// rebuildOffChainSet call, used for staleness detection and observability.
	lastSuccessfulRebuild atomic.Int64
	// backgroundDone signals the background refresh goroutine to stop.
	backgroundDone chan struct{}
	// background holds the goroutines New starts, which use the logger and the database. Close
	// waits for them until its context's deadline, so none logs or queries the closed database
	// after Close returns unless that deadline passed first.
	background sync.WaitGroup
	// lateRowDepth is settings.LaneLateRowDepth: a live floor writer with the same retention settings
	// anchors at least this far below its tip, so a row insert this deep is late; a shallower one is
	// late when under a stored floor's anchor on its chain (markLateRows).
	// laneFloorKeep is how many blocks of lane floors a lane keeps below its newest one
	// (laneFloorKeepBlocks). Both read once at construction from settings.
	lateRowDepth  uint32
	laneFloorKeep uint32
	// useInMemoryChainCheck controls whether CheckBlockIsInCurrentChain uses the
	// in-memory off-chain set (true) or the original SQL recursive CTE (false).
	// Read once at construction from settings; not changed at runtime.
	useInMemoryChainCheck bool
	// chainCheckShadowCompare makes CheckBlockIsInCurrentChain compute the
	// authoritative SQL answer alongside the in-memory one and compare them. Read
	// once at construction from settings; not changed at runtime. Only consulted
	// when useInMemoryChainCheck is true.
	chainCheckShadowCompare bool
	// chainCheckShadowChecks counts how many in-memory answers have been compared
	// against the authoritative answer since startup. A soak needs this next to the
	// mismatch count: zero mismatches is only good news if the comparison ran.
	chainCheckShadowChecks atomic.Uint64
	// chainCheckShadowMismatches counts how many times the in-memory answer and the
	// authoritative answer have differed since startup. Exposed for the soak; a
	// non-zero value means the forked-set route is not safe to run on its own yet.
	chainCheckShadowMismatches atomic.Uint64
	// chainCheckShadowRejectChecks counts maxBlockID rejects seen, whether or not each one
	// was sampled for comparison. It is the denominator that says how much traffic the
	// sampled population represents.
	chainCheckShadowRejectChecks atomic.Uint64
	// chainCheckShadowAcceptChecks counts forked-set accepts seen while the comparison is
	// on. chainCheckShadowChecks merges these with the sampled rejects, so without this a
	// soak that exercised no accepts reads the same as one that exercised many and found
	// nothing, and accepts are the population the soak exists to measure.
	chainCheckShadowAcceptChecks atomic.Uint64
	// chainStateEpoch counts writes to the main-chain classification. Every caller that
	// has just changed on_main_chain bumps it, and a rebuild records the value it read
	// when its own read BEGAN. Comparing the two is the only way a caller can tell that
	// the set now installed observed its write. singleflight's `shared` flag cannot: it
	// is c.dups > 0, so it is true for the LEADER too whenever anyone joined, and false
	// for a joiner nobody else joined.
	chainStateEpoch atomic.Uint64
	// offChainSetEpoch is the chainStateEpoch value read at the START of whichever
	// rebuild produced the currently installed forked set. A value below a caller's
	// epoch means the installed set predates that caller's write.
	offChainSetEpoch atomic.Uint64
	// chainCheckShadowFailures counts comparisons that could not run because the
	// authoritative query errored. Without it, a node whose shadow query always fails
	// reports the same "nothing" as a node that never reached the route, and a soak
	// cannot tell "zero mismatches" from "zero comparisons".
	chainCheckShadowFailures atomic.Uint64
	// mainChainRebuilding is a reference counter: each caller that is about to (or
	// currently is) mutating the on_main_chain column Adds 1 on entry and Adds -1 on
	// exit. While the counter is > 0, all queries that use on_main_chain fall back to
	// the authoritative CTE so they never read a partially-updated flag. A counter
	// rather than a bool is required because multiple callers (reorg + invalidation,
	// startup + concurrent RPC) may overlap: a bool would be cleared by the first to
	// finish, exposing readers while later callers are still mid-update.
	mainChainRebuilding atomic.Int32
	// slowPathMu serializes all chain-mutating slow paths that depend on
	// "the current main-chain tip" being stable across an INSERT/UPDATE and
	// the follow-up on_main_chain reconciliation: StoreBlock's non-extend
	// branch, InvalidateBlock, RevalidateBlock, and applyOnMainChainSwitch.
	// Without it two concurrent slow-path writers can each capture the same
	// pre-best, each pick a different "winning" tip, and each commit a diff
	// that leaves the table with multiple branches flagged on_main_chain=true.
	// The fast extend path (parent == preBest, atomic INSERT, won the
	// maxBlockID CAS) does NOT take this mutex.
	slowPathMu sync.Mutex
	// blockTimestampCache holds recent blocks' timestamps by block ID, each with its parent's
	// ID, so calculateMedianTimePastForHeight follows parent links in memory instead of
	// querying SQL for every stored block during sync.
	blockTimestampCache *blockTimestampCache
	// parentWalkQueries counts the median-time parent walks that went to SQL because the cache
	// missed. Exposed for tests that check stored blocks read the cache.
	parentWalkQueries atomic.Uint64
	// bestBlockIDQueries counts how many times getBestBlockID has hit the database
	// (cache misses only). Exposed for tests to catch regressions that reintroduce
	// unnecessary per-block Postgres round-trips in the StoreBlock hot path.
	bestBlockIDQueries atomic.Uint64
}

// New creates and initializes a new SQL blockchain store instance.
//
// This constructor function establishes a database connection based on the provided URL,
// initializes the appropriate schema for the selected SQL engine, and configures caching
// and performance settings. For PostgreSQL, it applies optimizations based on whether
// the store is being used for bulk imports (seeder mode).
//
// Parameters:
//   - logger: Logger instance for recording operational events and errors
//   - storeURL: URL containing connection parameters and engine selection
//   - tSettings: Application settings containing cache configuration and other parameters
//
// Returns:
//   - *SQL: Initialized SQL store instance ready for blockchain operations
//   - error: Any error encountered during initialization, wrapped as StorageError
func New(logger ulogger.Logger, storeURL *url.URL, tSettings *settings.Settings) (*SQL, error) {
	logger = logger.New("bcsql")

	initPrometheusMetrics()

	db, err := util.InitSQLDB(logger, storeURL, tSettings, tSettings.BlockChain.PostgresPool)
	if err != nil {
		return nil, errors.NewStorageError("failed to init sql db", err)
	}

	switch util.SQLEngine(storeURL.Scheme) {
	case util.Postgres:
		const trueStr = "true"

		// offOrOn := "on"
		trueOrFalse := trueStr

		// The 'seeder' query parameter is used to optimize bulk imports by bypassing index creation.
		// Creating indexes during data insertion can significantly slow down the process, so we skip
		// index creation when 'seeder=true' is specified in the query parameters.
		if err = createPostgresSchema(logger, db, storeURL.Query().Get("seeder") != trueStr); err != nil {
			return nil, errors.NewStorageError("failed to create postgres schema", err)
		}

		if storeURL.Query().Get("seeder") == trueStr {
			// offOrOn = "off"
			trueOrFalse = "false"

			logger.Infof("Aggressively optimizing Postgres for bulk import")
		}

		// _, err = db.Exec(fmt.Sprintf(`ALTER SYSTEM SET synchronous_commit = '%s'`, offOrOn))
		// if err != nil {
		// 	return nil, errors.NewStorageError("failed to set synchronous_commit "+offOrOn, err)
		// }

		// _, err = db.Exec(fmt.Sprintf(`ALTER SYSTEM SET fsync = '%s'`, offOrOn))
		// if err != nil {
		// 	return nil, errors.NewStorageError("failed to set fsync "+offOrOn, err)
		// }

		// _, err = db.Exec(fmt.Sprintf(`ALTER SYSTEM SET full_page_writes = '%s'`, offOrOn))
		// if err != nil {
		// 	return nil, errors.NewStorageError("failed to set full_page_writes "+offOrOn, err)
		// }

		// _, err = db.Exec(`SELECT pg_reload_conf()`)
		// if err != nil {
		// 	return nil, errors.NewStorageError("failed to reload postgres config", err)
		// }

		_, err = db.Exec(fmt.Sprintf(`ALTER TABLE blocks SET (autovacuum_enabled = '%s')`, trueOrFalse))
		if err != nil {
			return nil, errors.NewStorageError("failed to set autovacuum_enabled "+trueOrFalse, err)
		}

	case util.Sqlite, util.SqliteMemory:
		if err = createSqliteSchema(db); err != nil {
			return nil, errors.NewStorageError("failed to create sqlite schema", err)
		}

	default:
		return nil, errors.NewStorageError("unknown database engine: %s", storeURL.Scheme)
	}

	useInMemory := tSettings.BlockChain.UseInMemoryChainCheck

	s := &SQL{
		db:                      db,
		engine:                  util.SQLEngine(storeURL.Scheme),
		logger:                  logger,
		responseCache:           NewGenerationalCache(tSettings.BlockChain.GenerationalCacheCapacity),
		cacheTTL:                2 * time.Minute,
		chainParams:             tSettings.ChainCfgParams,
		catchupCheckpointHeight: catchupCheckpointHeight(tSettings),
		rawMinerTag:             tSettings.BlockChain.RawMinerTag,
		useInMemoryChainCheck:   useInMemory,
		lateRowDepth:            tSettings.LaneLateRowDepth(),
		laneFloorKeep:           laneFloorKeepBlocks(tSettings),
		chainCheckShadowCompare: tSettings.BlockChain.ChainCheckShadowCompare,
		blockTimestampCache:     newBlockTimestampCache(),
		unlockedFullRepair:      util.SQLEngine(storeURL.Scheme) == util.Postgres,
	}

	s.backgroundDone = make(chan struct{})

	// The repair record must be able to take a mark before its loop is listening, since
	// the startup rebuild below can fail before the loop is started at the end of New.
	s.onMainChainRepair.backoff = onMainChainRepairInitialBackoff
	s.onMainChainRepair.startupLockWait = startupWatchLockWait
	s.onMainChainRepair.boundedTimeout = rebuildOffChainSetTimeout
	s.onMainChainRepair.wake = make(chan struct{}, 1)
	s.onMainChainRepair.stopped = make(chan struct{})

	s.blockIDReservations = ttlcache.New[chainhash.Hash, uint64](
		ttlcache.WithTTL[chainhash.Hash, uint64](blockIDReservationTTL),
		// Do not extend the TTL on lookups: a reservation must expire a fixed time
		// after it was created, so a repeatedly-polled-but-never-committed hash is
		// reclaimed instead of being kept alive by reads (bounds map growth).
		ttlcache.WithDisableTouchOnHit[chainhash.Hash, uint64](),
	)
	go s.blockIDReservations.Start() // janitor

	if useInMemory {
		s.chainWalkCache = NewGenerationalCache(tSettings.BlockChain.GenerationalCacheCapacity)
		s.offChainBlockIDs = make(map[uint32]struct{})
	}

	err = s.insertGenesisTransaction(logger, s.chainParams)
	if err != nil {
		s.blockIDReservations.Stop() // avoid leaking the janitor goroutine on the error path
		return nil, errors.NewStorageError("failed to insert genesis transaction", err)
	}

	if err = s.ensureChainWriteRow(context.Background()); err != nil {
		s.blockIDReservations.Stop()
		return nil, err
	}

	if useInMemory {
		// Initialise maxBlockID synchronously, before any query can be served.
		// maxBlockID is otherwise only set at the end of rebuildOffChainSet, which
		// runs asynchronously below and can time out on a cold cache during catchup —
		// leaving maxBlockID at 0 once the startup guard is released. A zero
		// maxBlockID makes CheckBlockIsInCurrentChain's in-memory path drop every
		// committed parent id as "above the highest id" and return a (false, nil)
		// false negative that checkOldBlockIDs escalates into a PERMANENT block
		// invalidation. This cheap MAX(id) query (an index-only scan, unlike the
		// timeout-prone off-chain CTE) closes that startup window. Best-effort: on
		// error the CTE fallback in CheckBlockIsInCurrentChain still keeps results
		// correct, so do not fail startup over it.
		maxIDCtx, maxIDCancel := s.shutdownAwareContext(rebuildOffChainSetTimeout)
		if scanErr := s.refreshMaxBlockID(maxIDCtx); scanErr != nil {
			s.logger.Warnf("startup: failed to initialise maxBlockID (will be set by first rebuild): %v", scanErr)
		}
		maxIDCancel()
	}

	// Hold the rebuild guard synchronously until the background goroutine has started
	// and incremented it itself. This ensures concurrent queries fall back to the CTE
	// from the moment New() returns, even before the goroutine is scheduled — without
	// this, there is a narrow window where maps/flags are unpopulated but the guard is 0.
	s.mainChainRebuilding.Add(1)

	// Rebuild the on_main_chain column and (if applicable) the in-memory off-chain set
	// asynchronously so startup is not blocked. The first rebuild after the column is
	// added (migration) walks the whole chain; subsequent starts walk only the last
	// 10×CoinbaseMaturity blocks.
	s.background.Go(func() {
		defer s.mainChainRebuilding.Add(-1) // release the guard held by New()

		// Detection is a COUNT comparison — always fast, so the standard bounded
		// timeout is appropriate.
		//
		// The floor a failed bounded rebuild is owed is read before the rebuild starts, so
		// a tip that moves up while the rebuild runs cannot lift it above the rebuild's
		// window, and on a context of its own, so a slow read can neither eat the rebuild's
		// budget nor run out of time behind the detection's two full-table counts.
		detectCtx, detectCancel := s.shutdownAwareContext(rebuildOffChainSetTimeout)
		full, err := s.needsFullOnMainChainRebuild(detectCtx)
		detectCancel()

		floor := noRepairFloor
		if err == nil && !full {
			floorCtx, floorCancel := s.shutdownAwareContext(rebuildOffChainSetTimeout)
			floor = s.startupRepairFloor(floorCtx)
			floorCancel()
		}
		if err != nil {
			// On error we cannot determine whether this is a fresh migration or
			// a consistent DB. A bounded rebuild would silently leave deep
			// blocks with on_main_chain=false and fast-path reads for those
			// blocks would return no rows. Err on the side of a full rebuild —
			// it is a one-time cost at startup, bounded rebuilds take over on
			// subsequent startups once flags are consistent.
			s.logger.Errorf("startup: needsFullOnMainChainRebuild: %v — assuming full rebuild needed", err)
			full = true
		}
		if full {
			s.logger.Infof("startup: on_main_chain appears unpopulated — running full-chain rebuild (migration)")
		}

		// The rebuild itself has two very different runtime profiles:
		//   - full=true: one-shot recursive CTE over the entire chain; can take
		//     minutes on multi-million-block chains, especially on undersized
		//     VMs. Needs migrationFullRebuildTimeout so the migration can
		//     actually complete — timing out here leaves on_main_chain
		//     unpopulated and silently breaks validation for deep blocks.
		//   - full=false: bounded to a 10×CoinbaseMaturity window above the
		//     tip; always short, so rebuildOffChainSetTimeout is sufficient
		//     and protects against runaway queries.
		rebuildTimeout := rebuildOffChainSetTimeout
		if full {
			rebuildTimeout = migrationFullRebuildTimeout
		}
		rebuildCtx, rebuildCancel := s.shutdownAwareContext(rebuildTimeout)
		s.startupRebuildOnMainChain(rebuildCtx, full, floor)
		rebuildCancel()

		if useInMemory {
			offChainCtx, offChainCancel := s.shutdownAwareContext(rebuildOffChainSetTimeout)
			defer offChainCancel()
			// Through the group, not straight to rebuildOffChainSet: startup must be
			// serialized against a mutator's rebuild like every other caller.
			if rebuildErr := s.triggerRebuildOffChainSet(offChainCtx); rebuildErr != nil {
				s.logger.Errorf("startup: rebuildOffChainSet: %v", rebuildErr)
			} else {
				s.lastSuccessfulRebuild.Store(time.Now().Unix())
			}
		}
	})

	if useInMemory {
		// Start periodic background refresh of the off-chain set as a safety net.
		// This catches any missed rebuilds (e.g. due to transient DB errors during
		// event-driven rebuilds) without requiring a process restart.
		refreshInterval := offChainRefreshInterval
		s.background.Go(func() { s.backgroundRefreshLoop(refreshInterval) })
	}

	// Always run the reservation sweep, which reclaims an old reservation beside a stored block: the
	// table is written regardless of useInMemoryChainCheck, so its sweep must run regardless too.
	sweepInterval := reservationSweepInterval
	s.background.Go(func() { s.reservationSweepLoop(sweepInterval) })

	// Every node reads on_main_chain, so the repair of a failed write to it runs on
	// every node too. Started last so the error returns above leak nothing.
	s.background.Go(s.onMainChainRepairLoop)

	return s, nil
}

func (s *SQL) Health(ctx context.Context, checkLiveness bool) (int, string, error) {
	// Check if the database connection is alive
	err := s.db.PingContext(ctx)
	if err != nil {
		return http.StatusFailedDependency, "Database connection error", err
	}

	return http.StatusOK, "OK", nil
}

func (s *SQL) GetDB() *usql.DB {
	return s.db
}

func (s *SQL) GetDBEngine() util.SQLEngine {
	return s.engine
}

// Close stops the goroutines New started and waits for them before it closes the database, so none
// logs or queries after Close returns. A deadline on ctx bounds the wait: past it Close closes the
// database with them still running. A cancel without a deadline does not end the wait, because a
// caller's cleanup often runs on a context it has already cancelled.
func (s *SQL) Close(ctx context.Context) error {
	// Signal the background refresh goroutine to stop.
	if s.backgroundDone != nil {
		select {
		case <-s.backgroundDone:
			// Already closed
		default:
			close(s.backgroundDone)
		}
	}
	// The goroutines New started stop on backgroundDone; one left running would log through a
	// logger whose owner is gone, or query the database closed below.
	if !s.waitForBackground(ctx) {
		s.logger.Warnf("[blockchain store] closing the database at the close deadline with background goroutines still running")
	}
	s.responseCache.Stop()
	if s.chainWalkCache != nil {
		s.chainWalkCache.Stop()
	}
	if s.blockIDReservations != nil {
		s.blockIDReservations.Stop()
	}
	return s.db.Close()
}

// WaitForMainChainRebuild waits until no on_main_chain rebuild runs, the one New starts included, or
// ctx ends. A caller that writes right after New, such as a test on a SQLite file, uses it so its
// write does not meet the rebuild's write lock.
func (s *SQL) WaitForMainChainRebuild(ctx context.Context) error {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for s.mainChainRebuilding.Load() > 0 {
		select {
		case <-ctx.Done():
			return errors.NewStorageError("wait for the on_main_chain rebuild", ctx.Err())
		case <-ticker.C:
		}
	}

	return nil
}

// waitForBackground waits for the goroutines New started, until ctx's deadline if it has one. It
// reports whether they all finished.
func (s *SQL) waitForBackground(ctx context.Context) bool {
	deadline, ok := ctx.Deadline()
	if !ok {
		s.background.Wait()

		return true
	}

	done := make(chan struct{})

	go func() {
		s.background.Wait()
		close(done)
	}()

	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()

	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

// Advisory lock IDs for schema creation serialization across pods.
// These must be unique per schema-creation context and stable across releases.
const blockchainSchemaLockID int64 = 7_265_726_101 // "tera" + "bc" in ASCII-ish

// createHeightIndexSQL creates the blocks height index, for the Postgres schema, the SQLite schema
// and CreateHeightIndex alike.
const createHeightIndexSQL = `CREATE INDEX IF NOT EXISTS idx_height ON blocks (height);`

// heightIndexTimeout bounds CreateHeightIndex, its waits for the schema lock and for transactions
// writing blocks included. A var so a test can shorten it.
var heightIndexTimeout = 10 * time.Minute

// CreateHeightIndex creates the blocks height index idx_height on Postgres, under the advisory lock
// the schema setup takes, and does nothing on SQLite, which creates it when the store opens. A store
// opened with seeder=true skips the Postgres indexes, and every lane map row insert reads the
// highest height of blocks (markLateRows), a full read of the table without this one. It creates
// no other index, and a second call changes nothing. It gives up after heightIndexTimeout, since
// every other opening of the store waits on the lock it holds.
func CreateHeightIndex(ctx context.Context, db *usql.DB, engine util.SQLEngine) error {
	if engine != util.Postgres {
		return nil
	}

	if db == nil {
		return errors.NewStorageError("could not create idx_height index: the blockchain store has no database handle")
	}

	ctx, cancel := context.WithTimeout(ctx, heightIndexTimeout)
	defer cancel()

	return usql.WithAdvisoryLock(ctx, db, blockchainSchemaLockID, func() error {
		if _, err := db.ExecContext(ctx, createHeightIndexSQL); err != nil {
			return errors.NewStorageError(errCouldNotCreateHeightIndex, err)
		}

		return nil
	})
}

func createPostgresSchema(logger ulogger.Logger, db *usql.DB, withIndexes bool) error {
	logger.Infof("[blockchain schema] acquiring advisory lock (id=%d) and checking schema", blockchainSchemaLockID)
	return usql.WithAdvisoryLock(context.Background(), db, blockchainSchemaLockID, func() error {
		// Fast path: if the schema is already current, skip the DDL sequence
		// entirely. All DDL statements below ultimately take at least a SHARE
		// lock on blocks (CREATE INDEX IF NOT EXISTS still does so briefly on
		// some postgres versions, and CREATE TABLE IF NOT EXISTS touches the
		// type catalog). When a concurrent pod has spawned its async
		// on_main_chain rebuild — which holds ROW EXCLUSIVE on blocks for the
		// duration of the walk — any SHARE request queues, and postgres fair
		// queueing then parks subsequent AccessShare (SELECT) callers behind
		// it. That cascade is what blocks readers during otherwise idle
		// startup.
		//
		// Probing the schema via system catalogs (information_schema and
		// pg_class) only takes AccessShare on catalog tables, never on
		// blocks, so it cannot be blocked by the rebuild UPDATE. If
		// everything we expect is already in place we return early and no
		// blocks-table lock is ever requested.
		// The lane tables are created here rather than listed in the probe, so a
		// database from before them does not fall through to the full DDL.
		if err := createPostgresLaneTables(db); err != nil {
			return err
		}

		setLaneMapHoleDataStorage(logger, db)

		current, err := isBlockchainSchemaCurrent(db, withIndexes)
		if err != nil {
			logger.Warnf("[blockchain schema] current-schema probe failed, will run full DDL: %v", err)
		} else if current {
			logger.Infof("[blockchain schema] current (withIndexes=%v), skipping DDL", withIndexes)
			return nil
		} else {
			logger.Infof("[blockchain schema] not current (withIndexes=%v), running DDL sequence", withIndexes)
		}
		if err := createPostgresSchemaUnlocked(db, withIndexes); err != nil {
			return err
		}
		logger.Infof("[blockchain schema] DDL sequence complete")
		return nil
	})
}

// blockchainSchemaExpectedTables lists tables the DDL guarantees, so the
// fast-path probe notices a database that predates one of them. A new table
// goes here, or is created before the probe as the lane tables are.
var blockchainSchemaExpectedTables = []string{
	"blocks",
	"block_id_reservations",
}

// blockchainSchemaExpectedColumns is the list of columns createPostgresSchemaUnlocked
// guarantees exist on the blocks table after a successful run. Kept in sync with
// the CREATE TABLE / ADD COLUMN statements below.
var blockchainSchemaExpectedColumns = []string{
	"processed_at",
	"persisted_at",
	"median_time_past",
	"coinbase_bump",
	"on_main_chain",
	"mined_set_gen",
}

// blockchainSchemaExpectedIndexes is the list of indexes on blocks that the
// withIndexes branch guarantees. Kept in sync with the CREATE INDEX statements
// below. ux_blocks_hash is always created, so it lives in the base set.
var (
	blockchainSchemaExpectedBaseIndexes = []string{
		"ux_blocks_hash",
	}
	blockchainSchemaExpectedFullIndexes = []string{
		"idx_chain_work_id_v2",
		"idx_chain_work_id_valid",
		"idx_subtrees_mined_height",
		"idx_subtrees_set_height",
		"idx_not_persisted_height",
		"idx_height",
		"idx_parent_id",
		"idx_invalid_height",
		"idx_on_main_chain_height",
		"idx_off_main_chain",
	}

	// blockchainSchemaRetiredIndexes are indexes the schema setup drops, on
	// Postgres (withIndexes) and SQLite alike. While one still exists the
	// Postgres schema is not current, so the DDL sequence runs once on an
	// existing database and dropRetiredIndexes removes it. Each entry carries
	// its own constant DROP statement, so no SQL is built from a string.
	blockchainSchemaRetiredIndexes = []retiredIndex{
		// idx_inserted_at served only GetBlocksByTime, which has been removed
		{name: "idx_inserted_at", dropSQL: `DROP INDEX IF EXISTS idx_inserted_at;`},
		// idx_chain_work_peer_id and idx_chain_work_valid ordered equal-work blocks by peer_id,
		// which the best-tip order no longer uses; idx_chain_work_id_v2 and
		// idx_chain_work_id_valid, ordered by id, replace them
		{name: "idx_chain_work_peer_id", dropSQL: `DROP INDEX IF EXISTS idx_chain_work_peer_id;`},
		{name: "idx_chain_work_valid", dropSQL: `DROP INDEX IF EXISTS idx_chain_work_valid;`},
		// idx_chain_work_id is the name an older binary drops on every start, so the full index
		// takes a fresh name, idx_chain_work_id_v2, that a rollback leaves alone
		{name: "idx_chain_work_id", dropSQL: `DROP INDEX IF EXISTS idx_chain_work_id;`},
	}
)

// retiredIndex is an index an older schema created and the current one drops.
type retiredIndex struct {
	name    string
	dropSQL string
}

// retiredIndexPresent reports whether any index in blockchainSchemaRetiredIndexes
// still exists. It queries pg_class, so it is Postgres only.
func retiredIndexPresent(db *usql.DB) (bool, error) {
	for _, idx := range blockchainSchemaRetiredIndexes {
		var exists bool
		if err := db.QueryRow(
			`SELECT EXISTS (SELECT 1 FROM pg_class WHERE relname = $1 AND relkind = 'i')`,
			idx.name,
		).Scan(&exists); err != nil {
			return false, err
		}
		if exists {
			return true, nil
		}
	}

	return false, nil
}

// dropRetiredIndexes drops every index in blockchainSchemaRetiredIndexes. On
// failure it closes db, as the rest of the schema setup does, and returns a
// storage error naming the index.
func dropRetiredIndexes(db *usql.DB) error {
	for _, idx := range blockchainSchemaRetiredIndexes {
		if _, err := db.Exec(idx.dropSQL); err != nil {
			_ = db.Close()
			return errors.NewStorageError("could not drop %s index", idx.name, err)
		}
	}

	return nil
}

// createChainWorkIndexes builds the indexes the best-tip order reads, on Postgres and SQLite
// alike, and then drops the retired indexes they replace. The drop comes after the creates, so a
// node still running the old binary against this database is never left without a chain work
// index. On failure it closes db, as the rest of the schema setup does.
func createChainWorkIndexes(db *usql.DB) error {
	// Primary index for best block queries without invalid filter.
	// Used by: GetBlockStats, recursive CTEs that don't filter by invalid.
	if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS idx_chain_work_id_v2 ON blocks (chain_work DESC, id ASC);`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create idx_chain_work_id_v2 index", err)
	}

	// Partial index for valid blocks, the most common query pattern (GetBestBlockHeader, etc.):
	// the primary index for finding the best valid block.
	if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS idx_chain_work_id_valid ON blocks (chain_work DESC, id ASC) WHERE invalid = false;`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create idx_chain_work_id_valid index", err)
	}

	return dropRetiredIndexes(db)
}

// isBlockchainSchemaCurrent returns true when the blocks table exists with all
// expected columns and indexes in place. Uses only system-catalog reads
// (AccessShare on pg_class / information_schema) so it never contends with
// writes on blocks. Callers that see true can skip the DDL sequence.
//
// Returns (false, nil) if anything is missing. Returns (false, err) only for
// transport errors — a missing column / table / index is not an error.
func isBlockchainSchemaCurrent(db *usql.DB, withIndexes bool) (bool, error) {
	// Every table in blockchainSchemaExpectedTables (blocks and
	// block_id_reservations) must be present. A deployment that predates one of them
	// must re-run the DDL (CREATE TABLE IF NOT EXISTS) to gain it, so a missing
	// table means "not current".
	for _, table := range blockchainSchemaExpectedTables {
		var exists bool
		if err := db.QueryRow(
			`SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_name = $1)`,
			table,
		).Scan(&exists); err != nil {
			return false, err
		}
		if !exists {
			return false, nil
		}
	}

	// peer_id must exist and already be TEXT — otherwise we still need the
	// ALTER COLUMN. Use EXISTS so a missing column returns (false, nil)
	// rather than sql.ErrNoRows from QueryRow.Scan.
	var peerIDIsText bool
	if err := db.QueryRow(
		`SELECT EXISTS (
			SELECT 1 FROM information_schema.columns
			WHERE table_name = 'blocks' AND column_name = 'peer_id' AND data_type = 'text'
		)`,
	).Scan(&peerIDIsText); err != nil {
		return false, err
	}
	if !peerIDIsText {
		return false, nil
	}

	// All expected columns present?
	for _, col := range blockchainSchemaExpectedColumns {
		var exists bool
		if err := db.QueryRow(
			`SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name = 'blocks' AND column_name = $1)`,
			col,
		).Scan(&exists); err != nil {
			return false, err
		}
		if !exists {
			return false, nil
		}
	}

	// All expected indexes present?
	expected := blockchainSchemaExpectedBaseIndexes
	if withIndexes {
		expected = append(expected, blockchainSchemaExpectedFullIndexes...)
	}
	for _, idx := range expected {
		var exists bool
		if err := db.QueryRow(
			`SELECT EXISTS (SELECT 1 FROM pg_class WHERE relname = $1 AND relkind = 'i')`,
			idx,
		).Scan(&exists); err != nil {
			return false, err
		}
		if !exists {
			return false, nil
		}
	}

	// Any retired index still present?
	if withIndexes {
		if present, err := retiredIndexPresent(db); err != nil || present {
			return false, err
		}
	}

	return true, nil
}

func createPostgresSchemaUnlocked(db *usql.DB, withIndexes bool) error {
	if _, err := db.Exec(`
      CREATE TABLE IF NOT EXISTS state (
	    key            VARCHAR(32) PRIMARY KEY
	    ,data          BYTEA NOT NULL
        ,inserted_at   TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
        ,updated_at    TIMESTAMPTZ NULL
	  );
	`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create state table", err)
	}

	if _, err := db.Exec(`
      CREATE TABLE IF NOT EXISTS blocks (
	    id              BIGSERIAL PRIMARY KEY
		,parent_id	    BIGSERIAL REFERENCES blocks(id)
        ,version        INTEGER NOT NULL
	    ,hash           BYTEA NOT NULL
	    ,previous_hash  BYTEA NOT NULL
	    ,merkle_root    BYTEA NOT NULL
        ,block_time     BIGINT NOT NULL
        ,n_bits         BYTEA NOT NULL
        ,nonce          BIGINT NOT NULL
	    ,height         BIGINT NOT NULL
        ,chain_work     BYTEA NOT NULL
		,tx_count       BIGINT NOT NULL
		,size_in_bytes  BIGINT NOT NULL
		,subtree_count  BIGINT NOT NULL
        ,subtrees       BYTEA NOT NULL
        ,coinbase_tx    BYTEA NOT NULL
		,invalid	    BOOLEAN NOT NULL DEFAULT FALSE
        ,mined_set 	    BOOLEAN NOT NULL DEFAULT FALSE
        ,subtrees_set   BOOLEAN NOT NULL DEFAULT FALSE
    	,peer_id	    TEXT NOT NULL
    	,inserted_at    TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
		,processed_at   TIMESTAMPTZ NULL
		,persisted_at   TIMESTAMPTZ NULL
		,median_time_past BIGINT NOT NULL DEFAULT 0
		,coinbase_bump  BYTEA NULL
		,on_main_chain  BOOLEAN NOT NULL DEFAULT FALSE
		,mined_set_gen  BIGINT NOT NULL DEFAULT 0
	  );
	`); err != nil {
		_ = db.Close()
		return errors.NewStorageError(errCouldNotCreateBlocksTable, err)
	}

	// block_id_reservations durably backs the in-memory AssignBlockID cache so a
	// reservation survives the cache TTL, a restart, and a second instance. No FK
	// to blocks: a reservation exists BEFORE the block row does. Cleared on commit
	// (StoreBlock); reservationSweepLoop reclaims an old row only once its block is stored.
	if _, err := db.Exec(`
      CREATE TABLE IF NOT EXISTS block_id_reservations (
        hash         BYTEA   NOT NULL PRIMARY KEY
        ,block_id    BIGINT  NOT NULL
        ,reserved_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
      );
	`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create block_id_reservations table", err)
	}

	// change the blocks table peer_id column to TEXT, if it is not already
	_, _ = db.Exec(`ALTER TABLE blocks ALTER COLUMN peer_id TYPE TEXT;`)

	// add the processed_at column to the blocks table if it does not exist
	err := db.QueryRow("SELECT column_name FROM information_schema.columns WHERE table_name='blocks' AND column_name='processed_at'").Scan(new(string))
	if err != nil {
		if err == sql.ErrNoRows {
			_, err := db.Exec(`ALTER TABLE blocks ADD COLUMN processed_at TIMESTAMPTZ NULL;`)
			if err != nil {
				_ = db.Close()
				return errors.NewStorageError("could not add processed_at column to blocks table", err)
			}
		} else {
			return errors.NewStorageError("could not check for processed_at column in blocks table", err)
		}
	}

	// add the persisted_at column to the blocks table if it does not exist
	err = db.QueryRow("SELECT column_name FROM information_schema.columns WHERE table_name='blocks' AND column_name='persisted_at'").Scan(new(string))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			_, err := db.Exec(`ALTER TABLE blocks ADD COLUMN persisted_at TIMESTAMPTZ NULL;`)
			if err != nil {
				_ = db.Close()
				return errors.NewStorageError("could not add persisted_at column to blocks table", err)
			}
		} else {
			return errors.NewStorageError("could not check for persisted_at column in blocks table", err)
		}
	}

	// add the median_time_past column to the blocks table if it does not exist
	err = db.QueryRow("SELECT column_name FROM information_schema.columns WHERE table_name='blocks' AND column_name='median_time_past'").Scan(new(string))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			_, err := db.Exec(`ALTER TABLE blocks ADD COLUMN median_time_past BIGINT NOT NULL DEFAULT 0;`)
			if err != nil {
				_ = db.Close()
				return errors.NewStorageError("could not add median_time_past column to blocks table", err)
			}
		} else {
			return errors.NewStorageError("could not check for median_time_past column in blocks table", err)
		}
	}

	// add the coinbase_bump column to the blocks table if it does not exist
	err = db.QueryRow("SELECT column_name FROM information_schema.columns WHERE table_name='blocks' AND column_name='coinbase_bump'").Scan(new(string))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			_, err := db.Exec(`ALTER TABLE blocks ADD COLUMN coinbase_bump BYTEA NULL;`)
			if err != nil {
				_ = db.Close()
				return errors.NewStorageError("could not add coinbase_bump column to blocks table", err)
			}
		} else {
			_ = db.Close()
			return errors.NewStorageError("could not check for coinbase_bump column in blocks table", err)
		}
	}

	// add the on_main_chain column to the blocks table if it does not exist
	err = db.QueryRow("SELECT column_name FROM information_schema.columns WHERE table_name='blocks' AND column_name='on_main_chain'").Scan(new(string))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			_, err := db.Exec(`ALTER TABLE blocks ADD COLUMN on_main_chain BOOLEAN NOT NULL DEFAULT FALSE;`)
			if err != nil {
				_ = db.Close()
				return errors.NewStorageError("could not add on_main_chain column to blocks table", err)
			}
		} else {
			_ = db.Close()
			return errors.NewStorageError("could not check for on_main_chain column in blocks table", err)
		}
	}

	// add the mined_set_gen column to the blocks table if it does not exist. Every write that
	// clears mined_set bumps it, so SetBlockMinedSet can refuse a tagging run that started
	// before the clear (see SetBlockMinedSet.go).
	if err := addMinedSetGenColumn(db, "SELECT column_name FROM information_schema.columns WHERE table_name='blocks' AND column_name='mined_set_gen'"); err != nil {
		return err
	}

	if _, err := db.Exec(`CREATE UNIQUE INDEX IF NOT EXISTS ux_blocks_hash ON blocks (hash);`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create ux_blocks_hash index", err)
	}

	if withIndexes {
		// Drop legacy indexes that have been superseded or consolidated
		if _, err := db.Exec(`DROP INDEX IF EXISTS pux_blocks_height;`); err != nil {
			_ = db.Close()
			return errors.NewStorageError("could not drop pux_blocks_height index", err)
		}
		// idx_mined_set is superseded by idx_subtrees_mined_height
		if _, err := db.Exec(`DROP INDEX IF EXISTS idx_mined_set;`); err != nil {
			_ = db.Close()
			return errors.NewStorageError("could not drop idx_mined_set index", err)
		}
		// idx_subtrees_set is superseded by idx_subtrees_set_height
		if _, err := db.Exec(`DROP INDEX IF EXISTS idx_subtrees_set;`); err != nil {
			_ = db.Close()
			return errors.NewStorageError("could not drop idx_subtrees_set index", err)
		}
		// idx_persisted_at is superseded by idx_not_persisted_height
		if _, err := db.Exec(`DROP INDEX IF EXISTS idx_persisted_at;`); err != nil {
			_ = db.Close()
			return errors.NewStorageError("could not drop idx_persisted_at index", err)
		}

		if err := createChainWorkIndexes(db); err != nil {
			return err
		}

		// === BLOCK STATUS INDEXES ===
		// Composite partial index for GetBlocksMinedNotSet query:
		// WHERE subtrees_set = true AND mined_set = false ORDER BY height ASC
		if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS idx_subtrees_mined_height ON blocks (height ASC) WHERE subtrees_set = true AND mined_set = false;`); err != nil {
			_ = db.Close()
			return errors.NewStorageError("could not create idx_subtrees_mined_height index", err)
		}

		// Composite partial index for GetBlocksSubtreesNotSet query:
		// WHERE subtrees_set = false ORDER BY height ASC
		if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS idx_subtrees_set_height ON blocks (height ASC) WHERE subtrees_set = false;`); err != nil {
			_ = db.Close()
			return errors.NewStorageError("could not create idx_subtrees_set_height index", err)
		}

		// Partial index for GetBlocksNotPersisted query:
		// WHERE persisted_at IS NULL AND invalid = false ORDER BY height ASC
		if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS idx_not_persisted_height ON blocks (height ASC) WHERE persisted_at IS NULL AND invalid = false;`); err != nil {
			_ = db.Close()
			return errors.NewStorageError("could not create idx_not_persisted_height index", err)
		}

		// === NAVIGATION INDEXES ===
		// Index for height-based lookups and range queries
		if _, err := db.Exec(createHeightIndexSQL); err != nil {
			_ = db.Close()
			return errors.NewStorageError(errCouldNotCreateHeightIndex, err)
		}

		// Index for parent lookups (GetChainTips LEFT JOIN, recursive CTEs)
		if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS idx_parent_id ON blocks (parent_id);`); err != nil {
			_ = db.Close()
			return errors.NewStorageError("could not create idx_parent_id index", err)
		}

		// === INVALID BLOCKS INDEX ===
		// Partial index for GetLastNInvalidBlocks query:
		// WHERE invalid = true ORDER BY height DESC
		// Invalid blocks are rare, so a partial index is very efficient
		if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS idx_invalid_height ON blocks (height DESC) WHERE invalid = true;`); err != nil {
			_ = db.Close()
			return errors.NewStorageError("could not create idx_invalid_height index", err)
		}

		// === MAIN CHAIN INDEX ===
		// Partial index for fast main-chain height lookups (replaces recursive CTEs).
		// Scoped to on_main_chain = true blocks; on mainnet where forks are rare this
		// covers nearly all blocks, but still provides fast B-tree height lookups
		// without including fork/orphan blocks.
		if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS idx_on_main_chain_height ON blocks (height ASC) WHERE on_main_chain = true;`); err != nil {
			_ = db.Close()
			return errors.NewStorageError("could not create idx_on_main_chain_height index", err)
		}

		// === OFF-CHAIN INDEX ===
		// Partial index for the off-chain (fork/orphan) block lookup that rebuildOffChainSet's
		// fast path runs: "SELECT id FROM blocks WHERE on_main_chain = false". Without an index
		// for the false case (the existing idx_on_main_chain_height only covers true), that query
		// is a full sequential scan of the entire blocks table. On a large, disk-bound node this
		// is expensive and recurs on every fork/invalidation plus the periodic refresh — observed
		// on testnet at ~627k blocks as a 634 MB seq scan that returns 0 rows and competes with
		// block-validation reads. Scoping the index to on_main_chain = false keeps it tiny: it
		// holds only the off-chain blocks (typically a few hundred across all of mainnet history,
		// often zero), never the ~99% of rows that are on the main chain.
		if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS idx_off_main_chain ON blocks (id) WHERE on_main_chain = false;`); err != nil {
			_ = db.Close()
			return errors.NewStorageError("could not create idx_off_main_chain index", err)
		}
	}

	if _, err := db.Exec(`
		CREATE OR REPLACE FUNCTION reverse_bytes_iter(bytes bytea, length int, midpoint int, index int)
		RETURNS bytea AS
		$$
		  SELECT CASE WHEN index >= midpoint THEN bytes ELSE
			reverse_bytes_iter(
			  set_byte(
				set_byte(bytes, index, get_byte(bytes, length-index)),
				length-index, get_byte(bytes, index)
			  ),
			  length, midpoint, index + 1
			)
		  END;
		$$ LANGUAGE SQL IMMUTABLE;
   `); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create block_transactions_map table", err)
	}

	if _, err := db.Exec(`
		CREATE OR REPLACE FUNCTION reverse_bytes(bytes bytea) RETURNS bytea AS
		'SELECT reverse_bytes_iter(bytes, octet_length(bytes)-1, octet_length(bytes)/2, 0)'
		LANGUAGE SQL IMMUTABLE;
	`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create block_transactions_map table", err)
	}

	if _, err := db.Exec(`
		CREATE TABLE IF NOT EXISTS scheduled_blob_deletions (
			id                BIGSERIAL PRIMARY KEY,
			blob_key          BYTEA NOT NULL,
			file_type         VARCHAR(32) NOT NULL,
			store_type        SMALLINT NOT NULL,
			delete_at_height  BIGINT NOT NULL,
			retry_count       INT DEFAULT 0,
			last_retry_at     TIMESTAMPTZ
		);
	`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create scheduled_blob_deletions table", err)
	}

	if _, err := db.Exec(`CREATE UNIQUE INDEX IF NOT EXISTS ux_scheduled_blob_deletions_blob ON scheduled_blob_deletions(blob_key, file_type, store_type);`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create ux_scheduled_blob_deletions_blob index", err)
	}

	if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS idx_scheduled_blob_deletions_height ON scheduled_blob_deletions(delete_at_height ASC, id ASC);`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create idx_scheduled_blob_deletions_height index", err)
	}

	if err := createPostgresLaneTables(db); err != nil {
		_ = db.Close()
		return err
	}

	return nil
}

// createPostgresLaneTables creates the lane tables: lane_handout, lane_lease and lane_close, the
// map, floor, gap and conversion tables of lane_map.go, and the lease columns on a lane_handout from before the lease. It touches no other table, so
// createPostgresSchema runs it ahead of the fast-path probe: a database from before the lane tables
// gains them without taking the full DDL path, whose peer_id ALTER takes ACCESS EXCLUSIVE on blocks.
//
// It reads the catalog first and issues no DDL when everything is there, because CREATE TABLE IF
// NOT EXISTS checks the CREATE privilege on the schema before it checks for the table: a node role
// without that privilege would otherwise fail every start, where a current schema on main runs no
// DDL at all.
func createPostgresLaneTables(db *usql.DB) error {
	tables := []struct{ name, ddl string }{
		{"lane_handout", `
			CREATE TABLE IF NOT EXISTS lane_handout (
				lane               SMALLINT    NOT NULL,
				first              BIGINT      NOT NULL,
				last               BIGINT      NOT NULL,
				holder             TEXT        NOT NULL,
				height             BIGINT      NOT NULL,
				handed_at          TIMESTAMPTZ NOT NULL,
				lease_id           UUID,
				settles_first      BIGINT,
				settles_last_taken BIGINT,
				PRIMARY KEY (lane, first)
			);`},
		{"lane_lease", `
			CREATE TABLE IF NOT EXISTS lane_lease (
				lane       SMALLINT    PRIMARY KEY,
				lease_id   UUID        NOT NULL,
				holder     TEXT        NOT NULL,
				opened_at  TIMESTAMPTZ NOT NULL,
				renewed_at TIMESTAMPTZ NOT NULL,
				closed_at  TIMESTAMPTZ
			);`},
		{"lane_close", `
			CREATE TABLE IF NOT EXISTS lane_close (
				lease_id           UUID        PRIMARY KEY,
				lane               SMALLINT    NOT NULL,
				kind               TEXT        NOT NULL,
				last               BIGINT      NOT NULL,
				settles_first      BIGINT,
				settles_last_taken BIGINT,
				closed_at          TIMESTAMPTZ NOT NULL
			);`},
	}

	// The map, floor, gap and conversion tables, and the map and floor indexes, go behind the same check.
	tables = append(tables, laneMapPostgresTables...)

	for _, table := range tables {
		var exists bool
		if err := db.QueryRow(`SELECT to_regclass($1) IS NOT NULL`, table.name).Scan(&exists); err != nil {
			return errors.NewStorageError("could not check for the %s table", table.name, err)
		}

		if exists {
			continue
		}

		if _, err := db.Exec(table.ddl); err != nil {
			return errors.NewStorageError("could not create %s", table.name, err)
		}
	}

	// A lane_handout from before the lease lacks the lease columns. Its rows keep NULLs. Only a
	// database written by an earlier build of the lane change has such a table, so this ALTER runs
	// at most once per database, and the catalog check above skips it on every later start. It sets
	// no lock_timeout: it waits for that build's hand-out transactions, which are short.
	for _, column := range laneHandoutLeaseColumns {
		var exists bool
		if err := db.QueryRow(
			`SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'lane_handout' AND column_name = $1)`,
			column.name,
		).Scan(&exists); err != nil {
			return errors.NewStorageError("could not check for lane_handout.%s", column.name, err)
		}

		if exists {
			continue
		}

		if _, err := db.Exec(`ALTER TABLE lane_handout ADD COLUMN IF NOT EXISTS ` + column.name + ` ` + column.postgresType); err != nil {
			return errors.NewStorageError("could not add lane_handout.%s", column.name, err)
		}
	}

	return nil
}

// laneMapStorageLockTimeout bounds how long startup waits for the lock that setting
// lane_map.hole_data's storage needs, so a session holding lane_map cannot stall startup while it
// holds the blockchain schema lock.
const laneMapStorageLockTimeout = 2 * time.Second

// laneMapStorageLockTimeoutSQL sets laneMapStorageLockTimeout for the ALTER's transaction. It is a
// literal so the statement is never built at run time; a test keeps the two in step.
const laneMapStorageLockTimeoutSQL = `SET LOCAL lock_timeout = '2000ms'`

// setLaneMapHoleDataStorage asks Postgres to store lane_map.hole_data out of line without trying
// to compress it, once a row is large enough to be moved out of line at all. Hole data is a Roaring
// bitmap, already compact, so the default compression attempt costs CPU at commit for little or no
// saving. Small hole data stays inline whatever the setting, and changing it rewrites no stored
// value: it applies to later writes.
//
// It is a performance setting only, so it never stops startup. A current schema runs no DDL: the
// catalog check comes first. Otherwise the ALTER waits at most laneMapStorageLockTimeout for its
// lock, and a timeout, or a role that does not own lane_map, is logged as a warning and the store
// starts with the default storage; the table's owner can run the ALTER by hand.
func setLaneMapHoleDataStorage(logger ulogger.Logger, db *usql.DB) {
	var storage string
	if err := db.QueryRow(
		`SELECT a.attstorage::text FROM pg_attribute a WHERE a.attrelid = 'lane_map'::regclass AND a.attname = 'hole_data' AND NOT a.attisdropped`,
	).Scan(&storage); err != nil {
		logger.Warnf("[blockchain schema] could not read lane_map.hole_data storage, leaving it as it is: %v", err)
		return
	}

	if storage == "e" {
		return
	}

	err := func() error {
		tx, err := db.BeginTx(context.Background(), nil)
		if err != nil {
			return err
		}

		defer func() { _ = tx.Rollback() }()

		if _, err = tx.Exec(laneMapStorageLockTimeoutSQL); err != nil {
			return err
		}

		if _, err = tx.Exec(`ALTER TABLE lane_map ALTER COLUMN hole_data SET STORAGE EXTERNAL`); err != nil {
			return err
		}

		return tx.Commit()
	}()
	if err != nil {
		logger.Warnf("[blockchain schema] lane_map.hole_data keeps its default storage; the table owner can run ALTER TABLE lane_map ALTER COLUMN hole_data SET STORAGE EXTERNAL: %v", err)
	}
}

// addMinedSetGenColumn adds the mined_set_gen column to blocks when probeQuery, which must
// select one row naming the column if it exists, finds nothing. It closes db on failure, as
// the schema builders that call it do on every other error.
func addMinedSetGenColumn(db *usql.DB, probeQuery string) error {
	err := db.QueryRow(probeQuery).Scan(new(string))
	if err == nil {
		return nil
	}

	if !errors.Is(err, sql.ErrNoRows) {
		_ = db.Close()
		return errors.NewStorageError("could not check for mined_set_gen column in blocks table", err)
	}

	if _, err = db.Exec(`ALTER TABLE blocks ADD COLUMN mined_set_gen BIGINT NOT NULL DEFAULT 0;`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not add mined_set_gen column to blocks table", err)
	}

	return nil
}

// laneHandoutLeaseColumns are the columns the lease added to lane_handout.
var laneHandoutLeaseColumns = []struct{ name, postgresType, sqliteType string }{
	{"lease_id", "UUID", "BLOB"},
	{"settles_first", "BIGINT", "INTEGER"},
	{"settles_last_taken", "BIGINT", "INTEGER"},
}

func createSqliteSchema(db *usql.DB) error {
	if _, err := db.Exec(`
		CREATE TABLE IF NOT EXISTS state (
		 key            VARCHAR(32) PRIMARY KEY
	    ,data           BLOB NOT NULL
        ,inserted_at    TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        ,updated_at     TEXT NULL
	  );
	`); err != nil {
		_ = db.Close()
		return errors.NewStorageError(errCouldNotCreateBlocksTable, err)
	}

	if _, err := db.Exec(`
		CREATE TABLE IF NOT EXISTS blocks (
		 id           INTEGER PRIMARY KEY AUTOINCREMENT
		,parent_id	  INTEGER REFERENCES blocks(id)
        ,version        INTEGER NOT NULL
	    ,hash           BLOB NOT NULL
	    ,previous_hash  BLOB NOT NULL
	    ,merkle_root    BLOB NOT NULL
        ,block_time		BIGINT NOT NULL
        ,n_bits         BLOB NOT NULL
        ,nonce          BIGINT NOT NULL
	    ,height         BIGINT NOT NULL
        ,chain_work     BLOB NOT NULL
		,tx_count       BIGINT NOT NULL
		,size_in_bytes  BIGINT NOT NULL
		,subtree_count  BIGINT NOT NULL
		,subtrees       BLOB NOT NULL
        ,coinbase_tx    BLOB NOT NULL
		,invalid	    BOOLEAN NOT NULL DEFAULT FALSE
	    ,mined_set 	    BOOLEAN NOT NULL DEFAULT FALSE
        ,subtrees_set   BOOLEAN NOT NULL DEFAULT FALSE
     	,peer_id	    TEXT NOT NULL
        ,inserted_at    TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
		,processed_at   TEXT NULL
		,persisted_at   TEXT NULL
		,median_time_past BIGINT NOT NULL DEFAULT 0
		,coinbase_bump  BLOB NULL
		,on_main_chain  BOOLEAN NOT NULL DEFAULT FALSE
		,mined_set_gen  BIGINT NOT NULL DEFAULT 0
	  );
	`); err != nil {
		_ = db.Close()
		return errors.NewStorageError(errCouldNotCreateBlocksTable, err)
	}

	// block_id_reservations: see the Postgres schema for rationale. Durably backs
	// the in-memory AssignBlockID reservation cache.
	if _, err := db.Exec(`
		CREATE TABLE IF NOT EXISTS block_id_reservations (
		 hash         BLOB    NOT NULL PRIMARY KEY
		,block_id     INTEGER NOT NULL
		,reserved_at  TEXT    NOT NULL DEFAULT CURRENT_TIMESTAMP
		);
	`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create block_id_reservations table", err)
	}

	// add the processed_at column to the blocks table if it does not exist
	err := db.QueryRow("SELECT name FROM pragma_table_info('blocks') WHERE name='processed_at'").Scan(new(string))
	if err != nil {
		if err == sql.ErrNoRows {
			_, err := db.Exec(`ALTER TABLE blocks ADD COLUMN processed_at TEXT NULL;`)
			if err != nil {
				_ = db.Close()
				return errors.NewStorageError("could not add processed_at column to blocks table", err)
			}
		} else {
			return errors.NewStorageError("could not check for processed_at column in blocks table", err)
		}
	}

	// add the persisted_at column to the blocks table if it does not exist
	err = db.QueryRow("SELECT name FROM pragma_table_info('blocks') WHERE name='persisted_at'").Scan(new(string))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			_, err := db.Exec(`ALTER TABLE blocks ADD COLUMN persisted_at TEXT NULL;`)
			if err != nil {
				_ = db.Close()
				return errors.NewStorageError("could not add persisted_at column to blocks table", err)
			}
		} else {
			return errors.NewStorageError("could not check for persisted_at column in blocks table", err)
		}
	}

	// add the median_time_past column to the blocks table if it does not exist
	err = db.QueryRow("SELECT name FROM pragma_table_info('blocks') WHERE name='median_time_past'").Scan(new(string))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			_, err := db.Exec(`ALTER TABLE blocks ADD COLUMN median_time_past BIGINT NOT NULL DEFAULT 0;`)
			if err != nil {
				_ = db.Close()
				return errors.NewStorageError("could not add median_time_past column to blocks table", err)
			}
		} else {
			return errors.NewStorageError("could not check for median_time_past column in blocks table", err)
		}
	}

	// add the coinbase_bump column to the blocks table if it does not exist
	err = db.QueryRow("SELECT name FROM pragma_table_info('blocks') WHERE name='coinbase_bump'").Scan(new(string))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			_, err := db.Exec(`ALTER TABLE blocks ADD COLUMN coinbase_bump BLOB NULL;`)
			if err != nil {
				_ = db.Close()
				return errors.NewStorageError("could not add coinbase_bump column to blocks table", err)
			}
		} else {
			_ = db.Close()
			return errors.NewStorageError("could not check for coinbase_bump column in blocks table", err)
		}
	}

	// add the on_main_chain column to the blocks table if it does not exist
	err = db.QueryRow("SELECT name FROM pragma_table_info('blocks') WHERE name='on_main_chain'").Scan(new(string))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			_, err := db.Exec(`ALTER TABLE blocks ADD COLUMN on_main_chain BOOLEAN NOT NULL DEFAULT FALSE;`)
			if err != nil {
				_ = db.Close()
				return errors.NewStorageError("could not add on_main_chain column to blocks table", err)
			}
		} else {
			_ = db.Close()
			return errors.NewStorageError("could not check for on_main_chain column in blocks table", err)
		}
	}

	// add the mined_set_gen column to the blocks table if it does not exist. Every write that
	// clears mined_set bumps it, so SetBlockMinedSet can refuse a tagging run that started
	// before the clear (see SetBlockMinedSet.go).
	if err := addMinedSetGenColumn(db, "SELECT name FROM pragma_table_info('blocks') WHERE name='mined_set_gen'"); err != nil {
		return err
	}

	if _, err := db.Exec(`CREATE UNIQUE INDEX IF NOT EXISTS ux_blocks_hash ON blocks (hash);`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create ux_blocks_hash index", err)
	}

	// Drop legacy indexes that have been superseded or consolidated
	if _, err := db.Exec(`DROP INDEX IF EXISTS pux_blocks_height;`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not drop pux_blocks_height index", err)
	}
	// idx_mined_set is superseded by idx_subtrees_mined_height
	if _, err := db.Exec(`DROP INDEX IF EXISTS idx_mined_set;`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not drop idx_mined_set index", err)
	}
	// idx_subtrees_set is superseded by idx_subtrees_set_height
	if _, err := db.Exec(`DROP INDEX IF EXISTS idx_subtrees_set;`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not drop idx_subtrees_set index", err)
	}
	// idx_persisted_at is superseded by idx_not_persisted_height
	if _, err := db.Exec(`DROP INDEX IF EXISTS idx_persisted_at;`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not drop idx_persisted_at index", err)
	}

	if err := createChainWorkIndexes(db); err != nil {
		return err
	}

	// === BLOCK STATUS INDEXES ===
	// Composite partial index for GetBlocksMinedNotSet query:
	// WHERE subtrees_set = true AND mined_set = false ORDER BY height ASC
	if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS idx_subtrees_mined_height ON blocks (height ASC) WHERE subtrees_set = true AND mined_set = false;`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create idx_subtrees_mined_height index", err)
	}

	// Composite partial index for GetBlocksSubtreesNotSet query:
	// WHERE subtrees_set = false ORDER BY height ASC
	if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS idx_subtrees_set_height ON blocks (height ASC) WHERE subtrees_set = false;`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create idx_subtrees_set_height index", err)
	}

	// Partial index for GetBlocksNotPersisted query:
	// WHERE persisted_at IS NULL AND invalid = false ORDER BY height ASC
	if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS idx_not_persisted_height ON blocks (height ASC) WHERE persisted_at IS NULL AND invalid = false;`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create idx_not_persisted_height index", err)
	}

	// === NAVIGATION INDEXES ===
	// Index for height-based lookups and range queries
	if _, err := db.Exec(createHeightIndexSQL); err != nil {
		_ = db.Close()
		return errors.NewStorageError(errCouldNotCreateHeightIndex, err)
	}

	// Index for parent lookups (GetChainTips LEFT JOIN, recursive CTEs)
	if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS idx_parent_id ON blocks (parent_id);`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create idx_parent_id index", err)
	}

	// === INVALID BLOCKS INDEX ===
	// Partial index for GetLastNInvalidBlocks query:
	// WHERE invalid = true ORDER BY height DESC
	// Invalid blocks are rare, so a partial index is very efficient
	if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS idx_invalid_height ON blocks (height DESC) WHERE invalid = true;`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create idx_invalid_height index", err)
	}

	// === MAIN CHAIN INDEX ===
	// Partial index for fast main-chain height lookups (replaces recursive CTEs).
	// Scoped to on_main_chain = true blocks; on mainnet where forks are rare this
	// covers nearly all blocks, but still provides fast B-tree height lookups
	// without including fork/orphan blocks.
	if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS idx_on_main_chain_height ON blocks (height ASC) WHERE on_main_chain = true;`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create idx_on_main_chain_height index", err)
	}

	// === OFF-CHAIN INDEX ===
	// Partial index for the off-chain (fork/orphan) block lookup that rebuildOffChainSet's
	// fast path runs: "SELECT id FROM blocks WHERE on_main_chain = false". Without an index
	// for the false case (the existing idx_on_main_chain_height only covers true), that query
	// is a full sequential scan of the entire blocks table. On a large, disk-bound node this
	// is expensive and recurs on every fork/invalidation plus the periodic refresh — observed
	// on testnet at ~627k blocks as a 634 MB seq scan that returns 0 rows and competes with
	// block-validation reads. Scoping the index to on_main_chain = false keeps it tiny: it
	// holds only the off-chain blocks (typically a few hundred across all of mainnet history,
	// often zero), never the ~99% of rows that are on the main chain.
	if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS idx_off_main_chain ON blocks (id) WHERE on_main_chain = false;`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create idx_off_main_chain index", err)
	}

	if _, err := db.Exec(`
		CREATE TABLE IF NOT EXISTS scheduled_blob_deletions (
			id                INTEGER PRIMARY KEY AUTOINCREMENT,
			blob_key          BLOB NOT NULL,
			file_type         VARCHAR(32) NOT NULL,
			store_type        INTEGER NOT NULL,
			delete_at_height  BIGINT NOT NULL,
			retry_count       INT DEFAULT 0,
			last_retry_at     DATETIME
		);
	`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create scheduled_blob_deletions table", err)
	}

	if _, err := db.Exec(`CREATE UNIQUE INDEX IF NOT EXISTS ux_scheduled_blob_deletions_blob ON scheduled_blob_deletions(blob_key, file_type, store_type);`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create ux_scheduled_blob_deletions_blob index", err)
	}

	if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS idx_scheduled_blob_deletions_height ON scheduled_blob_deletions(delete_at_height ASC, id ASC);`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create idx_scheduled_blob_deletions_height index", err)
	}

	if err := createSqliteLaneTables(db); err != nil {
		_ = db.Close()
		return err
	}

	return nil
}

// createSqliteLaneTables is createPostgresLaneTables for SQLite. Times are TIMESTAMP text in the
// form strftime('%Y-%m-%d %H:%M:%f') writes, so they compare as text in time order.
func createSqliteLaneTables(db *usql.DB) error {
	if _, err := db.Exec(`
		CREATE TABLE IF NOT EXISTS lane_handout (
			lane               INTEGER   NOT NULL,
			first              INTEGER   NOT NULL,
			last               INTEGER   NOT NULL,
			holder             TEXT      NOT NULL,
			height             INTEGER   NOT NULL,
			handed_at          TIMESTAMP NOT NULL,
			lease_id           BLOB,
			settles_first      INTEGER,
			settles_last_taken INTEGER,
			PRIMARY KEY (lane, first)
		);
	`); err != nil {
		return errors.NewStorageError("could not create lane_handout table", err)
	}

	for _, column := range laneHandoutLeaseColumns {
		var n int
		if err := db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('lane_handout') WHERE name = $1`, column.name).Scan(&n); err != nil {
			return errors.NewStorageError("could not check for lane_handout.%s", column.name, err)
		}

		if n > 0 {
			continue
		}

		if _, err := db.Exec(`ALTER TABLE lane_handout ADD COLUMN ` + column.name + ` ` + column.sqliteType); err != nil {
			return errors.NewStorageError("could not add lane_handout.%s", column.name, err)
		}
	}

	if _, err := db.Exec(`
		CREATE TABLE IF NOT EXISTS lane_lease (
			lane       INTEGER   PRIMARY KEY,
			lease_id   BLOB      NOT NULL,
			holder     TEXT      NOT NULL,
			opened_at  TIMESTAMP NOT NULL,
			renewed_at TIMESTAMP NOT NULL,
			closed_at  TIMESTAMP
		);
	`); err != nil {
		return errors.NewStorageError("could not create lane_lease table", err)
	}

	if _, err := db.Exec(`
		CREATE TABLE IF NOT EXISTS lane_close (
			lease_id           BLOB      PRIMARY KEY,
			lane               INTEGER   NOT NULL,
			kind               TEXT      NOT NULL,
			last               INTEGER   NOT NULL,
			settles_first      INTEGER,
			settles_last_taken INTEGER,
			closed_at          TIMESTAMP NOT NULL
		);
	`); err != nil {
		return errors.NewStorageError("could not create lane_close table", err)
	}

	if _, err := db.Exec(laneMapSqliteDDL); err != nil {
		return errors.NewStorageError("could not create the lane map tables", err)
	}

	return nil
}

func (s *SQL) insertGenesisTransaction(logger ulogger.Logger, params *chaincfg.Params) error {
	q := `
		SELECT
	     hash
		FROM blocks b
		WHERE b.height = 0
	`

	var (
		err  error
		hash []byte
	)

	if err = s.db.QueryRow(q).Scan(
		&hash,
	); err != nil {
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}

	if len(hash) == 0 {
		wireGenesisBlock := params.GenesisBlock

		genesisBlock, err := model.NewBlockFromMsgBlock(wireGenesisBlock, nil)
		if err != nil {
			return err
		}

		// turn off foreign key checks when inserting the genesis block
		if s.engine == util.Sqlite || s.engine == util.SqliteMemory {
			_, _ = s.db.Exec("PRAGMA foreign_keys = OFF")
		}
		// Postgres needs no equivalent: genesis is inserted with id=0 and
		// parent_id=0, and a self-referencing row satisfies the
		// blocks(parent_id) -> blocks(id) foreign key, so there is nothing to
		// bypass. (session_replication_role is superuser-only and the
		// teranode role is provisioned NOSUPERUSER, so setting it here would
		// always fail.)

		_, _, err = s.StoreBlock(context.Background(), genesisBlock, "", options.WithID(0), options.WithMinedSet(true), options.WithSubtreesSet(true))
		if err != nil {
			return errors.NewStorageError("failed to insert genesis block", err)
		}

		logger.Infof("genesis block inserted")

		// turn foreign key checks back on
		if s.engine == util.Sqlite || s.engine == util.SqliteMemory {
			_, _ = s.db.Exec("PRAGMA foreign_keys = ON")
		}
	} else if !bytes.Equal(hash, params.GenesisHash[:]) {
		// Check the chainParams genesis block hash is the same as the one in the database
		return errors.NewConfigurationError("genesis block hash mismatch: bytes is %x, expected %x", hash, params.GenesisHash[:])
	}

	return nil
}

// ResetResponseCache clears all entries from the response cache.
//
// This method is called when the blockchain state changes significantly, such as during
// chain reorganizations, block invalidations, or new block additions. Clearing the response
// cache ensures that subsequent queries will retrieve fresh data from the database rather
// than potentially stale cached data.
//
// In Teranode's high-throughput architecture, maintaining cache consistency is critical
// for ensuring accurate blockchain state across all components. This method provides a
// simple but effective mechanism for cache invalidation when the underlying data changes.
//
// The implementation uses the GenerationalCache's DeleteAll method to efficiently remove all
// cached entries in a single operation and increment the generation counter atomically.
//
// The generation counter increment prevents stale query results from being cached after
// invalidation. When a goroutine starts a query and captures the generation via GetWithToken,
// if the cache is reset during the query, the generation will have changed and Set() will
// skip caching the now-stale result. This solves race conditions where concurrent queries
// could overwrite fresh cache entries with stale data.
func (s *SQL) ResetResponseCache() {
	s.responseCache.DeleteAll()
}

// resetChainWalkCache clears the dedicated cache for chain-walking queries
// (GetBlockHeaderIDs, GetBlockHeaders). These queries follow parent_id links
// which are immutable, so the cache only needs clearing on reorgs where the
// "invalid" status of blocks may change, affecting which blocks are walked.
// Unlike responseCache, this is NOT cleared on StoreBlock or SetBlock* calls.
func (s *SQL) resetChainWalkCache() {
	if s.chainWalkCache != nil {
		s.chainWalkCache.DeleteAll()
	}
}

// triggerRebuildOffChainSet asks for a rebuild and is happy to share one already running.
// Concurrent callers collapse into a single read of the blocks table, which is what the
// two-minute background refresh and the startup rebuild want: a set a few seconds out of
// date costs nothing there, and the rebuild is a full-chain recursive walk whenever
// mainChainRebuilding is raised.
//
// Do NOT use this after changing on_main_chain. See triggerRebuildOffChainSetAfterWrite.
func (s *SQL) triggerRebuildOffChainSet(ctx context.Context) error {
	return s.runRebuild(ctx, s.rebuildOffChainSet)
}

// triggerRebuildOffChainSetAfterWrite gets a forked set that observed the caller's write,
// or reports failure and de-trusts the set so the route falls back to SQL. Every caller
// that has just moved a block on or off the main chain must use it.
//
// Sharing is wrong for those callers. singleflight hands a joiner the in-flight leader's
// result without running the work again, and that leader began reading before the caller's
// UPDATE committed, so the set it installs does not contain the block the caller just
// moved. CheckBlockIsInCurrentChain reads absence from that set as proof of main-chain
// membership, so an operator's freshly invalidated block would answer "on the main chain"
// until the next background refresh, up to two minutes later.
//
// The test for "did the installed set observe my write" is an epoch, not singleflight's
// `shared` flag. `shared` is c.dups > 0, which is true for the LEADER whenever anyone
// joined it, so keying off it made a mutator that had provably read after its own write
// pay a second full-chain walk, and still said nothing about whether the set was fresh.
func (s *SQL) triggerRebuildOffChainSetAfterWrite(ctx context.Context) error {
	epoch := s.chainStateEpoch.Add(1)

	return s.runRebuildObservingWrite(ctx, epoch, s.rebuildOffChainSet)
}

// runRebuild is the deduplicating half, split out so the ordering these two differ on can
// be driven deterministically in a test.
func (s *SQL) runRebuild(ctx context.Context, work func(context.Context) error) error {
	_, err, _ := s.rebuildGroup.Do(rebuildGroupKey, func() (interface{}, error) {
		return nil, work(ctx)
	})

	return err
}

// runRebuildObservingWrite runs at most two rebuilds and then tells the truth about what is
// installed. See triggerRebuildOffChainSetAfterWrite for why the epoch decides this.
//
// The retry gets its own deadline rather than the caller's. StoreBlock gives both walks one
// 30s budget, so a first walk that used most of it left the retry dead on arrival, and a
// retry that cannot run is exactly the case that must not be reported as success.
//
// On failure the set is de-trusted by clearing lastSuccessfulRebuild. Without that the
// leader's stale set stays installed AND stays trusted, because rebuildOffChainSet stamps
// lastSuccessfulRebuild itself: the caller's own error return is not enough, since the
// stamp has already happened on another goroutine. Clearing sends CheckBlockIsInCurrentChain
// to SQL until some rebuild succeeds, which the background loop retries every two minutes.
func (s *SQL) runRebuildObservingWrite(ctx context.Context, epoch uint64, work func(context.Context) error) error {
	fn := func(c context.Context) func() (interface{}, error) {
		return func() (interface{}, error) { return nil, work(c) }
	}

	_, err, _ := s.rebuildGroup.Do(rebuildGroupKey, fn(ctx))
	if err == nil && s.offChainSetEpoch.Load() >= epoch {
		return nil
	}

	// Either the rebuild errored, or we were handed a set read before our write. Detach
	// from the caller's deadline so a budget the first attempt exhausted cannot decide this.
	retryCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rebuildOffChainSetTimeout)
	defer cancel()

	_, retryErr, _ := s.rebuildGroup.Do(rebuildGroupKey, fn(retryCtx))
	if retryErr == nil && s.offChainSetEpoch.Load() >= epoch {
		return nil
	}

	s.lastSuccessfulRebuild.Store(0)

	if retryErr != nil {
		return errors.NewStorageError("off-chain set rebuild did not observe this write; set de-trusted", retryErr)
	}

	return errors.NewProcessingError("off-chain set rebuild did not observe this write; set de-trusted")
}

// installOffChainSet publishes a freshly read forked set, unless a rebuild that read LATER
// has already published one. startEpoch is the chainStateEpoch the caller read before it
// began reading.
//
// Ordering by completion is not ordering by what was read. The startup rebuild takes the
// full-chain recursive branch while the guard is held, which is seconds on a 900k-block
// chain, and a fork arriving in the middle of it produces a mutator rebuild that reads and
// publishes first. Without this check startup then writes its older snapshot over the
// newer one and stamps it as a success, and the route trusts a set missing exactly the
// block that moved. Returns whether the set was installed.
func (s *SQL) installOffChainSet(startEpoch uint64, offChain map[uint32]struct{}) bool {
	s.offChainBlockIDsMu.Lock()
	defer s.offChainBlockIDsMu.Unlock()

	if s.offChainBlockIDs != nil && startEpoch < s.offChainSetEpoch.Load() {
		return false
	}

	s.offChainBlockIDs = offChain
	s.offChainSetEpoch.Store(startEpoch)

	return true
}

// rebuildGroupKey is the single singleflight key every off-chain-set rebuild shares. One
// key is deliberate: two rebuilds reading the same table concurrently is pure waste.
const rebuildGroupKey = "rebuild"

// shutdownAwareContext returns a context that is cancelled either when the timeout
// expires or when Close() is called (s.backgroundDone is closed). Callers must call
// the returned cancel function to release resources.
//
// One goroutine is spawned per call. Callers are the startup goroutine, the
// on_main_chain repair loop once per attempt, and the off-chain refresh and
// reservation sweep loops once per tick, so calls stay few. The spawned goroutine
// ends on ctx.Done (via timeout or caller cancel) or backgroundDone close, so it
// cannot leak past Close().
func (s *SQL) shutdownAwareContext(timeout time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	go func() {
		select {
		case <-s.backgroundDone:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

// needsFullOnMainChainRebuild returns true when the on_main_chain column looks
// unpopulated relative to the canonical chain. The canonical chain has exactly
// bestHeight+1 blocks (genesis through tip), so count(on_main_chain=true) must
// equal that. Any other value indicates either a fresh migration (count << expected)
// or a corrupt state — both require a full-chain rebuild.
//
// The two SELECTs run outside a transaction. This is safe because the function
// is only invoked from the startup goroutine (see New), before blockchain
// services come up and begin calling StoreBlock / InvalidateBlock. Under the
// single-writer model assumed by the store, no concurrent mutations can race
// the two reads. A false-positive "needs rebuild" from an interleaved write
// would only cost an extra full rebuild, not corrupt state.
func (s *SQL) needsFullOnMainChainRebuild(ctx context.Context) (bool, error) {
	var bestHeight int64
	err := s.db.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(height), -1) FROM blocks WHERE invalid = false`,
	).Scan(&bestHeight)
	if err != nil {
		return false, errors.NewStorageError("needsFullOnMainChainRebuild: failed to get best height", err)
	}
	if bestHeight < 0 {
		return false, nil // empty DB
	}

	var onMainChainCount int64
	err = s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM blocks WHERE on_main_chain = true`,
	).Scan(&onMainChainCount)
	if err != nil {
		return false, errors.NewStorageError("needsFullOnMainChainRebuild: failed to count on_main_chain", err)
	}

	return onMainChainCount != bestHeight+1, nil
}

// reconcileMaxDepth is the least number of blocks below the best block reconcileOnMainChainRows
// walks. It walks further when the fork point is deeper.
func (s *SQL) reconcileMaxDepth() int64 {
	maxDepth := int64(s.chainParams.CoinbaseMaturity) * 2
	if maxDepth < 100 {
		maxDepth = 100
	}

	return maxDepth
}

// reconcileOnMainChain is reconcileOnMainChainRows without the counts, for tests that
// only need the flags reconciled.
func (s *SQL) reconcileOnMainChain(ctx context.Context, exec execQuerier) error {
	_, _, err := s.reconcileOnMainChainRows(ctx, exec)

	return err
}

// reconcileOnMainChainRows restores the invariant that on_main_chain is true on
// exactly the chain from genesis to the chain_work-best valid block. It is
// the hot-path replacement for rebuildOnMainChainFlag's window scan and is
// called from StoreBlock's reorg branch, where the walk runs down from the new
// best block to the old main chain.
//
// InvalidateBlock and RevalidateBlock are administrative operations whose
// fork point can lie arbitrarily deep below the current tip; reconciling
// them with this walk would leave incorrect flags in place below the first
// flagged block it meets. Those paths therefore use rebuildOnMainChainFlag with
// full=true, which is slower but unbounded and correct.
//
// The function takes no parameters: caller-supplied tips are unsafe under
// realistic concurrency. Reconciliation also runs as a single UPDATE
// statement rather than a SELECT-then-UPDATE pair — under PostgreSQL's
// READ COMMITTED isolation those two statements would use different
// snapshots, allowing a fast-path INSERT slipped between them to be
// included in the UPDATE's snapshot while new_path was still rooted at
// the old tip; the UPDATE would then clear the now-best descendant. By
// fusing best-block selection, lineage walk, and reconciliation into one
// statement, all three CTEs and the UPDATE share one snapshot.
//
// Failure modes the design avoids:
//
//  1. Fast-path descendant. A concurrent fast-path StoreBlock can extend the
//     actual current best with on_main_chain=true while a slow-path
//     reconciliation is in flight (e.g. between an InvalidateBlock UPDATE
//     and its deferred reconciliation). Trusting a caller's snapshot would
//     either skip — leaving the descendant flagged true above a non-flagged
//     ancestor (a "gap" in the main chain) — or apply a diff that misses
//     the gap. We instead read the actual best by chain_work inside the
//     UPDATE statement, walk its lineage in the same snapshot, and ensure
//     every ancestor in the walk is flagged true.
//  2. Stale old tip. Two slow-path callers can both read the same pre-best
//     before either acquires slowPathMu. After the first reconciliation
//     marks branch A as main, the second sees the now-stale pre-best and
//     would walk a branch that is no longer on_main_chain=true, leaving A
//     flagged forever alongside the new winner. We instead identify any
//     incorrectly-flagged blocks within the walked window directly from
//     current on_main_chain state.
//  3. Snapshot drift between SELECT and UPDATE. With a separate SELECT to
//     pick the tip followed by an UPDATE, READ COMMITTED would let a
//     fast-path INSERT slip in between: the UPDATE's snapshot would
//     include the new descendant but new_path would still be rooted at
//     the old tip, so the second OR clause would clear the new best.
//     Fusing into one statement eliminates the cross-statement window.
//
// Algorithm (single statement):
//
//  1. best_block CTE: highest chain_work valid block.
//  2. new_path CTE: walks best_block's lineage backward via parent_id at
//     least maxDepth steps, and on past that until it reaches a block that
//     is already flagged true, which is where the new chain meets the old.
//     Each step must go down in height. Past maxDepth nothing else bounds the
//     walk, so a parent_id loop would otherwise recurse forever.
//  3. UPDATE in one go:
//     a. blocks in new_path with on_main_chain=false → true
//     (covers reorgs and the fast-path-descendant gap).
//     b. blocks NOT in new_path with on_main_chain=true and height
//     within the walked window → false
//     (clears the divergent suffix of any previous chain or any stray
//     flagged sibling, regardless of whether the caller knew the right
//     "old tip").
//
// Bounds: maxDepth = max(2*CoinbaseMaturity, 100) is the least the walk
// covers, so stray flags that far below the tip are cleared even when the
// fork point is higher; the floor of 100 covers tests with very small
// CoinbaseMaturity. maxDepth is not a bound on the fork point. Catch-up
// bounds a fork's depth from the old tip, and a branch with less work per
// block can overtake the old tip only far above the fork point, so the walk
// keeps going down while the block it is on is flagged false. Below the
// first flagged block it reaches, the old and new chains are the same, and
// the flags there are left as they were. A walk that never meets a flagged
// block ends at genesis, which is a full repair of the lineage.
//
// The rows this reconcile visits are the new chain's blocks from the fork
// point up, or the top maxDepth blocks when the fork point is higher. That is
// cheap for an ordinary reorg, and a walk to genesis when no block is flagged;
// such a walk reports floor 0, which the background repair handles (see
// attemptOnMainChainRepair). It does not repair
// a flag that is wrong below the first flagged block it meets, because
// nothing tells it the chain is broken there: the count of
// on_main_chain=true against bestHeight+1 still matches when a stale flag
// at one height is replaced by a wrongly-flagged sibling at the same
// height. InvalidateBlock and RevalidateBlock are rare admin operations and
// use rebuildOnMainChainFlag(full) instead, which trusts no existing flag and
// so also repairs one that was already wrong below the fork point.
//
// The caller must hold s.mainChainRebuilding (Add(1)/Add(-1)) so concurrent
// readers take the CTE fallback during the brief commit window, and
// s.slowPathMu so concurrent slow-path writers cannot interleave their
// reconciliations.
//
// Idempotent: a no-op when on_main_chain already matches the chain_work
// best's lineage within the walked window.
//
// It reports how many rows it changed and the lowest height among them, so
// StoreBlock can tell a reorg from a fork block that left the main chain where
// it was, and can note how far down the reorg moved membership. floor is
// noRepairFloor when it changed none.
//
// exec is the pool or an open transaction; StoreBlock passes its transaction so the
// reconciliation commits or rolls back together with the INSERT. The error is the
// driver's own, unwrapped, and the caller types it.
func (s *SQL) reconcileOnMainChainRows(ctx context.Context, exec execQuerier) (changed int64, floor int64, err error) {
	maxDepth := s.reconcileMaxDepth()

	// best_block, new_path, window_floor and the UPDATE all live in one
	// statement so they share one snapshot. The EXISTS guard on best_block
	// keeps the empty-DB / all-invalid case as a no-op (without it, an
	// empty new_path would match every flagged row in the second OR clause).
	q := `
		WITH RECURSIVE
		best_block(id) AS (
			SELECT id FROM blocks WHERE invalid = false
			ORDER BY chain_work DESC, id ASC
			LIMIT 1
		),
		new_path(id, parent_id, height, depth, on_main_chain) AS (
			SELECT id, parent_id, height, 0, on_main_chain FROM blocks
			WHERE id IN (SELECT id FROM best_block)
			UNION ALL
			SELECT b.id, b.parent_id, b.height, np.depth + 1, b.on_main_chain
			FROM blocks b
			INNER JOIN new_path np ON b.id = np.parent_id
			WHERE b.id != np.id AND b.height < np.height
				AND (np.depth < $1 OR np.on_main_chain = false)
		),
		window_floor(h) AS (
			SELECT MIN(height) FROM new_path
		)
		UPDATE blocks
		SET on_main_chain = (id IN (SELECT id FROM new_path))
		WHERE EXISTS (SELECT 1 FROM best_block)
		  AND (
				(on_main_chain = false AND id IN (SELECT id FROM new_path))
				OR
				(on_main_chain = true
					AND height >= COALESCE((SELECT h FROM window_floor), 0)
					AND id NOT IN (SELECT id FROM new_path))
			  )
		RETURNING height
	`
	// The errors are returned raw: StoreBlock runs this inside RetryTx, which needs the
	// driver's concrete type to classify them, and types them once RetryTx returns.
	rows, err := exec.QueryContext(ctx, q, maxDepth)
	if err != nil {
		return 0, noRepairFloor, err
	}

	defer rows.Close()

	floor = noRepairFloor

	for rows.Next() {
		var height int64
		if err = rows.Scan(&height); err != nil {
			return 0, noRepairFloor, err
		}

		if changed == 0 || height < floor {
			floor = height
		}

		changed++
	}

	if err = rows.Err(); err != nil {
		return 0, noRepairFloor, err
	}

	return changed, floor, nil
}

// reorgForkFloor returns the lowest height at which storing newBlockID can have changed the
// best chain: one above the fork point of the best block before the store and the best
// block after it. It reads parent_id alone, never on_main_chain, so stale flags cannot
// raise it. That matters to a walk of the column running without slowPathMu: it may have
// read the rows while the old best block was best, and it rewrites every row below the
// floor this note gives with that older view, so the floor must reach the fork point
// however the flags stood. The lowest row the reconcile changed is not enough. With flags
// that already describe the branch retaking the tip, the reconcile changes only the new
// tip's row, while the best chain changed right down to the fork point.
//
// The best block before the store is the best block other than newBlockID. The caller
// holds slowPathMu and calls it in the transaction that inserted newBlockID, so no other
// slow-path write sits between the two. It returns noRepairFloor when either best block
// cannot be found, which owes a full walk.
//
// The walk steps the higher of the two blocks, or both at equal heights, until they
// meet, so it reads about twice the fork's depth in rows.
func (s *SQL) reorgForkFloor(ctx context.Context, exec execQuerier, newBlockID uint64) (int64, error) {
	q := `
		WITH RECURSIVE
		post_best(id) AS (
			SELECT id FROM blocks WHERE invalid = false
			ORDER BY chain_work DESC, peer_id ASC, id ASC
			LIMIT 1
		),
		pre_best(id) AS (
			SELECT id FROM blocks WHERE invalid = false AND id != $1
			ORDER BY chain_work DESC, peer_id ASC, id ASC
			LIMIT 1
		),
		walk(a, a_height, a_parent, b, b_height, b_parent) AS (
			SELECT pa.id, pa.height, pa.parent_id, pb.id, pb.height, pb.parent_id
			FROM blocks pa, blocks pb
			WHERE pa.id IN (SELECT id FROM post_best) AND pb.id IN (SELECT id FROM pre_best)
			UNION ALL
			SELECT na.id, na.height, na.parent_id, nb.id, nb.height, nb.parent_id
			FROM walk w
			INNER JOIN blocks na ON na.id = CASE WHEN w.a_height >= w.b_height THEN w.a_parent ELSE w.a END
			INNER JOIN blocks nb ON nb.id = CASE WHEN w.b_height >= w.a_height THEN w.b_parent ELSE w.b END
			WHERE w.a != w.b
		)
		SELECT MIN(a_height) FROM walk WHERE a = b
	`

	var forkHeight sql.NullInt64
	if err := exec.QueryRowContext(ctx, q, newBlockID).Scan(&forkHeight); err != nil {
		return noRepairFloor, err
	}

	if !forkHeight.Valid {
		return noRepairFloor, nil
	}

	return forkHeight.Int64 + 1, nil
}

// rebuildOnMainChainFlag updates the on_main_chain column to accurately reflect the
// current canonical chain by scanning a height window. It walks the main chain
// backward from the best block via parent_id.
//
// As of the diff-update refactor this is no longer called from any hot path —
// StoreBlock (reorg case), InvalidateBlock and RevalidateBlock all use
// reconcileOnMainChain instead, which walks only the recent lineage from the
// actual chain_work-best block and avoids the wide UPDATE that previously held
// the blocks-table write lock.
// rebuildOnMainChainFlag remains in place for the startup migration only:
//   - full=true: one-shot, runs once after the on_main_chain column is first
//     added (column-add migration). Walks to genesis.
//   - full=false: bounded recovery rebuild on subsequent boots, walks the last
//     10×CoinbaseMaturity blocks. Used as a startup safety net.
//
// Two UPDATEs run inside a single transaction so readers never see a partial state:
//   - Step 1: clear on_main_chain for blocks in the window no longer on the chain
//   - Step 2: set on_main_chain for blocks in the window not yet marked
//
// mainChainRebuilding is incremented for the duration of the call so concurrent
// queries fall back to the authoritative CTE rather than reading partially-updated
// flags. The counter-based guard is safe under reentrant/overlapping callers.
func (s *SQL) rebuildOnMainChainFlag(ctx context.Context, full bool) error {
	return s.rebuildOnMainChainFlagFrom(ctx, full, noRepairFloor)
}

// startupRebuildOnMainChain runs the startup rebuild New launches. It records a failure,
// or an overlap with a chain write, as a repair the background loop owes.
//
// A failed startup rebuild used to leave whatever the previous process wrote, or an
// unpopulated column after a migration, trusted by every reader once New's goroutine
// released the guard. A failure is now recorded, so the guard stays up and the repair
// loop retries until it lands.
//
// floor is the bottom of the window a bounded rebuild is about to walk, which the caller
// reads before the rebuild starts and on its own context; see startupRepairFloor. A
// failed bounded rebuild is owed a bounded repair down to it. The window of each retry is
// measured from the tip at that retry, and the floor keeps it reaching the rows this
// rebuild was meant to cover however far the tip moves. A bounded rebuild with no floor
// is owed a full walk.
//
// The rebuild runs without slowPathMu on every engine, SQLite included, and reads its rows
// from a snapshot taken when it began. A chain write that commits while it runs, such as a
// StoreBlock that reorganises the chain, can leave the rebuild's older view in place, so
// the rebuild watches for chain writes (see watchOnMainChainWrites). When writes were noted
// and each named the lowest height it can have moved, the owed repair is a bounded walk
// down to the lowest of them, or to floor if that is lower, which the loop runs at once
// under slowPathMu. When one could not name a height, the owed repair is the same walk
// this rebuild ran. Either way it is an ordinary mark, retried with the loop's backoff.
//
// The startup goroutine holds New's guard count while it closes the watch, and slowPathMu
// can be held for up to 30 min by an operator rebuild or a locked repair. So it waits for
// the lock only for startupLockWait, and past that records the overlap it cannot rule out,
// which moves the guard onto the repair record and lets the goroutine finish.
func (s *SQL) startupRebuildOnMainChain(ctx context.Context, full bool, floor int64) {
	if full {
		floor = noRepairFloor
	}

	watch := s.watchOnMainChainWrites()

	rebuildErr := s.rebuildOnMainChainFlag(ctx, full)
	if rebuildErr == nil {
		s.onMainChainRepair.mu.Lock()
		wait := s.onMainChainRepair.startupLockWait
		s.onMainChainRepair.mu.Unlock()

		moved, writeFloor, ok := s.closeOnMainChainWatchWithin(watch, wait)

		switch {
		case !ok:
			s.markOnMainChainDirty(full, floor, "startup_rebuild_overlap",
				errors.NewProcessingError("slowPathMu was held for longer than %s after the startup rebuild, so an overlapping chain write cannot be ruled out", wait))
		case moved && writeFloor != noRepairFloor:
			s.markOnMainChainDirty(false, lowerRepairFloor(floor, writeFloor), "startup_rebuild_overlap",
				errors.NewProcessingError("a chain write from height %d committed while the startup rebuild ran, so the rebuild may have written an older view over it", writeFloor))
		case moved:
			s.markOnMainChainDirty(full, floor, "startup_rebuild_overlap",
				errors.NewProcessingError("an operator chain write committed while the startup rebuild ran, so the rebuild may have written an older view over it"))
		}

		return
	}

	s.dropOnMainChainWatch(watch)

	if s.closing() {
		s.logger.Infof("startup: rebuildOnMainChainFlag stopped by shutdown: %v", rebuildErr)

		return
	}

	s.logger.Errorf("startup: rebuildOnMainChainFlag: %v", rebuildErr)
	s.markOnMainChainDirty(full, floor, "startup_rebuild", rebuildErr)
}

// startupRepairFloor returns the bottom of the window a bounded startup rebuild started
// now would walk: the chain_work best block's height less 10×CoinbaseMaturity, clamped at
// zero, or noRepairFloor on an empty store.
//
// When the best block cannot be read it returns noRepairFloor, so a failed bounded rebuild
// is owed a full walk. Any guess from another read, such as MAX(height), can sit above the
// best block's height when a longer fork has less work, and a floor above the window the
// rebuild meant to walk can leave its rows unwalked once the tip moves. The read has a
// budget of its own (see New), so a full walk is owed only when this one-row read fails and
// the rebuild after it then fails too, or is overlapped by an operator write.
func (s *SQL) startupRepairFloor(ctx context.Context) int64 {
	var bestHeight int64

	err := s.db.QueryRowContext(ctx, `SELECT height FROM blocks WHERE invalid = false ORDER BY chain_work DESC, id ASC LIMIT 1`).Scan(&bestHeight)
	if err != nil {
		if !errors.Is(err, sql.ErrNoRows) {
			s.logger.Warnf("startup: reading the best height for the on_main_chain repair floor failed, a failed startup rebuild will be owed a full walk: %v", err)
		}

		return noRepairFloor
	}

	bottom := bestHeight - int64(10)*int64(s.chainParams.CoinbaseMaturity)
	if bottom < 0 {
		bottom = 0
	}

	return bottom
}

// rebuildOnMainChainFlagFrom is rebuildOnMainChainFlag with a floor for the bounded walk:
// when floor is not noRepairFloor, the window reaches down to it even if the tip has moved
// more than 10×CoinbaseMaturity above it. The background repair passes the lowest height
// its marks recorded, so a tip that advanced while the repair kept failing cannot leave
// the stale rows below the window. floor is ignored when full is set.
func (s *SQL) rebuildOnMainChainFlagFrom(ctx context.Context, full bool, floor int64) error {
	s.mainChainRebuilding.Add(1)
	defer s.mainChainRebuilding.Add(-1)

	// The transaction below runs at REPEATABLE READ (see rebuildOnMainChainFlagTx)
	// so all of its statements share one snapshot. On Postgres a snapshot-isolated
	// transaction can abort with 40001 (serialization_failure) or 40P01
	// (deadlock_detected) if a concurrent committed transaction modified a row it
	// writes. Two callers run without slowPathMu held: the startup goroutine (see
	// New) and, on PostgreSQL, the background repair's full walk (see
	// attemptOnMainChainRepair); Invalidate/Revalidate hold slowPathMu and StoreBlock
	// holds it for each attempt, releasing it only from an attempt that committed nothing,
	// so in this process they cannot conflict. Those
	// two can, however, race a slow-path write to the same rows, and any walk can race a
	// chain write from another process, which the check of the shared chain-write row
	// turns into 40001 or 55P03 (see chainWriteStateKey) — so retry the whole
	// transaction (begin → reads → UPDATEs → commit) as a unit on those codes.
	// tx.ExecContext / tx.QueryRowContext are stdlib *sql.Tx methods and do NOT
	// go through usql's per-statement retry, so the retry has to live here.
	//
	// On SQLite the modernc driver ignores the isolation option and never returns
	// 40001/40P01/55P03, so isSerializationRetry is always false and the loop runs once.
	const (
		maxRebuildAttempts = 3
		retryBaseDelay     = 100 * time.Millisecond
	)

	rebuildTx := s.rebuildOnMainChainFlagTx
	if s.rebuildTxHook != nil {
		rebuildTx = s.rebuildTxHook
	}

	var err error
	for attempt := 0; attempt < maxRebuildAttempts; attempt++ {
		err = rebuildTx(ctx, full, floor)
		if err == nil || !s.isSerializationRetry(err) {
			return err
		}

		// On the final attempt, stop here and fall through to the exhaustion log +
		// return below — logging "retrying" when no retry follows would be misleading.
		if attempt == maxRebuildAttempts-1 {
			break
		}

		// Exponential backoff (100ms, 200ms, ...) to match util/usql house style,
		// aborting early if the context is cancelled.
		backoff := retryBaseDelay << uint(attempt)
		s.logger.Warnf("rebuildOnMainChainFlag: serialization conflict (attempt %d/%d), retrying in %s: %v", attempt+1, maxRebuildAttempts, backoff, err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
	}

	// Retries exhausted on a serialization conflict. Return the raw typed driver
	// error (not wrapped) so callers can still classify it via errors.As; log here
	// for visibility since the error is otherwise only surfaced by the caller.
	s.logger.Warnf("rebuildOnMainChainFlag: serialization conflict persisted after %d attempts: %v", maxRebuildAttempts, err)

	return err
}

// isSerializationRetry reports whether err is a Postgres serialization_failure
// (40001), deadlock_detected (40P01) or lock_not_available (55P03): the codes a
// REPEATABLE READ walk can raise on a conflicting write, the last from its NOWAIT
// check of the chain-write row (see chainWriteStateKey), and which are safe to retry
// by re-running the whole transaction. SQLite never produces these codes.
func (*SQL) isSerializationRetry(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == usql.PgErrSerializationFail || pgErr.Code == usql.PgErrDeadlockDetected ||
			pgErr.Code == usql.PgErrLockNotAvailable
	}

	var pqErr *pq.Error
	if errors.As(err, &pqErr) {
		code := string(pqErr.Code)
		return code == usql.PgErrSerializationFail || code == usql.PgErrDeadlockDetected ||
			code == usql.PgErrLockNotAvailable
	}

	return false
}

// rebuildOnMainChainFlagTx runs one attempt of the on_main_chain rebuild inside a
// single REPEATABLE READ transaction. See rebuildOnMainChainFlag for the retry
// wrapper and the snapshot-isolation rationale.
func (s *SQL) rebuildOnMainChainFlagTx(ctx context.Context, full bool, floor int64) (err error) {
	var tx *sql.Tx
	tx, err = s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return errors.NewStorageError("rebuildOnMainChainFlag: failed to begin transaction", err)
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()

	// Fetch best block ID and height inside the transaction for a consistent snapshot.
	var bestBlockID uint32
	var bestHeight int64
	bestQ := `SELECT id, height FROM blocks WHERE invalid = false ORDER BY chain_work DESC, id ASC LIMIT 1`
	if err = tx.QueryRowContext(ctx, bestQ).Scan(&bestBlockID, &bestHeight); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil // empty DB — nothing to rebuild
		}
		// Return the raw driver error on a serialization/deadlock abort so the
		// retry wrapper can classify it: errors.NewStorageError captures only the
		// message string of a non-*Error cause, discarding the typed *pgconn.PgError.
		if s.isSerializationRetry(err) {
			return err
		}
		return errors.NewStorageError("rebuildOnMainChainFlag: failed to get best block", err)
	}

	if s.rebuildSnapshotHook != nil {
		s.rebuildSnapshotHook(full)
	}

	// Compute the walk bound. full=true walks to genesis (windowBottom=0); otherwise
	// limit to 10×CoinbaseMaturity blocks above the tip, extended down to floor when the
	// caller recorded one.
	var windowBottom int64
	if !full {
		windowSize := int64(10) * int64(s.chainParams.CoinbaseMaturity)
		windowBottom = bestHeight - windowSize
		if floor != noRepairFloor && floor < windowBottom {
			windowBottom = floor
		}
		if windowBottom < 0 {
			windowBottom = 0
		}
	}

	// Step 1: clear on_main_chain for blocks in the window no longer on the main chain.
	// These are blocks that were previously on_main_chain = true but whose path from
	// the best block does not reach them anymore (e.g. after a reorg).
	q1 := `
		WITH RECURSIVE main_chain AS (
			SELECT id, parent_id, height FROM blocks WHERE id = $1
			UNION ALL
			SELECT b.id, b.parent_id, b.height FROM blocks b
			INNER JOIN main_chain m ON b.id = m.parent_id
			WHERE b.id != m.id AND b.height >= $2
		)
		UPDATE blocks SET on_main_chain = false
		WHERE on_main_chain = true AND height >= $2 AND id NOT IN (SELECT id FROM main_chain)
	`
	if _, err = tx.ExecContext(ctx, q1, bestBlockID, windowBottom); err != nil {
		if s.isSerializationRetry(err) {
			return err
		}
		return errors.NewStorageError("rebuildOnMainChainFlag: failed to clear stale on_main_chain flags", err)
	}

	// Step 2: set on_main_chain for blocks in the window now on the main chain.
	// In the normal extend case this updates the newly inserted block (1 row).
	// In the reorg case this updates the blocks on the new winning branch.
	q2 := `
		WITH RECURSIVE main_chain AS (
			SELECT id, parent_id, height FROM blocks WHERE id = $1
			UNION ALL
			SELECT b.id, b.parent_id, b.height FROM blocks b
			INNER JOIN main_chain m ON b.id = m.parent_id
			WHERE b.id != m.id AND b.height >= $2
		)
		UPDATE blocks SET on_main_chain = true
		WHERE on_main_chain = false AND height >= $2 AND id IN (SELECT id FROM main_chain)
	`
	if _, err = tx.ExecContext(ctx, q2, bestBlockID, windowBottom); err != nil {
		if s.isSerializationRetry(err) {
			return err
		}
		return errors.NewStorageError("rebuildOnMainChainFlag: failed to set on_main_chain flags", err)
	}

	// Last, so a chain write from any process that committed after this snapshot, or is
	// still open, rolls this walk back instead of being written over; see
	// chainWriteStateKey.
	if err = s.checkNoChainWriteSinceSnapshot(ctx, tx); err != nil {
		if s.isSerializationRetry(err) {
			return err
		}
		return errors.NewStorageError("rebuildOnMainChainFlag: failed to check for chain writes since the snapshot", err)
	}

	if err = tx.Commit(); err != nil {
		if s.isSerializationRetry(err) {
			return err
		}
		return errors.NewStorageError("rebuildOnMainChainFlag: failed to commit transaction", err)
	}

	return nil
}

// rebuildOffChainSet rebuilds the set of block IDs that are NOT on the main chain.
// It uses a recursive CTE to walk the main chain from the best block backward via
// parent_id, then finds all block IDs NOT on that path. This correctly handles all
// chain topologies including nested forks (fork-of-a-fork).
//
// This is called when:
//   - A fork is detected in StoreBlock (new block is not the best block after insert)
//   - A block is invalidated (InvalidateBlock)
//   - A block is revalidated (RevalidateBlock)
//   - At startup to seed the off-chain set from existing data
//   - Periodically by backgroundRefreshLoop as a safety net
//
// The off-chain set is typically tiny (a few hundred blocks on all of mainnet history)
// so this operation is fast even when it runs. The CTE walks the full main chain once
// (O(chain_depth)), which is acceptable since rebuilds are infrequent.
//
// # Contract relied on by CheckBlockIsInCurrentChain
//
// The in-memory route in checkBlockIsInCurrentChainInMemory reads absence from this
// set as positive proof of main-chain membership: an id at or below maxBlockID that is
// not in here is answered "on the main chain" with no query at all. Three conditions have
// to hold for that to be sound, and every caller of this function owes them. The two
// paragraphs after them elaborate on the second.
//
// Every committed block is classified. The queries above enumerate the complement of
// the main chain over the whole blocks table, so after a rebuild every committed id is
// either on the main chain or in this set. Neither query has a height or window bound.
//
// No id at or below maxBlockID is missing a committed row. AssignBlockID resolves the
// same block hash to the same id (committed row, then in-memory reservation, then the
// durable block_id_reservations table, then a fresh nextval), and both stamping paths
// recover that id from the stamps on retry, so a block that is retried commits at the
// id already written onto its transactions rather than leaving a hole. An id that does
// have a hole under it is a gap id, and it is the one input on which the two routes
// disagree. TestCheckBlockIsInCurrentChain_GapIDDivergesBetweenRoutes writes that
// divergence down, and blockchain_chain_check_shadow_compare is what would catch it on
// a live node.
//
// A block moving off the main chain is invisible to readers until this set has caught
// up. maxBlockID is advanced before the rebuild runs, so between the two a freshly
// forked or invalidated block is inside the id<=maxBlockID range but not yet in this
// set, and the in-memory route would answer true for it. Callers close that window by
// holding mainChainRebuilding across BOTH the flag change and the rebuild, and by
// bumping chainStateEpoch (triggerRebuildOffChainSetAfterWrite does it) before they drop
// the guard. StoreBlock, InvalidateBlock, RevalidateBlock and DeleteBlock all do; a new
// caller that mutates on_main_chain must too.
//
// The guard on its own only redirects readers that look at it after it goes up. A reader
// that checked it before the mutator raised it can still be holding a snapshot taken
// after the write committed, so checkBlockIsInCurrentChainInMemory checks the guard again
// once it has the snapshot, and then refuses a snapshot whose epoch is behind
// chainStateEpoch. The second check is what covers a mutator that finished, and dropped
// the guard, between the reader's two looks.
//
// The extreme case of that third condition is a set that was never built at all. The
// startup rebuild is asynchronous and its guard is released whether it succeeded or
// failed, while maxBlockID survives a failure because refreshMaxBlockID runs first and
// is cheap, so a rebuild that times out on a cold cache leaves both of the other
// escapes satisfied and the set empty. Empty means absent means on-chain for every id
// the node holds. CheckBlockIsInCurrentChain therefore also gates on
// lastSuccessfulRebuild being non-zero, which this function stamps itself rather than
// leaving to its callers.
//
// Block validation is not the only asker, so a gap id would not stay inside consensus.
// The asset server's GetTransactionMeta and merkle-proof handlers call this with the
// BlockIDs stamped on a transaction's UTXO metadata, to pick which of a transaction's
// blocks is the main-chain one. checkOldBlockIDs is only reached when something at the
// tip spends an output, but a client can ask about any transaction it likes, so an id
// that nothing spends is still reachable through the asset server. That widens the
// blast radius of a gap id from a block invalidation to a merkle proof served against
// a block that is not on the chain, which is the reason the shadow comparison defaults
// on rather than being a debug-only switch.
//
// Deleting a committed row is the other way to open a hole, and it stays open because
// updateMaxBlockID only ever moves the bound up: after a DELETE, maxBlockID keeps the
// pre-delete high-water mark for the life of the process while the row is gone. Today
// the only caller of DeleteBlock is cmd/rewindblockchain, a separate binary that never
// serves CheckBlockIsInCurrentChain and whose rewind deletes in descending height order,
// so the node restarts with maxBlockID back at the surviving MAX(id) and the deleted ids
// land above the bound where they are dropped. An in-process caller of DeleteBlock would
// break that, and would need maxBlockID recomputed rather than advanced.
//
// The set itself is replaced wholesale under offChainBlockIDsMu and never mutated in
// place, so a reader may snapshot the map pointer under RLock and then read it without
// the lock.
func (s *SQL) rebuildOffChainSet(ctx context.Context) error {
	var (
		rows *sql.Rows
		err  error
	)

	// Refresh maxBlockID BEFORE the (potentially slow, timeout-prone) off-chain
	// query below. The off-chain query can be a full-chain recursive CTE that times
	// out on a cold cache during catchup; if it does, this function returns early.
	// Doing the cheap MAX(id) query up front guarantees maxBlockID is still refreshed
	// rather than left at a stale/zero value. See refreshMaxBlockID for why a zero
	// bound is dangerous.
	// Read the write epoch BEFORE anything else, so it describes the state this rebuild is
	// about to read rather than the state when it finished. installOffChainSet uses it to
	// refuse to overwrite a set produced by a read that started later than this one.
	startEpoch := s.chainStateEpoch.Load()

	if err = s.refreshMaxBlockID(ctx); err != nil {
		return errors.NewStorageError("rebuildOffChainSet: failed to refresh max block ID", err)
	}

	if s.mainChainRebuilding.Load() > 0 {
		// on_main_chain flags may be mid-update — fall back to the authoritative CTE walk.
		// Walk the main chain from bestBlockID backward to genesis via parent_id,
		// then find all block IDs NOT on that path. This is provably correct for all
		// chain topologies (including nested forks) because any block not reachable
		// from the best block via parent_id links is by definition off-chain.
		// The "b.id != m.id" condition prevents infinite recursion at the genesis
		// block which has parent_id = id (self-referencing).
		bestBlockID, _, bestErr := s.getBestBlockID(ctx)
		if bestErr != nil {
			return errors.NewStorageError("rebuildOffChainSet: failed to get best block ID", bestErr)
		}
		q := `
			WITH RECURSIVE main_chain AS (
				SELECT id, parent_id FROM blocks WHERE id = $1
				UNION ALL
				SELECT b.id, b.parent_id FROM blocks b INNER JOIN main_chain m ON b.id = m.parent_id WHERE b.id != m.id
			)
			SELECT b.id FROM blocks b LEFT JOIN main_chain m ON b.id = m.id WHERE m.id IS NULL
		`
		rows, err = s.db.QueryContext(ctx, q, bestBlockID)
	} else {
		// on_main_chain flags are up-to-date — use the fast flat scan instead of the CTE.
		rows, err = s.db.QueryContext(ctx, `SELECT id FROM blocks WHERE on_main_chain = false`)
	}
	if err != nil {
		return errors.NewStorageError("rebuildOffChainSet: failed to query off-chain blocks", err)
	}
	defer rows.Close()

	offChain := make(map[uint32]struct{})
	for rows.Next() {
		var id uint32
		if err = rows.Scan(&id); err != nil {
			return errors.NewStorageError("rebuildOffChainSet: failed to scan off-chain block ID", err)
		}
		offChain[id] = struct{}{}
	}
	if err = rows.Err(); err != nil {
		return errors.NewStorageError("rebuildOffChainSet: error iterating off-chain blocks", err)
	}

	installed := s.installOffChainSet(startEpoch, offChain)

	// Stamp the success here rather than only at the call sites. Every caller already
	// does it on its own happy path, but CheckBlockIsInCurrentChain now gates the
	// forked-set route on this being non-zero, so "the set has been built" has to be
	// recorded by the thing that builds it and not by seven callers remembering to.
	s.lastSuccessfulRebuild.Store(time.Now().Unix())

	if !installed {
		// A rebuild that read later has already published. Our read is stale, but the
		// installed set is newer than ours, so the store's state is correct and this is
		// still a success for the caller.
		s.logger.Debugf("rebuildOffChainSet: discarded a read that started before the installed set's")
	}

	if installed && len(offChain) > 0 {
		s.logger.Infof("rebuildOffChainSet: %d off-chain block IDs, maxBlockID=%d", len(offChain), s.maxBlockID.Load())
	}

	return nil
}

// refreshMaxBlockID reads the highest committed block id (an index-only scan on
// the primary key) and advances maxBlockID to it. It is the cheap, timeout-resistant
// counterpart to the off-chain CTE rebuild: maxBlockID is the authoritative upper
// bound consulted by CheckBlockIsInCurrentChain's in-memory path, and a stale/zero
// value there makes every committed parent id look "above the highest id" — a false
// negative that checkOldBlockIDs escalates into a PERMANENT block invalidation. Run
// it before anything that can serve a query (New) and before any timeout-prone work
// (rebuildOffChainSet) so the bound is always populated.
func (s *SQL) refreshMaxBlockID(ctx context.Context) error {
	var maxID uint32
	if err := s.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(id), 0) FROM blocks`).Scan(&maxID); err != nil {
		return errors.NewStorageError("failed to query max block ID", err)
	}
	s.updateMaxBlockID(uint64(maxID))

	return nil
}

// updateMaxBlockID atomically updates maxBlockID to newID if newID is larger
// than the current value. This is safe for concurrent callers.
func (s *SQL) updateMaxBlockID(newID uint64) {
	for {
		current := s.maxBlockID.Load()
		if newID <= current {
			return
		}
		if s.maxBlockID.CompareAndSwap(current, newID) {
			return
		}
	}
}

// offChainRefreshInterval is how often backgroundRefreshLoop rebuilds the off-chain set. A var
// (not const) only so tests can shorten it; production never reassigns it.
var offChainRefreshInterval = 2 * time.Minute

// backgroundRefreshLoop periodically rebuilds the off-chain set as a safety net.
// This catches cases where an event-driven rebuild failed (DB timeout, transient error)
// and the off-chain set became stale. The interval is 2 minutes — cheap because the
// rebuild is deduplicated via singleflight and the off-chain set is tiny. New reads the
// interval and passes it in, as it does for reservationSweepLoop.
func (s *SQL) backgroundRefreshLoop(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-s.backgroundDone:
			return
		case <-ticker.C:
			ctx, cancel := s.shutdownAwareContext(rebuildOffChainSetTimeout)
			if err := s.triggerRebuildOffChainSet(ctx); err != nil {
				s.logger.Errorf("background rebuildOffChainSet: %v", err)
			} else {
				s.lastSuccessfulRebuild.Store(time.Now().Unix())
			}
			cancel()

			s.logShadowCompareTotals()
		}
	}
}

// logShadowCompareTotals prints the running totals of the forked-set shadow
// comparison, so a soak can be read off the log without a debugger. Silent when the
// comparison is off or has not run, because a line saying "0 of 0" every two minutes
// is noise on the many nodes that never enable this.
func (s *SQL) logShadowCompareTotals() {
	if !s.useInMemoryChainCheck || !s.chainCheckShadowCompare {
		return
	}

	checks := s.chainCheckShadowChecks.Load()
	failures := s.chainCheckShadowFailures.Load()

	if s.chainCheckShadowRejectChecks.Load() > 0 && checks == 0 && failures == 0 {
		// Reached the route but nothing has been compared yet, which the silence below
		// would otherwise present as "nothing happened".
		s.logger.Infof("[CheckBlockIsInCurrentChain] shadow comparison totals: 0 comparisons run so far, %d maxBlockID rejects seen (sampled 1 in %d)", s.chainCheckShadowRejectChecks.Load(), shadowRejectSampleRate)
		return
	}

	// Stay silent only when nothing has happened at all. A node that reached the route but
	// could not run a single comparison must still say so, because that is the case a
	// reader would otherwise mistake for a clean soak.
	if checks == 0 && failures == 0 {
		return
	}

	// Say what was compared, not just how much. Every forked-set accept is compared; the
	// maxBlockID rejects are sampled, so quoting one number for both would read as full
	// coverage of a population that is mostly unmeasured.
	s.logger.Infof("[CheckBlockIsInCurrentChain] shadow comparison totals: %d comparisons run (all %d forked-set accepts, plus 1 in %d of %d maxBlockID rejects), %d mismatches, %d comparisons could not run",
		checks, s.chainCheckShadowAcceptChecks.Load(), shadowRejectSampleRate, s.chainCheckShadowRejectChecks.Load(), s.chainCheckShadowMismatches.Load(), failures)
}

// reservationSweepInterval is how often reservationSweepLoop reclaims durable block-id
// reservations left beside a stored block. Frequent relative to staleReservationSweepAge
// (1h) is fine — the table is tiny and each sweep is a single indexed DELETE. A
// var (not const) only so tests can shorten it; production never reassigns it.
var reservationSweepInterval = 10 * time.Minute

// reservationSweepLoop periodically reclaims durable block-id reservations left beside a stored
// block (SweepStaleReservations). It runs INDEPENDENTLY of blockchain_use_in_memory_chain_check:
// block_id_reservations is written by AssignBlockID regardless of that toggle, so its sweep must
// run regardless too.
//
// The interval is passed as a parameter (read synchronously in New, before the
// goroutine starts) rather than read from the reservationSweepInterval global,
// so a test reassigning the global cannot race with a loop goroutine from a
// previously created store.
func (s *SQL) reservationSweepLoop(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-s.backgroundDone:
			return
		case <-ticker.C:
			ctx, cancel := s.shutdownAwareContext(rebuildOffChainSetTimeout)
			s.SweepStaleReservations(ctx)
			cancel()
		}
	}
}

// SweepStaleReservations deletes durable block-id reservations older than
// staleReservationSweepAge whose block is stored. StoreBlock removes the reservation of the block
// it commits; this reclaims one left beside a stored block, which a store racing AssignBlockID can
// leave. A reservation of a block that is not stored is kept, whatever its age: see
// staleReservationSweepAge. Best-effort: a failure is logged and retried on the next tick. Uses
// each engine's own clock and native timestamp format to avoid Go/DB time-format skew.
func (s *SQL) SweepStaleReservations(ctx context.Context) {
	mins := int(staleReservationSweepAge / time.Minute)

	var (
		q   string
		arg interface{}
	)

	if s.engine == util.Postgres {
		q = `DELETE FROM block_id_reservations WHERE reserved_at < NOW() - make_interval(mins => $1) AND EXISTS (SELECT 1 FROM blocks WHERE blocks.hash = block_id_reservations.hash)`
		arg = mins
	} else {
		q = `DELETE FROM block_id_reservations WHERE reserved_at < datetime('now', $1) AND EXISTS (SELECT 1 FROM blocks WHERE blocks.hash = block_id_reservations.hash)`
		arg = fmt.Sprintf("-%d minutes", mins)
	}

	if _, err := s.db.ExecContext(ctx, q, arg); err != nil {
		s.logger.Warnf("sweep stale block-id reservations: %v", err)
	}
}

// ExportBlockchainCSV exports the blockchain data to a CSV file for analysis or backup purposes.
// This method extracts key blockchain metadata including block hashes, heights, timestamps,
// and chain work values, writing them to the specified file in CSV format.
//
// The export includes all blocks in the blockchain and is useful for:
// - Data analysis and visualization of blockchain metrics
// - Creating backups of critical blockchain metadata
// - Migrating data to external systems or databases
// - Debugging and auditing blockchain state
//
// The operation is potentially resource-intensive for large blockchains and may take
// significant time to complete depending on the blockchain size.
//
// Parameters:
//   - ctx: Context for the operation, allowing for cancellation and timeouts
//   - filePath: The path where the CSV file should be created
//
// Returns:
//   - error: Any error encountered during the export process, including file creation
//     or database query errors
func (s *SQL) ExportBlockchainCSV(ctx context.Context, filePath string) error {
	f, err := os.Create(filePath)
	if err != nil {
		return errors.NewStorageError("could not create export file", err)
	}

	defer f.Close()
	w := csv.NewWriter(f)

	defer w.Flush()
	// header
	header := []string{"version", "hash", "previous_hash", "merkle_root", "block_time", "n_bits", "nonce", "height", "chain_work", "tx_count", "size_in_bytes", "subtree_count", "subtrees", "coinbase_tx", "invalid", "mined_set", "subtrees_set", "peer_id"}
	if err := w.Write(header); err != nil {
		return errors.NewStorageError("could not write CSV header", err)
	}

	rows, err := s.db.QueryContext(ctx, `SELECT version, hash, previous_hash, merkle_root, block_time, n_bits, nonce, height, chain_work, tx_count, size_in_bytes, subtree_count, subtrees, coinbase_tx, invalid, mined_set, subtrees_set, peer_id FROM blocks ORDER BY height ASC`)
	if err != nil {
		return errors.NewStorageError("could not query blocks", err)
	}

	defer rows.Close()

	for rows.Next() {
		var ver int

		var hash, prev, merkle, nBits, cw, subs, cb []byte

		var bt, nonce, height, txc, size, scnt int64

		var invalid, mined, sset bool

		var peer string

		if err := rows.Scan(&ver, &hash, &prev, &merkle, &bt, &nBits, &nonce, &height, &cw, &txc, &size, &scnt, &subs, &cb, &invalid, &mined, &sset, &peer); err != nil {
			return errors.NewStorageError("could not scan row", err)
		}

		rec := []string{
			strconv.Itoa(ver),
			hex.EncodeToString(hash),
			hex.EncodeToString(prev),
			hex.EncodeToString(merkle),
			strconv.FormatInt(bt, 10),
			hex.EncodeToString(nBits),
			strconv.FormatInt(nonce, 10),
			strconv.FormatInt(height, 10),
			hex.EncodeToString(cw),
			strconv.FormatInt(txc, 10),
			strconv.FormatInt(size, 10),
			strconv.FormatInt(scnt, 10),
			hex.EncodeToString(subs),
			hex.EncodeToString(cb),
			strconv.FormatBool(invalid),
			strconv.FormatBool(mined),
			strconv.FormatBool(sset),
			peer,
		}

		if err := w.Write(rec); err != nil {
			return errors.NewStorageError("could not write record", err)
		}
	}

	return rows.Err()
}

func (s *SQL) ImportBlockchainCSV(ctx context.Context, filePath string) error {
	f, err := os.Open(filePath)
	if err != nil {
		return errors.NewStorageError("could not open import file", err)
	}

	defer f.Close()
	r := csv.NewReader(f)

	// read and validate CSV
	if _, err := r.Read(); err != nil {
		return errors.NewStorageError("could not read CSV header", err)
	}

	records, err := r.ReadAll()
	if err != nil {
		return errors.NewStorageError("could not read CSV records", err)
	}
	// verify genesis block hash matches settings
	expected := hex.EncodeToString(s.chainParams.GenesisHash.CloneBytes())
	if records[0][1] != expected {
		return errors.NewProcessingError("import aborted: genesis block hash mismatch; got %s, want %s", records[0][1], expected)
	}
	// ensure there are blocks beyond genesis
	if len(records) <= 1 {
		return errors.NewProcessingError("import aborted: CSV contains only genesis block")
	}
	// iterate records for import
	for _, rec := range records {
		ver, _ := strconv.Atoi(rec[0])
		hash, _ := hex.DecodeString(rec[1])
		prev, _ := hex.DecodeString(rec[2])
		merkle, _ := hex.DecodeString(rec[3])
		bt, _ := strconv.ParseInt(rec[4], 10, 64)
		nBits, _ := hex.DecodeString(rec[5])
		nonce, _ := strconv.ParseInt(rec[6], 10, 64)

		height, _ := strconv.ParseInt(rec[7], 10, 64)

		cw, _ := hex.DecodeString(rec[8])
		txc, _ := strconv.ParseInt(rec[9], 10, 64)
		size, _ := strconv.ParseInt(rec[10], 10, 64)
		scnt, _ := strconv.ParseInt(rec[11], 10, 64)
		subs, _ := hex.DecodeString(rec[12])
		cb, _ := hex.DecodeString(rec[13])
		invalid, _ := strconv.ParseBool(rec[14])
		mined, _ := strconv.ParseBool(rec[15])
		sset, _ := strconv.ParseBool(rec[16])
		peer := rec[17]

		var pid sql.NullInt64
		if height != 0 {
			err = s.db.QueryRowContext(ctx, `SELECT id FROM blocks WHERE hash=$1`, prev).Scan(&pid)
			if err != nil {
				return errors.NewStorageError("could not lookup parent", err)
			}
		}

		// handle genesis record: insert only if missing
		if height == 0 {
			var exists bool
			if err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM blocks WHERE height=0)`).Scan(&exists); err != nil {
				return errors.NewStorageError("could not check genesis existence", err)
			}
			if !exists {
				_, err = s.db.ExecContext(ctx, `INSERT INTO blocks(parent_id,version,hash,previous_hash,merkle_root,block_time,n_bits,nonce,height,chain_work,tx_count,size_in_bytes,subtree_count,subtrees,coinbase_tx,invalid,mined_set,subtrees_set,peer_id) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19)`, pid, ver, hash, prev, merkle, bt, nBits, nonce, height, cw, txc, size, scnt, subs, cb, invalid, mined, sset, peer)
				if err != nil {
					return errors.NewStorageError("could not insert genesis block", err)
				}
			}
			continue
		}

		_, err = s.db.ExecContext(ctx, `INSERT INTO blocks(parent_id,version,hash,previous_hash,merkle_root,block_time,n_bits,nonce,height,chain_work,tx_count,size_in_bytes,subtree_count,subtrees,coinbase_tx,invalid,mined_set,subtrees_set,peer_id) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19)`, pid, ver, hash, prev, merkle, bt, nBits, nonce, height, cw, txc, size, scnt, subs, cb, invalid, mined, sset, peer)
		if err != nil {
			return errors.NewStorageError("could not insert block", err)
		}
	}

	return nil
}

// catchupCheckpointHeight is catch-up's checkpoint override height, which catch-up uses only with its
// hash (Server.catchup), or 0.
func catchupCheckpointHeight(tSettings *settings.Settings) uint32 {
	if tSettings == nil || tSettings.BlockValidation.CatchupCheckpointHash == "" || tSettings.BlockValidation.CatchupCheckpointHeight <= 0 {
		return 0
	}

	return uint32(tSettings.BlockValidation.CatchupCheckpointHeight)
}

// quickValidationTopHeight is the highest height quick validation runs at, so the highest a block can
// be whose reservation quick validation took: the highest hardcoded checkpoint, or catch-up's
// checkpoint override when it is higher.
func (s *SQL) quickValidationTopHeight() uint32 {
	var top uint32
	if s.chainParams != nil {
		top = model.HighestCheckpointHeight(s.chainParams.Checkpoints)
	}

	return max(top, s.catchupCheckpointHeight)
}
