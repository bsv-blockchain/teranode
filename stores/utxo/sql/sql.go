// Package sql provides a SQL-based implementation of the UTXO store interface.
// It supports both PostgreSQL and SQLite backends with automatic schema creation
// and migration.
//
// # Features
//
//   - Full UTXO lifecycle management (create, spend, unspend)
//   - Transaction metadata storage
//   - Input/output tracking
//   - Block height and median time tracking
//   - Optional UTXO expiration with automatic cleanup
//   - Prometheus metrics integration
//   - Support for the alert system (freeze/unfreeze/reassign UTXOs)
//
// # Usage
//
//	store, err := sql.New(ctx, logger, settings, &url.URL{
//	    Scheme: "postgres",
//	    Host:   "localhost:5432",
//	    User:   "user",
//	    Path:   "dbname",
//	    RawQuery: "expiration=1h",
//	})
//
// # Database Schema
//
// The store uses the following tables:
//   - transactions: Stores base transaction data
//   - inputs: Stores transaction inputs with previous output references
//   - outputs: Stores transaction outputs and UTXO state
//   - block_ids: Stores which blocks a transaction appears in
//
// # Metrics
//
// The following Prometheus metrics are exposed:
//   - teranode_sql_utxo_get: Number of UTXO retrieval operations
//   - teranode_sql_utxo_spend: Number of UTXO spend operations
//   - teranode_sql_utxo_reset: Number of UTXO reset operations
//   - teranode_sql_utxo_delete: Number of UTXO delete operations
//   - teranode_sql_utxo_errors: Number of errors by function and type
package sql

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/url"
	"runtime/debug"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-batcher/v2"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	safeconversion "github.com/bsv-blockchain/go-safe-conversion"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	spendpkg "github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/batchermetrics"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/tracing"
	"github.com/bsv-blockchain/teranode/util/usql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
	pq "github.com/lib/pq"
	"golang.org/x/sync/errgroup"
	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

const (
	errOutputNotFound           = "output %s:%d not found"
	errFailedCreateSpendingData = "failed to create spending data from bytes"
	errSQLUpdatingTransactions  = "SQL error updating transactions: %v"
	errSpendUtxoFrozen          = "[Spend] utxo is frozen for %s:%d"
	errSpendTxPruned            = "[Spend] invalid spend for %s:%d: spending transaction was pruned"
)

// batchSpend represents a single UTXO spend request in a batch.
// Mirrors aerospike/spend.go batchSpend struct.
type batchSpend struct {
	call *spendCall
	// execution transfers ownership from the waiting caller to the callback.
	// A queued caller can abandon its item; an executing caller instead waits
	// for settled, so it cannot return before a commit or rollback finishes.
	execution         atomic.Uint32
	settled           <-chan struct{}
	interrupted       bool        // A canceled batch may not have reached this input's replay check.
	spend             *utxo.Spend // UTXO to spend
	blockHeight       uint32      // Current block height
	errCh             chan error  // Channel for completion notification
	ignoreConflicting bool
	ignoreLocked      bool
	skipUTXOHashCheck bool
	// idempotent is set by the batch when the output already recorded exactly
	// this spend, so nothing was written. Spend reverses such an input on a
	// later failure only when utxo.RollbackSet allows it: no input of the call
	// got the pruned-replay answer and none was left unanswered. Otherwise the
	// match may be a confirmed historical spend, and reversing it would hand a
	// confirmed output to any new spender.
	idempotent bool
	// historical is set when the output already recorded exactly this spend at
	// least utxo.HistoricalSpendAge blocks before this spend, and the spender's
	// record is still stored. An aged match whose spender has no record is
	// refused as a pruned replay and does not set it. A spend written without a
	// height is never historical. Such
	// a match is a confirmed spend, so it never joins a rollback, and it is not
	// idempotent either: idempotent matches are the young ones, which may be
	// an earlier failed attempt at this call.
	historical bool
}

// spendCall shares caller cancellation across the inputs of one Spend call.
type spendCall struct {
	ctx context.Context
}

const (
	spendQueued uint32 = iota
	spendExecuting
	spendAbandoned
)

// Store implements the UTXO store interface using a SQL database backend.
type Store struct {
	utxo.LanePositions

	logger ulogger.Logger
	// parentOutputsReadHook, when set by a test, runs before each parent-output chunk read
	// and fails the read with its error. Always nil in production.
	parentOutputsReadHook func() error
	settings              *settings.Settings
	db                    *usql.DB
	storeURL              *url.URL
	engine                string
	ctx                   context.Context
	spendBatcher          *batcher.Batcher[batchSpend]
	getBatcher            *batcher.Batcher[batchGetItem]
	createBatcher         *batcher.Batcher[batchCreateItem]
	unlockBatcher         *batcher.Batcher[batchUnlockItem]

	// afterSpendSelect, when set, runs between a spend batch's
	// SELECT and its UPDATE, on the batcher goroutine with the spend
	// transaction open. It is nil outside tests, which use it to commit a
	// concurrent write inside that window. It is a field rather than a package
	// variable so a test sets it on its own store only; the write happens
	// before the Spend call that hands the batch to the batcher goroutine, so
	// that hand-off orders it before the read.
	afterSpendSelect func()
	// stuckFlagReadHook, when set, runs after the clear's read under the row lock. It is nil outside
	// tests, which use it to write between that read and the decision.
	stuckFlagReadHook func()
	// conflictingIndexCancel and conflictingIndexDone stop and await the
	// background px_transactions_conflicting build (Postgres only).
	conflictingIndexCancel context.CancelFunc
	conflictingIndexDone   chan struct{}
	// conflictingIndexReady is whether px_transactions_conflicting is known to
	// be valid; ConflictingTxHashes answers not indexed until it is.
	conflictingIndexReady atomic.Bool

	// utxo.BlockStateFields supplies the chain-tip height and median block time
	// as one atomic snapshot, and with them the Store interface's six
	// block-state methods. SetBlockHeight, SetMedianBlockTime and SetBlockState
	// are wrapped below to add a debug line.
	utxo.BlockStateFields
}

// batchUnlockItem represents a single SetLocked(false) request.
type batchUnlockItem struct {
	hash chainhash.Hash
	done chan error
}

// batchGetItemData holds the result of a batch get operation.
type batchGetItemData struct {
	Data *meta.Data
	Err  error
}

// batchGetItem represents a single item in a batch get operation.
type batchGetItem struct {
	hash   chainhash.Hash
	fields []fields.FieldName
	done   chan batchGetItemData
}

// batchCreateResult holds the result routed back to a Create() caller.
type batchCreateResult struct {
	Data *meta.Data
	Err  error
}

// batchCreateItem represents a single Create() request queued into the createBatcher.
type batchCreateItem struct {
	tx          *bt.Tx
	blockHeight uint32
	options     *utxo.CreateOptions
	done        chan batchCreateResult
}

// New creates a new SQL-based UTXO store.
// It supports both PostgreSQL and SQLite backends through the URL scheme.
//
// Supported URL schemes:
//   - postgres://: PostgreSQL database
//   - sqlite:///: SQLite file database
//   - sqlitememory:///: In-memory SQLite database
//
// URL parameters:
//   - expiration: Duration after which spent UTXOs are cleaned up
//   - logging: Enable SQL query logging
//
// Example URLs:
//
//	postgres://user:pass@localhost:5432/dbname?expiration=1h
//	sqlite:///path/to/db.sqlite?expiration=1h
//	sqlitememory:///test?expiration=1h
func New(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, storeURL *url.URL) (*Store, error) {
	initPrometheusMetrics()

	db, err := util.InitSQLDB(logger, storeURL, tSettings, tSettings.UtxoStore.PostgresPool)
	if err != nil {
		return nil, errors.NewStorageError("failed to init sql db", err)
	}

	switch storeURL.Scheme {
	case "postgres":
		if err = createPostgresSchema(ctx, logger, db); err != nil {
			return nil, errors.NewStorageError("failed to create postgres schema", err)
		}

	case "sqlite", "sqlitememory":
		if err = createSqliteSchema(db); err != nil {
			return nil, errors.NewStorageError("failed to create sqlite schema", err)
		}

	default:
		return nil, errors.NewStorageError("unknown database engine: %s", storeURL.Scheme)
	}

	s := &Store{
		logger:   logger,
		settings: tSettings,
		db:       db,
		storeURL: storeURL,
		engine:   storeURL.Scheme,
		ctx:      ctx,
	}

	s.NameLaneBurns("sql")
	s.NameLaneReturns("sql")

	otelTracer := tracing.Tracer("utxo").OTelTracer()
	batcherOpts := func(name string) []batcher.Option {
		return []batcher.Option{
			batcher.WithName(name),
			batcher.WithLogger(logger),
			batcher.WithMetrics(batchermetrics.Provider()),
			batcher.WithTracer(otelTracer),
		}
	}

	// Initialize spend batcher — mirrors aerospike/aerospike.go batcher setup.
	// Batches individual spend operations to control DB connection concurrency.
	// Always use background=false for SQL: batch callbacks must be serialized to
	// prevent PostgreSQL deadlocks from concurrent transactions locking overlapping
	// rows in different orders. Aerospike uses background=true because it has no
	// DB-level row locking.
	spendBatchSize := tSettings.UtxoStore.SpendBatcherSize
	spendBatchDuration := time.Duration(tSettings.UtxoStore.SpendBatcherDurationMillis) * time.Millisecond
	s.spendBatcher = batcher.NewWithPool(spendBatchSize, spendBatchDuration, s.sendSpendBatch, false, batcherOpts("sql_spend")...)
	if tSettings.BatcherDrainMode {
		s.spendBatcher.SetDrainMode(true)
	}
	// Tick interval applied after drain so go-batcher's drain-wins guard sees the
	// final state (no-op + warning under drain). Default 0 = disabled.
	if ms := tSettings.UtxoStore.SpendBatcherTickerIntervalMillis; ms > 0 {
		s.spendBatcher.SetTickInterval(time.Duration(ms) * time.Millisecond)
	}

	// Initialize get batcher — mirrors aerospike/get.go batcher setup.
	// Batches individual Get() calls into bulk SQL queries via BatchDecorate,
	// reducing connection pool pressure from N×4 queries to 4 queries per batch.
	getBatchSize := tSettings.UtxoStore.GetBatcherSize
	getBatchDuration := time.Duration(tSettings.UtxoStore.GetBatcherDurationMillis) * time.Millisecond
	if getBatchSize > 1 {
		s.getBatcher = batcher.NewWithPool(getBatchSize, getBatchDuration, s.sendGetBatch, true, batcherOpts("sql_get")...)
		if tSettings.BatcherDrainMode {
			s.getBatcher.SetDrainMode(true)
		}
		if ms := tSettings.UtxoStore.GetBatcherTickerIntervalMillis; ms > 0 {
			s.getBatcher.SetTickInterval(time.Duration(ms) * time.Millisecond)
		}
	}

	// Initialize create batcher — mirrors aerospike/aerospike.go storeBatcher setup.
	// Batches individual Create() calls into a single pgx.SendBatch with N CTEs,
	// reducing N network round-trips to 1. background=true because each CTE inserts
	// a unique transaction hash — no row overlap, no deadlock risk between batches.
	if storeURL.Scheme == "postgres" && tSettings.UtxoStore.StoreBatcherSize > 1 {
		storeBatchSize := tSettings.UtxoStore.StoreBatcherSize
		storeBatchDuration := time.Duration(tSettings.UtxoStore.StoreBatcherDurationMillis) * time.Millisecond
		s.createBatcher = batcher.NewWithPool(storeBatchSize, storeBatchDuration, s.sendCreateBatch, true, batcherOpts("sql_create")...)
		if tSettings.BatcherDrainMode {
			s.createBatcher.SetDrainMode(true)
		}
		if ms := tSettings.UtxoStore.StoreBatcherTickerIntervalMillis; ms > 0 {
			s.createBatcher.SetTickInterval(time.Duration(ms) * time.Millisecond)
		}
	}

	// Initialize unlock batcher for Postgres — batches single-hash SetLocked(false) calls.
	if storeURL.Scheme == "postgres" && tSettings.UtxoStore.LockedBatcherSize > 1 {
		unlockBatchSize := tSettings.UtxoStore.LockedBatcherSize
		unlockBatchDuration := time.Duration(tSettings.UtxoStore.LockedBatcherDurationMillis) * time.Millisecond
		s.unlockBatcher = batcher.NewWithPool(unlockBatchSize, unlockBatchDuration, s.sendUnlockBatch, true, batcherOpts("sql_unlock")...)
		if tSettings.BatcherDrainMode {
			s.unlockBatcher.SetDrainMode(true)
		}
		if ms := tSettings.UtxoStore.LockedBatcherTickerIntervalMillis; ms > 0 {
			s.unlockBatcher.SetTickInterval(time.Duration(ms) * time.Millisecond)
		}
	}

	if storeURL.Scheme == "postgres" {
		s.startPostgresConflictingIndexBuild(ctx)
	} else {
		// SQLite creates the index with the schema.
		s.conflictingIndexReady.Store(true)
	}

	return s, nil
}

func (s *Store) SetBlockHeight(blockHeight uint32) error {
	if err := s.BlockStateFields.SetBlockHeight(blockHeight); err != nil {
		return err
	}

	s.logger.Debugf("setting block height to %d", blockHeight)

	return nil
}

func (s *Store) SetMedianBlockTime(medianTime uint32) error {
	s.logger.Debugf("setting median block time to %d", medianTime)

	return s.BlockStateFields.SetMedianBlockTime(medianTime)
}

func (s *Store) SetBlockState(blockHeight, medianTime uint32) error {
	if err := s.BlockStateFields.SetBlockState(blockHeight, medianTime); err != nil {
		return err
	}

	s.logger.Debugf("setting block state to height %d, median time %d", blockHeight, medianTime)

	return nil
}

// Close drains the batched-write workers and closes the underlying SQL
// connection.
//
// The create/get/unlock batchers run in background=true mode — their Put
// returns to the caller before the underlying SQL write commits, so a
// SIGTERM mid-flight would silently lose queued writes without this drain.
// The spend batcher runs in background=false mode: its Put already blocks
// until the batch callback finishes, so no spend can be lost on the input
// channel, but draining it here still flushes any partially filled batch
// and releases its worker. Closing each batcher invokes go-batcher's
// shutdown drain (see batcher.go:Close), which closes the input channel,
// pulls any pending items out, and dispatches them through the registered
// callback. Without this, a lost create/unlock write means the parent block
// has already been acked elsewhere but the UTXO state never reaches the DB;
// on restart, dependent blocks fail with missing-parent errors.
//
// The drain (and the subsequent db.Close) runs in a goroutine. The
// underlying SQL connection is always closed once the batchers have
// drained, even if ctx has already expired, so the connection pool is not
// leaked. If the context expires before the drain completes, the function
// returns ctx.Err() while the drain and db.Close continue best-effort; the
// db.Close error is only surfaced when the drain finishes within the
// deadline.
func (s *Store) Close(ctx context.Context) error {
	done := make(chan struct{})

	var dbErr error

	go func() {
		defer close(done)

		// The index build uses the pool, so it stops before the DB closes.
		s.stopPostgresConflictingIndexBuild()

		// Drain in dependency order: state-mutating writers last so they
		// have the best chance of committing before the deadline.
		if s.unlockBatcher != nil {
			s.unlockBatcher.Close()
		}
		if s.getBatcher != nil {
			s.getBatcher.Close()
		}
		if s.spendBatcher != nil {
			s.spendBatcher.Close()
		}
		if s.createBatcher != nil {
			s.createBatcher.Close()
		}
		// Always close the DB after the batchers drain, even if ctx has
		// already expired, so the connection pool is not leaked.
		if s.db != nil {
			dbErr = s.db.Close()
		}
	}()

	select {
	case <-done:
		return dbErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

// SupportsOutpointOnlySpend reports true: the SQL store honours the below-checkpoint
// outpoint-only fast path (SkipExtendedInputs on Create, SkipUTXOHashCheck on Spend).
func (s *Store) SupportsOutpointOnlySpend() bool { return true }

// SupportsCreateFirst returns false: the SQL store ignores CreateOptions.Creating,
// so SpendAndCreate keeps spend-first order.
func (s *Store) SupportsCreateFirst() bool { return false }

// FinalizeTransaction is a no-op: the SQL store has no tentative-create state.
func (s *Store) FinalizeTransaction(ctx context.Context, tx *bt.Tx, attempt, lease []byte) error {
	return nil
}

// QueryStaleCreatingTxs returns nothing: the SQL store has no tentative-create state.
func (s *Store) QueryStaleCreatingTxs(ctx context.Context, unminedSinceBefore uint32, limit int) ([]chainhash.Hash, error) {
	return nil, nil
}

// QueryCreatingTxsInRange returns nothing: the SQL store has no tentative-create state.
func (s *Store) QueryCreatingTxsInRange(ctx context.Context, from, before uint32) ([]utxo.CreatingTx, error) {
	return nil, nil
}

// wrapDriverFault makes an error that leaves an exported method a storage error when it carries no
// teranode code, or only the generic one: a database/sql or driver fault (a closed pool, a dropped
// connection, a failed commit) or the pool's open circuit breaker. Callers read a storage error as
// a local fault to retry later. Bare, the legacy sync read a closed database as a verdict on the
// block and dropped a good one. Context errors, transient codes and specific codes pass unchanged,
// and so does ERR_UNKNOWN: the store sets it only on a recovered Spend panic, which a retry repeats.
// It runs only at the exit, so the store's own classifiers (isLockError, classifyInsertError,
// pgCreateMayHaveCommitted, usql's retry check) still see the driver's typed error.
func wrapDriverFault(err *error) {
	e := *err
	if e == nil || errors.IsContextError(e) || errors.IsTransientLocalError(e) {
		return
	}

	var coded *errors.Error
	if errors.As(e, &coded) && coded.Code() != errors.ERR_ERROR {
		return
	}

	*err = errors.NewStorageError("utxo store database fault", e)
}

// Health checks the database connection and returns status information.
func (s *Store) Health(ctx context.Context, checkLiveness bool) (_ int, _ string, err error) {
	defer wrapDriverFault(&err)

	details := fmt.Sprintf("SQL Engine is %s", s.engine)

	var num int

	err = s.db.QueryRowContext(ctx, "SELECT 1").Scan(&num)
	if err != nil {
		return http.StatusServiceUnavailable, details, err
	}

	return http.StatusOK, details, nil
}

// Create stores a new transaction's outputs as UTXOs.
// For coinbase transactions, it sets the maturity period to 100 blocks.
func (s *Store) Create(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (txMeta *meta.Data, err error) {
	defer wrapDriverFault(&err)

	options := &utxo.CreateOptions{}
	for _, opt := range opts {
		opt(options)
	}

	position, takeErr := s.Take(ctx, options)
	if takeErr != nil {
		return nil, takeErr
	}

	// A position this call took from the source is its own to record if the create fails, and to
	// return for reuse when the create was refused in a way markRefusedCreate proves wrote nothing.
	// A caller that stopped waiting for the batcher gets a context error while the batch may still
	// write the record, and LaneBurnReason says so. A position the caller named is the caller's.
	if utxo.TookLanePosition(options.LanePosition, position) {
		defer func() {
			s.BurnCreateLanePosition(options, position, err, nil)

			if err != nil {
				s.ReturnLanePosition(position, utxo.LaneReturnExists, utxo.LanePositionUnwritten(err))
			}
		}()
	}

	options.LanePosition = position

	// The record is written with position as its lane_position, and the caller reads it back from
	// the metadata returned, as from the other stores.
	defer func() {
		if err == nil && txMeta != nil && lane.Valid(position) {
			txMeta.LanePosition = position
		}
	}()

	ctx, _, deferFn := tracing.Tracer("utxo").Start(ctx, "sql:Create")
	defer deferFn()

	// Postgres with createBatcher: enqueue and wait for batch callback
	if s.createBatcher != nil {
		txMeta, err = s.createBatched(ctx, tx, blockHeight, options)
		return txMeta, markRefusedCreate(err, false)
	}

	// An attempt whose outcome is unknown, or that failed after its record committed, may have
	// written this position, and then a later attempt's ErrTxExists is this create's own record.
	mayHaveCommitted := false

	// Try the operation with retry logic for lock errors
	for attempt := 0; attempt <= 3; attempt++ {
		txMeta, err = s.createWithRetry(ctx, tx, blockHeight, options)

		// If no error or not a lock error, return immediately
		if err == nil || !isLockError(err) {
			return txMeta, markRefusedCreate(err, mayHaveCommitted)
		}

		_, committed := err.(*createCommittedError)
		mayHaveCommitted = mayHaveCommitted || committed || utxo.IsCreateOutcomeUnknown(err)

		// For lock errors, retry with backoff
		if attempt < 3 {
			backoff := time.Duration(100<<attempt) * time.Millisecond // 100ms, 200ms, 400ms
			s.logger.Warnf("Database lock error during create (attempt %d): %v, retrying in %v", attempt+1, err, backoff)

			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(backoff):
				// Continue to next attempt
			}
		}
	}

	return txMeta, err
}

// markRefusedCreate marks err as proof that the create wrote no record carrying its lane position
// (utxo.MarkLanePositionUnwritten) when it is ErrTxExists and no earlier attempt of the create may
// have committed. Such a refusal proves it: the per-statement path meets the unique violation, or
// the duplicate in a child table, inside its database transaction and rolls it back, and the CTE
// paths, single and batched, insert with ON CONFLICT DO NOTHING and gate the inputs, outputs and
// block ids on the transaction row they inserted, so a refused create writes no row carrying its
// lane position. The batch's later conflict-link write can still add a parent's link for a refused
// conflicting create, but that table has no lane position. A retry after an attempt that may have
// committed can meet this create's own record, which carries the position, so its ErrTxExists is
// left unmarked.
func markRefusedCreate(err error, mayHaveCommitted bool) error {
	if mayHaveCommitted || !errors.Is(err, errors.ErrTxExists) {
		return err
	}

	return utxo.MarkLanePositionUnwritten(err)
}

// createBatched enqueues a Create request into the createBatcher for bulk processing.
// Mirrors aerospike/create.go storeBatcher.Put pattern.
func (s *Store) createBatched(ctx context.Context, tx *bt.Tx, blockHeight uint32, options *utxo.CreateOptions) (*meta.Data, error) {
	done := make(chan batchCreateResult, 1)
	s.createBatcher.PutCtx(ctx, &batchCreateItem{
		tx:          tx,
		blockHeight: blockHeight,
		options:     options,
		done:        done,
	})

	select {
	case result := <-done:
		return result.Data, result.Err
	case <-ctx.Done():
		s.logger.Warnf("[createBatched] context cancelled while waiting for batcher result — tx may or may not be created")
		return nil, ctx.Err()
	}
}

func (s *Store) createWithRetry(ctx context.Context, tx *bt.Tx, blockHeight uint32, options *utxo.CreateOptions) (*meta.Data, error) {
	var txMeta *meta.Data
	var err error
	if options.SkipExtendedInputs {
		txMeta, err = util.TxMetaDataFromTxNoFee(tx)
	} else {
		txMeta, err = util.TxMetaDataFromTx(tx)
	}
	if err != nil {
		return nil, errors.NewProcessingError("failed to get tx meta data", err)
	}

	if options.Conflicting {
		txMeta.Conflicting = true
	}

	if options.Locked {
		txMeta.Locked = true
	}

	var unminedSince interface{} = nil // Use nil for mined transactions
	if len(options.MinedBlockInfos) == 0 {
		unminedSince = blockHeight // Set UnminedSince only for unmined transactions
	}

	var txHash *chainhash.Hash
	if options.TxID != nil {
		txHash = options.TxID
	} else {
		txHash = tx.TxIDChainHash()
	}

	isCoinbase := tx.IsCoinbase()
	if options.IsCoinbase != nil {
		isCoinbase = *options.IsCoinbase
	}

	// Postgres with batching: single-CTE with UNNEST arrays — one round-trip, auto-atomic
	if s.settings.UtxoStore.BatchSQLOperations && s.engine == "postgres" {
		return s.createCTE(ctx, tx, blockHeight, options, txHash, txMeta, isCoinbase, unminedSince)
	}

	// A transaction created already-mined with no spendable outputs (e.g. an
	// OP_RETURN-only data carrier) can never be spent and never passes through
	// setMined, so it would otherwise never be assigned a delete_at_height and
	// would be retained forever. Expire it after the retention window. NULL for
	// any other transaction.
	deleteAtHeight := s.unspendableMinedTxDAH(tx, blockHeight, options)

	// Insert the transaction row...
	q := `
		INSERT INTO transactions (
		 hash
		,version
		,lock_time
		,fee
		,size_in_bytes
		,coinbase
		,frozen
		,conflicting
		,locked
		,unmined_since
		,delete_at_height
	  ) VALUES (
		 $1
		,$2
		,$3
		,$4
		,$5
		,$6
		,$7
		,$8
		,$9
		,$10
		,$11
		)
		RETURNING id
	`

	// Create a database transaction
	txn, err := s.db.Begin()
	if err != nil {
		return nil, err
	}

	defer func() {
		_ = txn.Rollback()
	}()

	var transactionID int

	// A lane position is written in this same INSERT. Without one this is the statement and the call
	// that ran before the column existed, so a record with none allocates what it always did.
	if options.LanePosition == lane.None {
		err = txn.QueryRowContext(ctx, q, txHash[:], tx.Version, tx.LockTime, txMeta.Fee, txMeta.SizeInBytes,
			isCoinbase, options.Frozen, options.Conflicting, options.Locked, unminedSince, deleteAtHeight,
		).Scan(&transactionID)
	} else {
		err = txn.QueryRowContext(ctx, insertTransactionWithLanePositionSQL, txHash[:], tx.Version, tx.LockTime, txMeta.Fee, txMeta.SizeInBytes,
			isCoinbase, options.Frozen, options.Conflicting, options.Locked, unminedSince, deleteAtHeight,
			lane.ToSigned(options.LanePosition),
		).Scan(&transactionID)
	}

	if err != nil {
		if pgErr := asPgUniqueViolation(err); pgErr != nil {
			return nil, errors.NewTxExistsError("Transaction already exists in postgres store (coinbase=%v):", tx.IsCoinbase(), err)
		} else if sqliteErr, ok := err.(*sqlite.Error); ok && sqliteErr.Code() == sqlite3.SQLITE_CONSTRAINT_UNIQUE {
			return nil, errors.NewTxExistsError("Transaction already exists in sqlite store (coinbase=%v):", tx.IsCoinbase(), sqliteErr)
		}

		return nil, errors.NewStorageError("Failed to insert transaction", err)
	}

	// Insert inputs, outputs, and block_ids — use batched or per-row depending on setting
	if s.settings.UtxoStore.BatchSQLOperations {
		if err = s.createInputsBatched(ctx, txn, transactionID, tx, options.SkipExtendedInputs); err != nil {
			return nil, err
		}
		if err = s.createOutputsBatched(ctx, txn, transactionID, txHash, tx, isCoinbase, blockHeight); err != nil {
			return nil, err
		}
		if len(options.MinedBlockInfos) > 0 {
			if err = s.createBlockIDsBatched(ctx, txn, transactionID, options.MinedBlockInfos); err != nil {
				return nil, err
			}
		}
	} else {
		if err = s.createInputsPerRow(ctx, txn, transactionID, tx, options.SkipExtendedInputs); err != nil {
			return nil, err
		}
		if err = s.createOutputsPerRow(ctx, txn, transactionID, txHash, tx, isCoinbase, blockHeight); err != nil {
			return nil, err
		}
		if len(options.MinedBlockInfos) > 0 {
			if err = s.createBlockIDsPerRow(ctx, txn, transactionID, options.MinedBlockInfos); err != nil {
				return nil, err
			}
		}
	}

	if txMeta.Conflicting {
		if err = s.updateParentConflictingChildren(ctx, transactionID, parentHashesOf(tx), txn); err != nil {
			return nil, err
		}
	}

	if err = txn.Commit(); err != nil {
		if s.engine == string(util.Postgres) && pgCreateMayHaveCommitted(err) {
			return nil, utxo.MarkCreateOutcomeUnknown(errors.NewStorageError("failed to commit the create", err))
		}

		return nil, err
	}

	return txMeta, nil
}

// insertTransactionWithLanePositionSQL is the plain transaction-row INSERT of
// createWithRetry with lane_position as $12. It is used only for a record that
// has a lane position; otherwise the original statement runs unchanged.
const insertTransactionWithLanePositionSQL = `
	INSERT INTO transactions (
	 hash
	,version
	,lock_time
	,fee
	,size_in_bytes
	,coinbase
	,frozen
	,conflicting
	,locked
	,unmined_since
	,delete_at_height
	,lane_position
  ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
	RETURNING id
`

// pgCreateMayHaveCommitted reports whether a Postgres create write that failed
// with cause may still have committed. A pgx batch runs as one implicit
// transaction, and only br.Close, reading the batch to its end, confirms the
// commit, so a create that reported its row inserted is not known committed
// before then. Two
// failures are certain: an error the server reported, which rolls the
// transaction back, and one pgconn says happened before anything was sent. Any
// other failure, a dropped connection or a lost reply, can come after the
// commit. utxo.SequentialSpendAndCreate unspends the inputs of a create that
// failed for certain, and doing that for a create that committed leaves a
// stored transaction with live inputs that nothing heals.
func pgCreateMayHaveCommitted(cause error) bool {
	var pgErr *pgconn.PgError

	return !errors.As(cause, &pgErr) && !pgconn.SafeToRetry(cause)
}

// pgCreateError wraps cause, the failure of a batched Postgres create, as a
// storage error, marked outcome-unknown when pgCreateMayHaveCommitted says the
// create may have committed, so the spends stay, as for a context error, until
// a repeat of the write finds the record or creates it.
func pgCreateError(msg string, cause error) error {
	err := errors.NewStorageError(msg, cause)
	if pgCreateMayHaveCommitted(cause) {
		return utxo.MarkCreateOutcomeUnknown(err)
	}

	return err
}

// unspendableMinedTxDAH returns the delete_at_height to assign at creation time
// for a transaction that is created already-mined and has no spendable outputs
// (e.g. an OP_RETURN-only data-carrier transaction), or nil otherwise.
//
// Such a transaction can never be spent, so it never transitions to "all spent"
// via the spend path, and because it is created already-mined (the block
// validation / catchup path) it also bypasses setMined - the other place that
// assigns a delete_at_height. Without this it would never be eligible for
// pruning and would be retained forever; we only want truly spendable outputs
// retained indefinitely. Returns nil (SQL NULL) for transactions that must not
// be expired at creation: unmined, conflicting (handled separately), retention
// disabled, or having at least one spendable output (those are expired via the
// spend path once their spendable outputs are gone).
func (s *Store) unspendableMinedTxDAH(tx *bt.Tx, blockHeight uint32, options *utxo.CreateOptions) interface{} {
	if options.Conflicting || len(options.MinedBlockInfos) == 0 {
		return nil
	}

	retention := s.settings.GetUtxoStoreSpentDeleteRetention()
	if retention == 0 {
		return nil
	}

	for _, output := range tx.Outputs {
		if output != nil && utxo.ShouldStoreOutputAsUTXO(output, blockHeight, s.settings.ChainCfgParams.GenesisActivationHeight) {
			return nil
		}
	}

	return int64(blockHeight) + int64(retention)
}

// outputUnspendable is the outputs.unspendable value for output. ShouldStoreOutputAsUTXO
// decides by the height of the block that mines the output's transaction, which an unmined
// transaction does not have yet, so the column records the answer for both eras:
//   - NULL: the output is in the UTXO set whichever era mines it.
//   - true: it never is (OP_FALSE OP_RETURN).
//   - false: it is only when mined from Genesis on (a bare OP_RETURN, or a locking script
//     over the pre-Genesis size cap).
//
// inUTXOSetSQL resolves false from the transaction's block heights when a DAH check runs.
func outputUnspendable(output *bt.Output, genesisActivationHeight uint32) *bool {
	var unspendable bool

	if !utxo.ShouldStoreOutputAsUTXO(output, genesisActivationHeight, genesisActivationHeight) {
		unspendable = true
		return &unspendable
	}

	if genesisActivationHeight > 0 && !utxo.ShouldStoreOutputAsUTXO(output, genesisActivationHeight-1, genesisActivationHeight) {
		return &unspendable
	}

	return nil
}

// unspendableColumnValue is outputUnspendable as a statement argument.
func (s *Store) unspendableColumnValue(output *bt.Output) interface{} {
	if v := outputUnspendable(output, s.settings.ChainCfgParams.GenesisActivationHeight); v != nil {
		return *v
	}

	return nil
}

// inUTXOSetSQL is the condition, on an outputs row aliased o, that ShouldStoreOutputAsUTXO
// keeps the output at the height of the highest block that mined its transaction. The DAH
// checks count only unspent outputs that meet it, so an output left out of the UTXO set does
// not keep its transaction from being pruned. With no block, or blocks on both sides of
// Genesis, an output that depends on the era counts as kept: the transaction is then not
// pruned on its account, which is safe, where a wrong guess the other way deletes a UTXO.
// The Genesis height is read on every call, so a false output is judged against the current
// setting. The column itself is set at create and never recomputed: an era-dependent output (a bare
// OP_RETURN) created while the Genesis height was 0 stays NULL, kept in every era, whatever
// the setting says later.
func (s *Store) inUTXOSetSQL() string {
	return fmt.Sprintf(`(o.unspendable IS NULL OR (NOT o.unspendable AND COALESCE(
		(SELECT MAX(gb.block_height) FROM block_ids gb WHERE gb.transaction_id = o.transaction_id) >= %d, TRUE)))`,
		s.settings.ChainCfgParams.GenesisActivationHeight)
}

// createInputsBatched inserts all transaction inputs in chunked multi-value INSERTs.
// When skipExtended is true, previous_tx_satoshis is written as 0 and previous_tx_script as nil,
// while the outpoint columns (previous_transaction_hash, previous_tx_idx) are always retained.
func (s *Store) createInputsBatched(ctx context.Context, txn *sql.Tx, transactionID int, tx *bt.Tx, skipExtended bool) error {
	if len(tx.Inputs) == 0 {
		return nil
	}

	const colsPerRow = 8
	const maxRowsPerChunk = maxPostgresParams / colsPerRow
	baseSQL := `INSERT INTO inputs (transaction_id,idx,previous_transaction_hash,previous_tx_idx,previous_tx_satoshis,previous_tx_script,unlocking_script,sequence_number) VALUES `

	for chunkStart := 0; chunkStart < len(tx.Inputs); chunkStart += maxRowsPerChunk {
		chunkEnd := chunkStart + maxRowsPerChunk
		if chunkEnd > len(tx.Inputs) {
			chunkEnd = len(tx.Inputs)
		}
		chunkSize := chunkEnd - chunkStart

		q := buildMultiValueInsert(baseSQL, colsPerRow, chunkSize, 1)
		args := make([]interface{}, 0, chunkSize*colsPerRow)
		for i := chunkStart; i < chunkEnd; i++ {
			input := tx.Inputs[i]
			var prevSats uint64
			var prevScript *bscript.Script
			if !skipExtended {
				prevSats = input.PreviousTxSatoshis
				prevScript = input.PreviousTxScript
			}
			args = append(args,
				transactionID,
				i,
				input.PreviousTxIDChainHash()[:],
				input.PreviousTxOutIndex,
				prevSats,
				prevScript,
				input.UnlockingScript,
				input.SequenceNumber,
			)
		}

		if _, err := txn.ExecContext(ctx, q, args...); err != nil {
			return classifyInsertError(err, tx.IsCoinbase(), "input")
		}
	}
	return nil
}

// createOutputsBatched inserts all transaction outputs in chunked multi-value INSERTs.
func (s *Store) createOutputsBatched(ctx context.Context, txn *sql.Tx, transactionID int, txHash *chainhash.Hash, tx *bt.Tx, isCoinbase bool, blockHeight uint32) error {
	// Collect non-nil outputs with their original indices
	type outputEntry struct {
		index  int
		output *bt.Output
	}
	outputs := make([]outputEntry, 0, len(tx.Outputs))
	for i, output := range tx.Outputs {
		if output != nil {
			outputs = append(outputs, outputEntry{index: i, output: output})
		}
	}
	if len(outputs) == 0 {
		return nil
	}

	var coinbaseSpendingHeight uint32
	if isCoinbase {
		coinbaseSpendingHeight = blockHeight + uint32(s.settings.ChainCfgParams.CoinbaseMaturity)
	}

	const colsPerRow = 8
	const maxRowsPerChunk = maxPostgresParams / colsPerRow
	baseSQL := `INSERT INTO outputs (transaction_id,idx,locking_script,satoshis,coinbase_spending_height,utxo_hash,spending_data,unspendable) VALUES `

	for chunkStart := 0; chunkStart < len(outputs); chunkStart += maxRowsPerChunk {
		chunkEnd := chunkStart + maxRowsPerChunk
		if chunkEnd > len(outputs) {
			chunkEnd = len(outputs)
		}
		chunkSize := chunkEnd - chunkStart

		q := buildMultiValueInsert(baseSQL, colsPerRow, chunkSize, 1)
		args := make([]interface{}, 0, chunkSize*colsPerRow)
		for _, entry := range outputs[chunkStart:chunkEnd] {
			iUint32, err := safeconversion.IntToUint32(entry.index)
			if err != nil {
				return err
			}

			utxoHash, err := util.UTXOHashFromOutput(txHash, entry.output, iUint32)
			if err != nil {
				return err
			}

			args = append(args,
				transactionID,
				entry.index,
				entry.output.LockingScript,
				entry.output.Satoshis,
				coinbaseSpendingHeight,
				utxoHash[:],
				nil,
				s.unspendableColumnValue(entry.output),
			)
		}

		if _, err := txn.ExecContext(ctx, q, args...); err != nil {
			return classifyInsertError(err, tx.IsCoinbase(), "output")
		}
	}
	return nil
}

// createBlockIDsBatched inserts all block_ids in chunked multi-value INSERTs.
func (s *Store) createBlockIDsBatched(ctx context.Context, txn *sql.Tx, transactionID int, blockInfos []utxo.MinedBlockInfo) error {
	const colsPerRow = 4
	const maxRowsPerChunk = maxPostgresParams / colsPerRow
	baseSQL := `INSERT INTO block_ids (transaction_id,block_id,block_height,subtree_idx) VALUES `

	for chunkStart := 0; chunkStart < len(blockInfos); chunkStart += maxRowsPerChunk {
		chunkEnd := chunkStart + maxRowsPerChunk
		if chunkEnd > len(blockInfos) {
			chunkEnd = len(blockInfos)
		}
		chunk := blockInfos[chunkStart:chunkEnd]

		q := buildMultiValueInsert(baseSQL, colsPerRow, len(chunk), 1)
		args := make([]interface{}, 0, len(chunk)*colsPerRow)
		for _, blockMeta := range chunk {
			args = append(args, transactionID, blockMeta.BlockID, blockMeta.BlockHeight, blockMeta.SubtreeIdx)
		}

		if _, err := txn.ExecContext(ctx, q, args...); err != nil {
			return classifyInsertError(err, false, "block_ids")
		}
	}
	return nil
}

// createCTESQL is the single CTE statement that inserts a transaction + all its inputs,
// outputs, and block_ids in one round-trip. UNNEST with array parameters means the SQL
// string is always identical regardless of transaction size — perfect for statement caching.
// Parameters: $1-$10 = transaction scalars, $11-$17 = input arrays, $18-$22 = output arrays,
// $23-$25 = block_id arrays, $26 = delete_at_height, $27 = the outputs' unspendable flags.
const createCTESQL = `
WITH new_tx AS (
	INSERT INTO transactions (hash,version,lock_time,fee,size_in_bytes,coinbase,frozen,conflicting,locked,unmined_since,delete_at_height)
	VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$26)
	ON CONFLICT (hash) DO NOTHING
	RETURNING id
), ins_inputs AS (
	INSERT INTO inputs (transaction_id,idx,previous_transaction_hash,previous_tx_idx,previous_tx_satoshis,previous_tx_script,unlocking_script,sequence_number)
	SELECT new_tx.id, u.idx, u.prev_hash, u.prev_idx, u.prev_satoshis, u.prev_script, u.unlock_script, u.seq_num
	FROM new_tx, UNNEST($11::int[],$12::bytea[],$13::int[],$14::bigint[],$15::bytea[],$16::bytea[],$17::bigint[])
		AS u(idx, prev_hash, prev_idx, prev_satoshis, prev_script, unlock_script, seq_num)
), ins_outputs AS (
	INSERT INTO outputs (transaction_id,idx,locking_script,satoshis,coinbase_spending_height,utxo_hash,spending_data,unspendable)
	SELECT new_tx.id, u.idx, u.locking_script, u.satoshis, u.csh, u.utxo_hash, NULL, u.unspendable
	FROM new_tx, UNNEST($18::int[],$19::bytea[],$20::bigint[],$21::int[],$22::bytea[],$27::boolean[])
		AS u(idx, locking_script, satoshis, csh, utxo_hash, unspendable)
), ins_block_ids AS (
	INSERT INTO block_ids (transaction_id,block_id,block_height,subtree_idx)
	SELECT new_tx.id, u.block_id, u.block_height, u.subtree_idx
	FROM new_tx, UNNEST($23::bigint[],$24::int[],$25::int[])
		AS u(block_id, block_height, subtree_idx)
)
SELECT id FROM new_tx
`

// createCTEWithLanePositionSQL is createCTESQL with lane_position as $28. It is
// used only for a record that carries a lane position; every other record runs
// createCTESQL unchanged, so the common statement and its argument list do not
// grow for callers that do not use lane positions.
var createCTEWithLanePositionSQL = withLanePositionColumn(createCTESQL)

func withLanePositionColumn(stmt string) string {
	out := strings.Replace(stmt, "unmined_since,delete_at_height)", "unmined_since,delete_at_height,lane_position)", 1)
	out = strings.Replace(out, "$10,$26)", "$10,$26,$28)", 1)

	if strings.Count(out, "lane_position") != 1 || strings.Count(out, "$28") != 1 {
		panic("createCTESQL changed shape: cannot add lane_position")
	}

	return out
}

// createCTEStatement returns the CTE statement for a record and how many arguments it takes: 27
// without a lane position, 28 with one, so the arguments are sized once for what the record needs.
func createCTEStatement(position uint64) (string, int) {
	if position == lane.None {
		return createCTESQL, 27
	}

	return createCTEWithLanePositionSQL, 28
}

// createCTE executes a single CTE statement with UNNEST arrays to insert a transaction
// and all its inputs/outputs/block_ids in one network round-trip (postgres only).
// No explicit transaction needed — a single statement is auto-atomic.
func (s *Store) createCTE(ctx context.Context, btTx *bt.Tx, blockHeight uint32, options *utxo.CreateOptions, txHash *chainhash.Hash, txMeta *meta.Data, isCoinbase bool, unminedSince interface{}) (*meta.Data, error) {
	// Build array parameters for UNNEST
	inpArrs := buildInputArrays(btTx, options.SkipExtendedInputs)
	outArrs, err := buildOutputArrays(s.settings, txHash, btTx, isCoinbase, blockHeight)
	if err != nil {
		return nil, err
	}
	blkArrs := buildBlockIDArrays(options.MinedBlockInfos)

	// Execute single CTE — one round-trip, auto-atomic
	sqlConn, err := s.db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer sqlConn.Close()

	var inserted bool
	err = sqlConn.Raw(func(driverConn interface{}) error {
		pgxConn := driverConn.(*stdlib.Conn).Conn()
		stmt, argCount := createCTEStatement(options.LanePosition)
		args := append(make([]any, 0, argCount),
			// $1-$10: transaction scalars
			txHash[:], btTx.Version, btTx.LockTime, txMeta.Fee, txMeta.SizeInBytes,
			isCoinbase, options.Frozen, options.Conflicting, options.Locked, unminedSince,
			// $11-$17: input arrays
			inpArrs.idx, inpArrs.prevHash, inpArrs.prevIdx,
			inpArrs.prevSatoshis, inpArrs.prevScript,
			inpArrs.unlockScript, inpArrs.seqNum,
			// $18-$22: output arrays
			outArrs.idx, outArrs.lockingScript, outArrs.satoshis,
			outArrs.coinbaseSpendingHeight, outArrs.utxoHash,
			// $23-$25: block_id arrays
			blkArrs.blockID, blkArrs.blockHeight, blkArrs.subtreeIdx,
			// $26: delete_at_height for a mined tx with no spendable outputs
			s.unspendableMinedTxDAH(btTx, blockHeight, options),
			// $27: the outputs' unspendable flags
			outArrs.unspendable,
		)
		if options.LanePosition != lane.None {
			args = append(args, lane.ToSigned(options.LanePosition))
		}

		rows, execErr := pgxConn.Query(ctx, stmt, args...)
		if execErr != nil {
			return execErr
		}
		inserted = rows.Next() // true if new_tx returned a row

		// The row arrives before the commit: the statement commits after
		// sending its rows, and only the reply's end confirms it, so the
		// connection can drop between the row and the commit. Close reads the
		// reply to its end and records that error, so Err is read after Close.
		rows.Close()

		return rows.Err()
	})
	if err != nil {
		// The statement auto-commits, so a connection lost after it was sent
		// can follow the commit.
		return nil, pgCreateError("Failed to create UTXO", err)
	}
	if !inserted {
		return nil, errors.NewTxExistsError("Transaction already exists in postgres store (coinbase=%v):", isCoinbase)
	}

	// Handle conflicting children (rare path — separate round-trip only when needed)
	if txMeta.Conflicting {
		if conflictingChildrenFault != nil {
			err = conflictingChildrenFault()
		} else {
			err = s.insertConflictingChildrenPgx(ctx, btTx, txHash)
		}

		if err != nil {
			// The record and its lane position are committed; see createCommittedError.
			return nil, &createCommittedError{err}
		}
	}

	return txMeta, nil
}

// conflictingChildrenFault, when set, replaces createCTE's conflicting-children write with its
// error. A test hook; nil in production.
var conflictingChildrenFault func() error

// createCommittedError is an error from the part of a create that runs after the record committed:
// createCTE's conflicting-children write, a transaction of its own. Create may retry it as a lock
// error, and the retry then meets this create's own record, so a later ErrTxExists proves nothing
// about the lane position. It wraps the error unchanged.
type createCommittedError struct{ err error }

func (e *createCommittedError) Error() string { return e.err.Error() }

func (e *createCommittedError) Unwrap() error { return e.err }

// inputArrayParams holds parallel arrays for UNNEST input insertion.
type inputArrayParams struct {
	idx          []int32
	prevHash     [][]byte
	prevIdx      []int32
	prevSatoshis []int64
	prevScript   [][]byte
	unlockScript [][]byte
	seqNum       []int64 // uint32 can exceed int32 max (0xFFFFFFFF)
}

// buildInputArrays packs transaction inputs into parallel arrays for UNNEST.
// When skipExtended is true, prevSatoshis is written as 0 and prevScript as nil,
// while the outpoint columns (prevHash, prevIdx) are always retained.
func buildInputArrays(btTx *bt.Tx, skipExtended bool) inputArrayParams {
	n := len(btTx.Inputs)
	if n == 0 {
		return inputArrayParams{}
	}
	p := inputArrayParams{
		idx:          make([]int32, n),
		prevHash:     make([][]byte, n),
		prevIdx:      make([]int32, n),
		prevSatoshis: make([]int64, n),
		prevScript:   make([][]byte, n),
		unlockScript: make([][]byte, n),
		seqNum:       make([]int64, n),
	}
	for i, input := range btTx.Inputs {
		p.idx[i] = int32(i)
		p.prevHash[i] = input.PreviousTxIDChainHash()[:] // outpoint always retained
		p.prevIdx[i] = int32(input.PreviousTxOutIndex)
		if !skipExtended {
			p.prevSatoshis[i] = int64(input.PreviousTxSatoshis)
			if input.PreviousTxScript != nil {
				p.prevScript[i] = []byte(*input.PreviousTxScript)
			}
		}
		if input.UnlockingScript != nil {
			p.unlockScript[i] = []byte(*input.UnlockingScript)
		}
		p.seqNum[i] = int64(input.SequenceNumber)
	}
	return p
}

// outputArrayParams holds parallel arrays for UNNEST output insertion.
type outputArrayParams struct {
	idx                    []int32
	lockingScript          [][]byte
	satoshis               []int64
	coinbaseSpendingHeight []int32
	utxoHash               [][]byte
	unspendable            []*bool
}

// buildOutputArrays packs transaction outputs into parallel arrays for UNNEST.
func buildOutputArrays(s *settings.Settings, txHash *chainhash.Hash, btTx *bt.Tx, isCoinbase bool, blockHeight uint32) (outputArrayParams, error) {
	// Count non-nil outputs
	count := 0
	for _, output := range btTx.Outputs {
		if output != nil {
			count++
		}
	}
	if count == 0 {
		return outputArrayParams{}, nil
	}

	var coinbaseSpendingHeight uint32
	if isCoinbase {
		coinbaseSpendingHeight = blockHeight + uint32(s.ChainCfgParams.CoinbaseMaturity)
	}

	p := outputArrayParams{
		idx:                    make([]int32, 0, count),
		lockingScript:          make([][]byte, 0, count),
		satoshis:               make([]int64, 0, count),
		coinbaseSpendingHeight: make([]int32, 0, count),
		utxoHash:               make([][]byte, 0, count),
		unspendable:            make([]*bool, 0, count),
	}
	for i, output := range btTx.Outputs {
		if output == nil {
			continue
		}
		iUint32, err := safeconversion.IntToUint32(i)
		if err != nil {
			return outputArrayParams{}, err
		}
		utxoHash, err := util.UTXOHashFromOutput(txHash, output, iUint32)
		if err != nil {
			return outputArrayParams{}, err
		}
		p.idx = append(p.idx, int32(i))
		if output.LockingScript != nil {
			p.lockingScript = append(p.lockingScript, []byte(*output.LockingScript))
		} else {
			p.lockingScript = append(p.lockingScript, nil)
		}
		p.satoshis = append(p.satoshis, int64(output.Satoshis))
		p.coinbaseSpendingHeight = append(p.coinbaseSpendingHeight, int32(coinbaseSpendingHeight))
		p.utxoHash = append(p.utxoHash, utxoHash[:])
		p.unspendable = append(p.unspendable, outputUnspendable(output, s.ChainCfgParams.GenesisActivationHeight))
	}
	return p, nil
}

// blockIDArrayParams holds parallel arrays for UNNEST block_id insertion.
type blockIDArrayParams struct {
	blockID     []int64
	blockHeight []int32
	subtreeIdx  []int32
}

// buildBlockIDArrays packs block info into parallel arrays for UNNEST.
func buildBlockIDArrays(blockInfos []utxo.MinedBlockInfo) blockIDArrayParams {
	n := len(blockInfos)
	if n == 0 {
		return blockIDArrayParams{}
	}
	p := blockIDArrayParams{
		blockID:     make([]int64, n),
		blockHeight: make([]int32, n),
		subtreeIdx:  make([]int32, n),
	}
	for i, info := range blockInfos {
		p.blockID[i] = int64(info.BlockID)
		p.blockHeight[i] = int32(info.BlockHeight)
		p.subtreeIdx[i] = int32(info.SubtreeIdx)
	}
	return p
}

// insertConflictingChildrenPgx inserts conflicting_children entries using pgx SendBatch.
// Only called for conflicting transactions (rare path).
func (s *Store) insertConflictingChildrenPgx(ctx context.Context, btTx *bt.Tx, txHash *chainhash.Hash) error {
	sqlConn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer sqlConn.Close()

	return sqlConn.Raw(func(driverConn interface{}) error {
		pgxConn := driverConn.(*stdlib.Conn).Conn()

		pgxTx, txErr := pgxConn.Begin(ctx)
		if txErr != nil {
			return txErr
		}
		defer pgxTx.Rollback(ctx) //nolint:errcheck

		var childTxID int
		if err := pgxTx.QueryRow(ctx, `SELECT id FROM transactions WHERE hash = $1`, txHash[:]).Scan(&childTxID); err != nil {
			return errors.NewStorageError("Failed to find transaction for conflicting children", err)
		}

		batch := &pgx.Batch{}
		q := `INSERT INTO conflicting_children (transaction_id, child_transaction_id) VALUES ((SELECT id FROM transactions WHERE hash = $1), $2) ON CONFLICT DO NOTHING`
		for _, input := range btTx.Inputs {
			batch.Queue(q, input.PreviousTxIDChainHash()[:], childTxID)
		}
		br := pgxTx.SendBatch(ctx, batch)
		if batchErr := br.Close(); batchErr != nil {
			return errors.NewStorageError("Failed to insert conflicting_children", batchErr)
		}
		return pgxTx.Commit(ctx)
	})
}

// preparedCreate holds pre-computed data for one item in a create batch.
type preparedCreate struct {
	txHash       *chainhash.Hash
	txMeta       *meta.Data
	isCoinbase   bool
	unminedSince interface{}
	inpArrs      inputArrayParams
	outArrs      outputArrayParams
	blkArrs      blockIDArrayParams
}

// sendCreateBatch is the batcher callback that processes a batch of Create operations
// in a single pgx.SendBatch — N CTEs in one network flush.
// Mirrors aerospike/create.go sendStoreBatch.
func (s *Store) sendCreateBatch(batch []*batchCreateItem) {
	// Phase 1: Pre-compute all array parameters (CPU only, no DB)
	prepared := make([]preparedCreate, len(batch))
	for i, item := range batch {
		var txMeta *meta.Data
		var err error
		if item.options.SkipExtendedInputs {
			txMeta, err = util.TxMetaDataFromTxNoFee(item.tx)
		} else {
			txMeta, err = util.TxMetaDataFromTx(item.tx)
		}
		if err != nil {
			item.done <- batchCreateResult{Err: errors.NewProcessingError("failed to get tx meta data", err)}
			continue
		}

		if item.options.Conflicting {
			txMeta.Conflicting = true
		}
		if item.options.Locked {
			txMeta.Locked = true
		}

		var unminedSince interface{}
		if len(item.options.MinedBlockInfos) == 0 {
			unminedSince = item.blockHeight
		}

		var txHash *chainhash.Hash
		if item.options.TxID != nil {
			txHash = item.options.TxID
		} else {
			txHash = item.tx.TxIDChainHash()
		}

		isCoinbase := item.tx.IsCoinbase()
		if item.options.IsCoinbase != nil {
			isCoinbase = *item.options.IsCoinbase
		}

		inpArrs := buildInputArrays(item.tx, item.options.SkipExtendedInputs)
		outArrs, err := buildOutputArrays(s.settings, txHash, item.tx, isCoinbase, item.blockHeight)
		if err != nil {
			item.done <- batchCreateResult{Err: err}
			continue
		}
		blkArrs := buildBlockIDArrays(item.options.MinedBlockInfos)

		prepared[i] = preparedCreate{
			txHash:       txHash,
			txMeta:       txMeta,
			isCoinbase:   isCoinbase,
			unminedSince: unminedSince,
			inpArrs:      inpArrs,
			outArrs:      outArrs,
			blkArrs:      blkArrs,
		}
	}

	// Count valid items (those without prep errors — they already got their done channel written)
	validIndices := make([]int, 0, len(batch))
	for i := range batch {
		if prepared[i].txHash != nil {
			validIndices = append(validIndices, i)
		}
	}
	if len(validIndices) == 0 {
		return
	}

	// Phase 2: Get one pgx connection, queue all valid CTEs into SendBatch
	sqlConn, err := s.db.Conn(s.ctx)
	if err != nil {
		for _, idx := range validIndices {
			batch[idx].done <- batchCreateResult{Err: errors.NewStorageError("failed to get db connection", err)}
		}
		return
	}
	defer sqlConn.Close()

	connErr := sqlConn.Raw(func(driverConn interface{}) error {
		pgxConn := driverConn.(*stdlib.Conn).Conn()
		pgxBatch := &pgx.Batch{}

		for _, idx := range validIndices {
			p := &prepared[idx]
			item := batch[idx]
			stmt, argCount := createCTEStatement(item.options.LanePosition)
			args := append(make([]any, 0, argCount),
				// $1-$10: transaction scalars
				p.txHash[:], item.tx.Version, item.tx.LockTime,
				p.txMeta.Fee, p.txMeta.SizeInBytes,
				p.isCoinbase, item.options.Frozen, item.options.Conflicting,
				item.options.Locked, p.unminedSince,
				// $11-$17: input arrays
				p.inpArrs.idx, p.inpArrs.prevHash, p.inpArrs.prevIdx,
				p.inpArrs.prevSatoshis, p.inpArrs.prevScript,
				p.inpArrs.unlockScript, p.inpArrs.seqNum,
				// $18-$22: output arrays
				p.outArrs.idx, p.outArrs.lockingScript,
				p.outArrs.satoshis, p.outArrs.coinbaseSpendingHeight,
				p.outArrs.utxoHash,
				// $23-$25: block_id arrays
				p.blkArrs.blockID, p.blkArrs.blockHeight,
				p.blkArrs.subtreeIdx,
				// $26: delete_at_height for a mined tx with no spendable outputs
				s.unspendableMinedTxDAH(item.tx, item.blockHeight, item.options),
				// $27: the outputs' unspendable flags
				p.outArrs.unspendable,
			)
			if item.options.LanePosition != lane.None {
				args = append(args, lane.ToSigned(item.options.LanePosition))
			}

			pgxBatch.Queue(stmt, args...)
		}

		br := pgxConn.SendBatch(s.ctx, pgxBatch)

		// Read results — collect but don't send to callers yet.
		// We must call br.Close() before signalling callers: the batch
		// runs as one implicit transaction, and only br.Close(), reading
		// the batch to its end, confirms that the transaction committed.
		type batchResult struct {
			idx      int
			result   batchCreateResult
			logError bool
		}
		results := make([]batchResult, 0, len(validIndices))

		for _, idx := range validIndices {
			p := &prepared[idx]
			rows, queryErr := br.Query()
			var inserted bool
			if queryErr == nil {
				inserted = rows.Next() // true if new_tx returned a row (insert succeeded)
				if err := rows.Err(); err != nil {
					queryErr = err
				}
				rows.Close()
			}
			if queryErr != nil {
				results = append(results, batchResult{idx: idx, result: batchCreateResult{
					Err: pgCreateError("Failed to create UTXO", queryErr),
				}, logError: true})
			} else if !inserted {
				// ON CONFLICT (hash) DO NOTHING — new_tx returned 0 rows, tx already exists
				results = append(results, batchResult{idx: idx, result: batchCreateResult{
					Err: errors.NewTxExistsError("Transaction already exists in postgres store (coinbase=%v)", p.isCoinbase),
				}})
			} else {
				results = append(results, batchResult{idx: idx, result: batchCreateResult{Data: p.txMeta}})
			}
		}

		// Close the batch reader — ensures all pipelined commits are finalized
		// and visible to other connections before callers proceed.
		closeErr := br.Close()
		if closeErr != nil {
			s.logger.Errorf("[sendCreateBatch] error closing batch results: %v", closeErr)
		}

		// Now signal callers — if Close() failed, override successes with errors
		// since the connection may be in an error state and data visibility is uncertain.
		for _, r := range results {
			if closeErr != nil && r.result.Err == nil {
				batch[r.idx].done <- batchCreateResult{
					Err: pgCreateError("batch close failed, results may not be visible", closeErr),
				}
				continue
			}
			if r.logError {
				s.logger.Errorf("[sendCreateBatch] CTE failed for tx %x: %+v", prepared[r.idx].txHash[:], r.result.Err)
			}
			batch[r.idx].done <- r.result
		}

		// Return driver.ErrBadConn so database/sql discards the connection
		// from the pool rather than reusing it, and Phase 3 (conflicting
		// children) does not run on an uncertain state. The actual closeErr
		// is already logged above.
		if closeErr != nil {
			return driver.ErrBadConn
		}
		return nil
	})
	if connErr != nil {
		// Raw callback error — send to any items that haven't received a result yet
		for _, idx := range validIndices {
			select {
			case batch[idx].done <- batchCreateResult{Err: errors.NewStorageError("batch connection error", connErr)}:
			default:
				// already sent a result
			}
		}
		return
	}

	// Phase 3: Handle conflicting children (rare path — separate round-trips only when needed)
	for _, idx := range validIndices {
		p := &prepared[idx]
		if p.txMeta != nil && p.txMeta.Conflicting {
			if conflictErr := s.insertConflictingChildrenPgx(s.ctx, batch[idx].tx, p.txHash); conflictErr != nil {
				s.logger.Warnf("[sendCreateBatch] failed to insert conflicting children for %x: %v", p.txHash[:], conflictErr)
			}
		}
	}
}

// createInputsPerRow inserts transaction inputs one row at a time (original behavior).
// When skipExtended is true, previous_tx_satoshis is written as 0 and previous_tx_script as nil,
// while the outpoint columns (previous_transaction_hash, previous_tx_idx) are always retained.
func (s *Store) createInputsPerRow(ctx context.Context, txn *sql.Tx, transactionID int, tx *bt.Tx, skipExtended bool) error {
	q := `
		INSERT INTO inputs (
		 transaction_id
		,idx
		,previous_transaction_hash
		,previous_tx_idx
		,previous_tx_satoshis
		,previous_tx_script
		,unlocking_script
		,sequence_number
		) VALUES (
     $1
		,$2
		,$3
		,$4
		,$5
		,$6
		,$7
		,$8
		)
	`
	for i, input := range tx.Inputs {
		var prevSats uint64
		var prevScript *bscript.Script
		if !skipExtended {
			prevSats = input.PreviousTxSatoshis
			prevScript = input.PreviousTxScript
		}
		_, err := txn.ExecContext(
			ctx, q,
			transactionID, i,
			input.PreviousTxIDChainHash()[:],
			input.PreviousTxOutIndex,
			prevSats,
			prevScript,
			input.UnlockingScript,
			input.SequenceNumber,
		)
		if err != nil {
			return classifyInsertError(err, tx.IsCoinbase(), "input")
		}
	}
	return nil
}

// createOutputsPerRow inserts transaction outputs one row at a time (original behavior).
func (s *Store) createOutputsPerRow(ctx context.Context, txn *sql.Tx, transactionID int, txHash *chainhash.Hash, tx *bt.Tx, isCoinbase bool, blockHeight uint32) error {
	q := `
		INSERT INTO outputs (
		 transaction_id
		,idx
		,locking_script
		,satoshis
		,coinbase_spending_height
		,utxo_hash
		,spending_data
		,unspendable
		) VALUES (
		 $1
		,$2
		,$3
		,$4
		,$5
		,$6
		,$7
		,$8
		)
	`

	var coinbaseSpendingHeight uint32
	if isCoinbase {
		coinbaseSpendingHeight = blockHeight + uint32(s.settings.ChainCfgParams.CoinbaseMaturity)
	}

	for i, output := range tx.Outputs {
		if output == nil {
			continue
		}

		iUint32, err := safeconversion.IntToUint32(i)
		if err != nil {
			return err
		}

		utxoHash, err := util.UTXOHashFromOutput(txHash, output, iUint32)
		if err != nil {
			return err
		}

		_, err = txn.ExecContext(
			ctx, q,
			transactionID, i,
			output.LockingScript,
			output.Satoshis,
			coinbaseSpendingHeight,
			utxoHash[:],
			nil,
			s.unspendableColumnValue(output),
		)
		if err != nil {
			return classifyInsertError(err, tx.IsCoinbase(), "output")
		}
	}
	return nil
}

// createBlockIDsPerRow inserts block_ids one row at a time (original behavior).
func (s *Store) createBlockIDsPerRow(ctx context.Context, txn *sql.Tx, transactionID int, blockInfos []utxo.MinedBlockInfo) error {
	q := `
		INSERT INTO block_ids (
		 transaction_id
		,block_id
		,block_height
		,subtree_idx
		) VALUES (
		 $1
		,$2
		,$3
		,$4
		)
	`
	for _, blockMeta := range blockInfos {
		_, err := txn.ExecContext(ctx, q, transactionID, blockMeta.BlockID, blockMeta.BlockHeight, blockMeta.SubtreeIdx)
		if err != nil {
			return classifyInsertError(err, false, "block_ids")
		}
	}
	return nil
}

// classifyInsertError converts constraint violation errors into appropriate typed errors.
func classifyInsertError(err error, isCoinbase bool, entity string) error {
	if pgErr := asPgUniqueViolation(err); pgErr != nil {
		return errors.NewTxExistsError("Transaction already exists in postgres store (coinbase=%v): %v", isCoinbase, err)
	}
	if sqliteErr, ok := err.(*sqlite.Error); ok && sqliteErr.Code() == sqlite3.SQLITE_CONSTRAINT_UNIQUE {
		return errors.NewTxExistsError("Transaction already exists in sqlite store (coinbase=%v): %v", isCoinbase, sqliteErr)
	}
	return errors.NewStorageError("Failed to insert %s", entity, err)
}

// asPgUniqueViolation checks if err is a PostgreSQL unique constraint violation (23505)
// from either pgx (pgconn.PgError) or lib/pq (pq.Error).
func asPgUniqueViolation(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == usql.PgErrUniqueViolation {
		return pgErr
	}
	if pqErr, ok := err.(*pq.Error); ok && pqErr.Code == usql.PgErrUniqueViolation {
		return pqErr
	}
	return nil
}

// parentHashesOf returns the txid of every input's previous transaction, in input
// order and including duplicates, which is what the conflicting_children insert
// iterates. Keeps callers from pinning a whole *bt.Tx when only these are needed.
func parentHashesOf(tx *bt.Tx) []chainhash.Hash {
	if tx == nil {
		return nil
	}

	hashes := make([]chainhash.Hash, 0, len(tx.Inputs))
	for _, input := range tx.Inputs {
		hashes = append(hashes, *input.PreviousTxIDChainHash())
	}

	return hashes
}

// updateParentConflictingChildren records transactionID as a conflicting child of
// each parent named in parentHashes.
//
// Takes the parent hashes rather than the *bt.Tx it used to take: SetConflicting
// resolves every transaction up front, before opening its write transaction, and
// pinning a whole batch of full transaction bodies until the write pass finished
// was a memory regression on a path that handles unbounded cascades
// (MarkConflictingRecursively calls SetConflicting with an entire BFS level).
// The parent txids are all the write pass ever needed.
func (s *Store) updateParentConflictingChildren(ctx context.Context, transactionID int, parentHashes []chainhash.Hash, txn *sql.Tx) error {
	// update all the parents to have this transaction as a conflicting child
	// do not fail if already exists
	q := `
			INSERT INTO conflicting_children (
			 transaction_id, child_transaction_id
			) VALUES (
			 (SELECT id FROM transactions WHERE hash = $1),
			 $2
			)
			ON CONFLICT DO NOTHING
		`

	for _, parentHash := range parentHashes {
		parentHash := parentHash

		if _, err := txn.ExecContext(ctx, q, parentHash[:], transactionID); err != nil {
			return errors.NewStorageError("Failed to insert conflicting_children", err)
		}
	}

	return nil
}

func (s *Store) GetMeta(ctx context.Context, hash *chainhash.Hash, data *meta.Data) (err error) {
	defer wrapDriverFault(&err)

	// GetMeta reads one transaction and is called infrequently, so it goes
	// straight to the unbatched path rather than waiting out a batcher window.
	// The two paths return the same shape for utxo.MetaFields: neither
	// attaches Data.Tx for fields.TxInpoints, and both report a
	// NewTxInpointsFromInputs error.
	result, err := s.getUnbatched(ctx, hash, utxo.MetaFields)
	if err != nil {
		return err
	}

	if result != nil {
		*data = *result
	}

	return nil
}

// Get retrieves transaction metadata and optionally the full transaction data.
// The fields parameter controls which data is returned:
//   - tx: Full transaction data
//   - inputs: Transaction inputs
//   - outputs: Transaction outputs
//   - blockIDs, blockHeights, subtreeIdxs: where this transaction has been mined,
//     index-aligned — entry i of each describes one placement. All three come from
//     a single query, so requesting any one of them runs it and fills all three.
//   - txInpoints: parent outpoints referenced by this transaction
func (s *Store) Get(ctx context.Context, hash *chainhash.Hash, fields ...fields.FieldName) (_ *meta.Data, err error) {
	defer wrapDriverFault(&err)

	bins := utxo.MetaFieldsWithTx
	if len(fields) > 0 {
		bins = fields
	}

	return s.get(ctx, hash, bins)
}

func (s *Store) get(ctx context.Context, hash *chainhash.Hash, bins []fields.FieldName) (*meta.Data, error) {
	prometheusUtxoGet.Inc()

	// Use batcher for the common validator path (BlockIDs, BlockHeights, Tx, Inputs, Outputs).
	// Fall back to unbatched for fields that BatchDecorate doesn't support
	// (ConflictingChildren, Utxos) to avoid missing data.
	if s.getBatcher != nil && !contains(bins, fields.ConflictingChildren) && !contains(bins, fields.Utxos) {
		return s.getBatched(ctx, hash, bins)
	}

	return s.getUnbatched(ctx, hash, bins)
}

// getBatched queues a Get request into the batcher for bulk processing via BatchDecorate.
func (s *Store) getBatched(ctx context.Context, hash *chainhash.Hash, bins []fields.FieldName) (*meta.Data, error) {
	done := make(chan batchGetItemData, 1)
	item := &batchGetItem{hash: *hash, fields: bins, done: done}

	s.getBatcher.PutCtx(ctx, item)

	select {
	case data := <-done:
		return data.Data, data.Err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// sendGetBatch is the batcher callback that processes a batch of get operations
// in bulk SQL queries via BatchDecorate.
//
// The batch is split by field set and each group is decorated with its own
// fields. BatchDecorate applies one field set to every item it is handed, so
// decorating the whole batch with the union of its field sets let one caller's
// fields.Tx widen every batch-mate's read: a fields.TxInpoints Get sharing a
// window with a fields.Tx Get read all six inputs columns and came back with a
// Data.Tx it never asked for. Grouping makes the batched answer the same as the
// unbatched one for a given field set, whoever else is in the window. A window
// usually carries a handful of distinct field sets, so the cost is that many
// extra round trips per window, not per item.
func (s *Store) sendGetBatch(batch []*batchGetItem) {
	groups := make(map[string][]*utxo.UnresolvedMetaData)
	groupFields := make(map[string][]fields.FieldName)

	for idx, item := range batch {
		key := fieldSetKey(item.fields)

		groups[key] = append(groups[key], &utxo.UnresolvedMetaData{
			Hash:   item.hash,
			Idx:    idx,
			Fields: item.fields,
		})

		if _, ok := groupFields[key]; !ok {
			groupFields[key] = item.fields
		}
	}

	for key, items := range groups {
		if err := s.BatchDecorate(s.ctx, items, groupFields[key]...); err != nil {
			for _, item := range items {
				batch[item.Idx].done <- batchGetItemData{Err: err}
			}

			continue
		}

		for _, item := range items {
			batch[item.Idx].done <- batchGetItemData{
				Data: item.Data,
				Err:  item.Err,
			}
		}
	}
}

// fieldSetKey returns a key that is equal for two field lists naming the same
// fields, whatever their order or repetition.
func fieldSetKey(bins []fields.FieldName) string {
	names := make([]string, 0, len(bins))
	for _, f := range bins {
		names = append(names, string(f))
	}

	sort.Strings(names)
	names = slices.Compact(names)

	return strings.Join(names, ",")
}

func (s *Store) getUnbatched(ctx context.Context, hash *chainhash.Hash, bins []fields.FieldName) (*meta.Data, error) {

	// Always get the transaction row

	q := `
	  SELECT
		 id
		,version
		,lock_time
		,fee
		,size_in_bytes
		,coinbase
		,frozen
		,conflicting
		,locked
		,unmined_since
		,inserted_at
		FROM transactions
		WHERE hash = $1
	`

	// The lane columns are read only when the caller names them, so every other
	// Get runs the statement it always did.
	wantLanePosition := contains(bins, fields.LanePosition)
	wantParentLanePositions := contains(bins, fields.ParentLanePositions)
	laneColumns := ""

	if wantLanePosition {
		laneColumns += "\n\t\t,lane_position"
	}

	if wantParentLanePositions {
		laneColumns += "\n\t\t,parent_lane_positions"
	}

	if laneColumns != "" {
		q = strings.Replace(q, ",inserted_at", ",inserted_at"+laneColumns, 1)
	}

	data := &meta.Data{}

	var (
		id                int
		version           uint32
		lockTime          uint32
		spendingDataBytes []byte
		unminedSince      sql.NullInt64
		// inserted_at is TIMESTAMPTZ on postgres but TEXT on sqlite (see schema
		// in transactions table init). Postgres driver returns time.Time;
		// sqlite returns string. Scan into interface{} and branch on type.
		insertedAt any
	)

	dest := []any{&id, &version, &lockTime, &data.Fee, &data.SizeInBytes, &data.IsCoinbase, &data.Frozen, &data.Conflicting, &data.Locked, &unminedSince, &insertedAt}

	// Allocated only when asked for, so every other Get allocates what it always did.
	var lanePosition *sql.NullInt64
	if wantLanePosition {
		lanePosition = new(sql.NullInt64)
		dest = append(dest, lanePosition)
	}

	var parentLanePositions *[]byte
	if wantParentLanePositions {
		parentLanePositions = new([]byte)
		dest = append(dest, parentLanePositions)
	}

	err := s.db.QueryRowContext(ctx, q, hash[:]).Scan(dest...)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, errors.NewTxNotFoundError("transaction %s not found", hash, err)
		}

		return nil, err
	}

	// Set UnminedSince from nullable field
	if unminedSince.Valid {
		const maxUint32 = 0xFFFFFFFF
		if unminedSince.Int64 >= 0 && unminedSince.Int64 <= maxUint32 {
			data.UnminedSince = uint32(unminedSince.Int64)
		}
	}

	if lanePosition != nil && lanePosition.Valid {
		data.LanePosition = lane.FromSigned(lanePosition.Int64)
	}

	if parentLanePositions != nil {
		data.ParentLanePositions = meta.ParentLanePositionsFromBytes(*parentLanePositions)
	}

	// CreatedAt mirrors the aerospike bin: Unix milliseconds, set once at insert.
	// Always populate so callers like selectCountersForDemotedTx have it without
	// having to add fields.CreatedAt to every Get callsite that already passes
	// other field selectors.
	data.CreatedAt = parseInsertedAtMillis(insertedAt)

	tx := bt.Tx{
		Version:  version,
		LockTime: lockTime,
	}

	inputsScope := inputsScopeFor(bins)

	if inputsScope != inputsQueryNone {
		q := inputsQuerySQL(inputsScope, "transaction_id = $1")

		rows, err := s.db.QueryContext(ctx, q, id)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var scanRow inputScanRow

		scanTargets := scanRow.scanTargets(inputsScope)

		for rows.Next() {
			if err := rows.Scan(scanTargets...); err != nil {
				return nil, err
			}

			input, err := scanRow.toInput(inputsScope)
			if err != nil {
				return nil, err
			}

			tx.Inputs = append(tx.Inputs, input)
		}

		// This loop feeds data.TxInpoints for utxo.MetaFields and GetMeta, so a
		// truncated read would report a subset of the transaction's parents to
		// block assembly and subtree validation with no error.
		if err = rows.Err(); err != nil {
			return nil, err
		}
	}

	if needsOutputsQuery(bins) {
		// idx is selected and honoured, so tx.Outputs is indexed by vout.
		// createOutputs skips nil outputs while preserving each survivor's original
		// index, so a transaction seeded from a UTXO-set snapshot has holes in
		// outputs.idx. Appending row by row collapsed those holes and shifted every
		// later output down a slot, which handed callers the wrong output for a vout
		// with no error: Outputs[1] was the vout-5 output. Consumers already expect
		// the vout-indexed form, bounds-checking and nil-checking Outputs[vout]
		// (services/validator/Validator.go, services/alert/node.go,
		// services/legacy/netsync/handle_block.go), and meta.Data.TxIsSerializable
		// already refuses a transaction carrying a nil output, which is what gates
		// the serializing boundaries.
		q := `SELECT idx, locking_script, satoshis FROM outputs WHERE transaction_id = $1 ORDER BY idx`

		rows, err := s.db.QueryContext(ctx, q, id)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		for rows.Next() {
			var outputIdx int

			output := &bt.Output{}

			if err := rows.Scan(&outputIdx, &output.LockingScript, &output.Satoshis); err != nil {
				return nil, err
			}

			if outputIdx < 0 {
				return nil, errors.NewProcessingError("negative output index %d for tx %s", outputIdx, hash.String())
			}

			// ORDER BY idx, so growth is monotonic and each append is amortised O(1).
			for len(tx.Outputs) <= outputIdx {
				tx.Outputs = append(tx.Outputs, nil)
			}

			tx.Outputs[outputIdx] = output
		}

		// A truncated read would silently drop outputs off the end of the slice.
		if err = rows.Err(); err != nil {
			return nil, err
		}
	}

	if needsBlockIDsQuery(bins) {
		q := `
			SELECT
			    block_id,
				block_height,
				subtree_idx
			FROM block_ids
			WHERE transaction_id = $1
			ORDER BY block_id
		`

		rows, err := s.db.QueryContext(ctx, q, id)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		for rows.Next() {
			var (
				blockID     uint32
				blockHeight uint32
				subtreeIdx  int
			)

			if err := rows.Scan(&blockID, &blockHeight, &subtreeIdx); err != nil {
				return nil, err
			}

			data.BlockIDs = append(data.BlockIDs, blockID)
			data.BlockHeights = append(data.BlockHeights, blockHeight)
			data.SubtreeIdxs = append(data.SubtreeIdxs, subtreeIdx)
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}
	}

	if contains(bins, fields.ConflictingChildren) {
		q := `
			SELECT conflicting_t.hash
			FROM conflicting_children c
			INNER JOIN transactions t ON c.transaction_id = t.id
			INNER JOIN transactions conflicting_t ON c.child_transaction_id = conflicting_t.id
			WHERE t.hash = $1
		`

		txHashStr := hex.EncodeToString(hash[:])
		s.logger.Infof("Getting conflicting children for tx %s", txHashStr)

		rows, err := s.db.QueryContext(ctx, q, hash[:])
		if err != nil {
			return nil, err
		}

		defer rows.Close()

		data.ConflictingChildren = make([]chainhash.Hash, 0, 16)

		for rows.Next() {
			if err = rows.Scan(&spendingDataBytes); err != nil {
				return nil, err
			}

			data.ConflictingChildren = append(data.ConflictingChildren, chainhash.Hash(spendingDataBytes))
		}

		if err := rows.Err(); err != nil {
			return nil, err
		}
	}

	if contains(bins, fields.Utxos) {
		var (
			idx    int
			frozen bool
		)

		// get all the spending tx ids for this tx
		q := `
			SELECT o.idx, o.spending_data, o.frozen
			FROM transactions as t, outputs as o
			WHERE t.hash = $1
			  AND t.id = o.transaction_id
			ORDER BY o.idx
		`

		rows, err := s.db.QueryContext(ctx, q, hash[:])
		if err != nil {
			return nil, err
		}

		defer rows.Close()

		// SpendingDatas is indexed by vout, so it must be sized by the highest stored
		// idx and NOT by the number of rows returned. createOutputs skips nil outputs
		// while preserving each surviving output's original index (see the outputEntry
		// loop in createOutputs), so a transaction seeded from a UTXO-set snapshot has
		// gaps in idx: cmd/seeder builds its outputs with utxopersister.PadUTXOsWithNil.
		// Sizing by the row count then indexes out of range on the first output past a
		// gap. Grow to cover each idx instead; the query is ORDER BY o.idx, so growth
		// is monotonic and each append is amortised O(1).
		// No capacity hint: fields.Utxos no longer runs the outputs read, so
		// len(tx.Outputs) is zero here unless fields.Tx or fields.Outputs was also
		// asked for, and the grow loop below sizes the slice either way.
		data.SpendingDatas = make([]*spendpkg.SpendingData, 0) // needs to be nullable

		for rows.Next() {
			if err = rows.Scan(&idx, &spendingDataBytes, &frozen); err != nil {
				return nil, err
			}

			if idx < 0 {
				return nil, errors.NewProcessingError("negative output index %d for tx %s", idx, hash.String())
			}

			for len(data.SpendingDatas) <= idx {
				data.SpendingDatas = append(data.SpendingDatas, nil)
			}

			if data.Frozen || frozen {
				data.SpendingDatas[idx] = spendpkg.NewSpendingData(&subtree.FrozenBytesTxHash, idx)
			} else if spendingDataBytes != nil {
				data.SpendingDatas[idx], err = spendpkg.NewSpendingDataFromBytes(spendingDataBytes)
				if err != nil {
					return nil, errors.NewProcessingError("failed to create hash from bytes", err)
				}
			}
			// An unspent output needs no branch: the grow loop above has already
			// left this slot nil, and outputs.idx is unique per transaction.
		}

		// A truncated read would silently under-report the spent set, so surface it
		// rather than returning a short slice.
		if err = rows.Err(); err != nil {
			return nil, err
		}
	}

	if contains(bins, fields.TxInpoints) {
		data.TxInpoints, err = newTxInpointsFromInputs(tx.Inputs)
		if err != nil {
			return nil, errors.NewProcessingError("failed to create tx inpoints from inputs", err)
		}
	}

	// fields.Outputs is a projection in its own right: the outputs query above
	// already ran for it, and the validator's re-extension path reads nothing but
	// Outputs[vout] (GHSA-v76m-6vc7-g7c7). Without this the decoded outputs were
	// built and then dropped, and Data.Tx came back nil.
	//
	// fields.Inputs deliberately not included: it has never attached here, and
	// widening it would change what existing callers of that projection see.
	if contains(bins, fields.Tx) || contains(bins, fields.Outputs) {
		// Outpoint-scope inputs carry no unlocking script, sequence number or
		// previous output. Attached to Data.Tx they would make a transaction that
		// meta.Data.TxIsSerializable accepts but whose bytes are wrong, so only
		// inputs read in full are attached. TxInpoints was derived above.
		if inputsScope != inputsQueryFull {
			tx.Inputs = nil
		}

		data.Tx = &tx
	}

	return data, nil
}

func contains(slice []fields.FieldName, item fields.FieldName) bool {
	for _, v := range slice {
		if v == item {
			return true
		}
	}

	return false
}

// needsBlockIDsQuery reports whether any field served by the single block_ids
// query was requested. BlockIDs, BlockHeights and SubtreeIdxs all come from that
// one query, so asking for any of them has to run it. Both read paths call this
// so the grouping is stated once rather than copied.
func needsBlockIDsQuery(bins []fields.FieldName) bool {
	return contains(bins, fields.BlockIDs) ||
		contains(bins, fields.BlockHeights) ||
		contains(bins, fields.SubtreeIdxs)
}

// inputsQueryScope says how much of the inputs table a read has to load.
//
// The outpoint columns (previous_transaction_hash, previous_tx_idx) are all
// fields.TxInpoints consumes: subtree.NewTxInpointsFromInputs reads the parent
// hash and vout of each input and nothing else. The remaining four columns exist
// so fields.Tx and fields.Inputs can rebuild a whole transaction, and they carry
// the unlocking script, which is the bulk of an input by size.
type inputsQueryScope int

const (
	// inputsQueryNone means the inputs table need not be read at all.
	inputsQueryNone inputsQueryScope = iota
	// inputsQueryOutpoints means only the parent hash and vout are needed.
	inputsQueryOutpoints
	// inputsQueryFull means every column is needed to rebuild the transaction.
	inputsQueryFull
)

// inputsScopeFor reports which inputs columns a field set actually needs. Both
// read paths call it so the grouping is stated once rather than copied.
//
// fields.Utxos is deliberately absent. It is served by its own query over the
// outputs table (see the fields.Utxos block in Get) and never reads tx.Inputs,
// so pulling the inputs rows for it was pure waste.
func inputsScopeFor(bins []fields.FieldName) inputsQueryScope {
	if contains(bins, fields.Tx) || contains(bins, fields.Inputs) {
		return inputsQueryFull
	}

	if contains(bins, fields.TxInpoints) {
		return inputsQueryOutpoints
	}

	return inputsQueryNone
}

// inputsQuerySQL builds the inputs SELECT for a scope. The ORDER BY is load
// bearing in both scopes: TxInpoints ordering has to match the transaction's
// input order.
func inputsQuerySQL(scope inputsQueryScope, whereClause string) string {
	cols := "previous_transaction_hash,previous_tx_idx"
	if scope == inputsQueryFull {
		cols += ",previous_tx_satoshis,previous_tx_script,unlocking_script,sequence_number"
	}

	return "SELECT " + cols + " FROM inputs WHERE " + whereClause + " ORDER BY idx"
}

// inputScanRow holds the Scan destinations for one row of the inputs table. A
// read builds one, and its target list, once per query and scans every row into
// the same fields, rather than allocating a fresh target slice per input row.
//
// Reuse is safe because database/sql never lets one row's values alias the
// next: a *[]byte destination receives a copy, and a **bscript.Script
// destination receives a newly allocated Script on every Scan (or nil for a NULL
// column). toInput hands those per-row values to a new bt.Input.
type inputScanRow struct {
	prevTxHash   []byte
	prevTxIdx    int64
	prevSatoshis uint64
	prevScript   *bscript.Script
	unlocking    *bscript.Script
	sequence     uint32
}

// scanTargets returns the Scan destinations matching the column list
// inputsQuerySQL emits for the scope, after any leading targets the query
// selects first (the batch read leads with transaction_id).
func (r *inputScanRow) scanTargets(scope inputsQueryScope, leading ...interface{}) []interface{} {
	targets := make([]interface{}, 0, len(leading)+6)
	targets = append(targets, leading...)
	targets = append(targets, &r.prevTxHash, &r.prevTxIdx)

	if scope == inputsQueryFull {
		targets = append(targets, &r.prevSatoshis, &r.prevScript, &r.unlocking, &r.sequence)
	}

	return targets
}

// toInput builds the input for the row just scanned. In the outpoint scope the
// extended and unlocking fields are left at their zero values, which is what
// every fields.TxInpoints consumer already expects to be handed.
func (r *inputScanRow) toInput(scope inputsQueryScope) (*bt.Input, error) {
	input := &bt.Input{PreviousTxOutIndex: uint32(r.prevTxIdx)}

	if scope == inputsQueryFull {
		input.PreviousTxSatoshis = r.prevSatoshis
		input.PreviousTxScript = r.prevScript
		input.UnlockingScript = r.unlocking
		input.SequenceNumber = r.sequence
	}

	previousTxHash, err := chainhash.NewHash(r.prevTxHash)
	if err != nil {
		return nil, err
	}

	if err := input.PreviousTxIDAdd(previousTxHash); err != nil {
		return nil, err
	}

	return input, nil
}

// needsOutputsQuery reports whether the outputs read is required. fields.Utxos is
// deliberately absent for the same reason as in inputsScopeFor: it runs its own
// query and only ever used the outputs read for a slice length, which the
// vout-indexed sizing no longer needs.
func needsOutputsQuery(bins []fields.FieldName) bool {
	return contains(bins, fields.Tx) || contains(bins, fields.Outputs)
}

// parseInsertedAtMillis converts the inserted_at column value into Unix
// milliseconds. Postgres' driver returns time.Time; the sqlite driver
// returns a string (the layout depends on whether DEFAULT CURRENT_TIMESTAMP
// produced a "YYYY-MM-DD HH:MM:SS[.fff]" form). Returns 0 when the value is
// nil, an unrecognised type, or unparseable — callers treat 0 as "no
// CreatedAt hint available" (see isOlderCounter's missing-timestamp branch).
func parseInsertedAtMillis(v any) int64 {
	switch t := v.(type) {
	case nil:
		return 0
	case time.Time:
		return t.UnixMilli()
	case []byte:
		return parseInsertedAtMillis(string(t))
	case string:
		// Sqlite CURRENT_TIMESTAMP emits SQL-style "YYYY-MM-DD HH:MM:SS" by
		// default; tolerate fractional seconds and trailing 'Z' for safety.
		layouts := []string{
			"2006-01-02 15:04:05.999999999",
			"2006-01-02 15:04:05",
			time.RFC3339Nano,
			time.RFC3339,
		}

		for _, l := range layouts {
			if ts, err := time.Parse(l, t); err == nil {
				return ts.UnixMilli()
			}
		}

		return 0
	default:
		return 0
	}
}

// handleSpendPanic processes a recovered value from Spend's deferred recover
// and propagates it as an error. Without this, a panic during Spend would be
// logged but the caller would observe (nil, nil) — a silent failure that can
// mask UTXO state corruption.
//
// Uses ERR_UNKNOWN rather than ERR_PROCESSING so the block-validation retry
// classifier (services/blockvalidation/BlockValidation.go) does not treat a
// recovered panic as a transient infrastructure error and retry indefinitely
// against a broken path.
func handleSpendPanic(recovered any, err *error, logger ulogger.Logger) {
	if recovered == nil {
		return
	}

	prometheusUtxoErrors.WithLabelValues("Spend", "Failed Spend Cleaning").Inc()
	logger.Errorf("ERROR panic in sql Spend: %v\n%s", recovered, debug.Stack())

	if *err == nil {
		*err = errors.NewUnknownError("panic in Spend: %v", recovered)
	}
}

// Spend marks UTXOs as spent by updating their spending transaction ID.
// It performs several validations:
//   - Checks if the UTXO exists
//   - Verifies the UTXO is not frozen
//   - Confirms the UTXO matches the expected hash
//   - Validates coinbase maturity
//   - Ensures the UTXO is not already spent
//   - Optionally marks the transaction for cleanup if all outputs are spent
//
// The blockHeight parameter is used for coinbase maturity checking.
// If blockHeight is 0, the current block height is used.
func (s *Store) Spend(ctx context.Context, tx *bt.Tx, blockHeight uint32, ignoreFlags ...utxo.IgnoreFlags) (spends []*utxo.Spend, err error) {
	defer func() {
		handleSpendPanic(recover(), &err, s.logger)
	}()

	// Runs before the panic handler. A recovered panic stays an unknown error, not a store fault,
	// here and in the wrapDriverFault of every caller such as SpendAndCreate.
	defer wrapDriverFault(&err)

	if blockHeight == 0 {
		return nil, errors.NewProcessingError("blockHeight must be greater than zero")
	}

	useIgnoreConflicting := len(ignoreFlags) > 0 && ignoreFlags[0].IgnoreConflicting
	useIgnoreLocked := len(ignoreFlags) > 0 && ignoreFlags[0].IgnoreLocked
	useSkipUTXOHashCheck := len(ignoreFlags) > 0 && ignoreFlags[0].SkipUTXOHashCheck
	// RequireParentOutputs turns the bless off and decides the rollback by error
	// class. The record may be a live transaction's, so a failed call reverses
	// what it wrote and leaves its idempotent matches.
	useRequireParentOutputs := len(ignoreFlags) > 0 && ignoreFlags[0].RequireParentOutputs

	if useSkipUTXOHashCheck {
		spends, err = utxo.GetSpendsOutpointOnly(tx)
	} else {
		spends, err = utxo.GetSpends(tx)
	}
	if err != nil {
		return nil, err
	}

	if len(spends) == 0 {
		return nil, errors.NewProcessingError("No spends provided", nil)
	}

	// Mirrors aerospike spend.go:287-420 — enqueue each spend into the batcher,
	// wait for batch callback to signal completion via errCh.
	var (
		mu               sync.Mutex
		txAlreadyExists  bool
		succeeded        int
		spentSpends      = make([]*utxo.Spend, 0, len(spends)) // written by this call
		idempotentSpends = make([]*utxo.Spend, 0, len(spends)) // already recorded; this call wrote nothing
		// unresolved counts abandoned or interrupted inputs whose replay
		// verdict is unknown. A refusal as a pruned replay would have kept the
		// idempotent matches out of the rollback, so they stay out; see utxo.RollbackSet.
		unresolved int
		g          errgroup.Group
	)

	// Cap per-tx concurrency into the spend batcher. Without this, a single tx
	// with tens of thousands of inputs (e.g. a consolidation) can flood the
	// batcher queue faster than its serialised callback can drain it, producing
	// a single bulk SELECT whose parameter count exceeds PostgreSQL's 65535
	// extended-protocol limit. Using SpendBatcherSize*SpendBatcherConcurrency
	// matches the pattern used in services/legacy/netsync/handle_block.go.
	if limit := s.settings.UtxoStore.SpendBatcherSize * s.settings.UtxoStore.SpendBatcherConcurrency; limit > 0 {
		g.SetLimit(limit)
	}

	// Fail closed on missing spending data before any spend is dispatched, as the
	// Aerospike store does (validateSpendItem). Both spend paths write and
	// compare spend.SpendingData.Bytes(), and the replay check refuses a spend
	// only when the output already records exactly that spending data, so a
	// spend with none is malformed.
	for _, spend := range spends {
		if spend != nil && (spend.SpendingData == nil || spend.SpendingData.TxID == nil) {
			return nil, errors.NewProcessingError("spend of %s:%d carries no spending data", spend.TxID, spend.Vout)
		}
	}
	callCtx, cancelCall := context.WithCancel(s.ctx)
	defer cancelCall()
	call := &spendCall{ctx: callCtx}
	if ctx.Done() != nil {
		stop := context.AfterFunc(ctx, cancelCall)
		defer stop()
	}

	for idx, spend := range spends {
		if spend == nil {
			return nil, errors.NewProcessingError("spend should not be nil")
		}

		idx := idx
		spend := spend

		g.Go(func() error {
			// Per-worker panic recovery. The parent's defer only catches panics in the
			// parent goroutine — errgroup propagates errors but does not recover panics
			// inside g.Go bodies, so without this a worker panic would crash the process.
			defer func() {
				handleSpendPanic(recover(), &spends[idx].Err, s.logger)
			}()

			spendTimeout := s.settings.UtxoStore.EffectiveSpendWaitTimeout()
			errCh := make(chan error, 1)
			item := &batchSpend{
				call:              call,
				spend:             spend,
				blockHeight:       blockHeight,
				errCh:             errCh,
				ignoreConflicting: useIgnoreConflicting,
				ignoreLocked:      useIgnoreLocked,
				skipUTXOHashCheck: useSkipUTXOHashCheck,
			}
			// Reuse the input's wait timer to cancel this call's database
			// work too. A batch holding only this call's inputs aborts at
			// once. A batch shared with other calls aborts only once every
			// call in it has ended (mixedSpendBatchContext), and until then
			// this caller waits for the batch's answer.
			timer := time.AfterFunc(spendTimeout, cancelCall)
			defer timer.Stop()
			s.spendBatcher.PutCtx(callCtx, item)

			var batchErr error
			select {
			case batchErr = <-errCh:
				// Batch completed successfully or with error
			case <-callCtx.Done():
				prometheusUtxoSpendAbortInFlight.Inc()
				if item.execution.CompareAndSwap(spendQueued, spendAbandoned) {
					// Execution cannot start after this handoff is abandoned.
					if ctx.Err() != nil || s.ctx.Err() != nil {
						spends[idx].Err = errors.NewContextCanceledError("[SPEND][%s:%d] context canceled while waiting for batch response", spend.TxID.String(), spend.Vout)
					} else {
						prometheusUtxoErrors.WithLabelValues("Spend", "BatchTimeout").Inc()
						spends[idx].Err = errors.NewServiceUnavailableError("[SPEND][%s:%d] batch operation timed out after %s", spend.TxID.String(), spend.Vout, spendTimeout)
					}
					mu.Lock()
					unresolved++
					mu.Unlock()
					return nil
				}
				// The callback owns this item. Cancellation aborts its SQL;
				// wait for cleanup and its actual answer before rollback.
				// Every answer is sent before settled closes, so an empty
				// errCh here means the batch ended without answering, as a
				// panic the batcher recovered does. Waiting on errCh then
				// would hang this call for good.
				<-item.settled
				select {
				case batchErr = <-errCh:
				default:
					batchErr = errors.NewStorageError("[SPEND][%s:%d] the spend batch ended without answering this input", spend.TxID.String(), spend.Vout)
					item.interrupted = true
				}
			}
			if item.settled != nil {
				<-item.settled
			}
			if item.interrupted {
				// Cancellation may precede this input's replay check, and a
				// refusal would have kept the idempotent matches out of the rollback.
				// Its verdict is unknown, so keep those matches while reversing only
				// acknowledged fresh writes.
				mu.Lock()
				unresolved++
				mu.Unlock()
			}

			// Handle "already blessed" — parent tx not found but spending tx exists.
			// Mirrors aerospike spend.go resolveSpendCompletions. Not with
			// RequireParentOutputs, the second wave of DefaultSpendAndCreateMulti:
			// its first wave may have written the spender, so its presence is not
			// prior validation.
			//
			// A blessed input wrote nothing: its parent row is gone. It counts as
			// succeeded but goes into neither rollback list, because Unspend
			// answers NotFound for it and that error aborted the whole rollback,
			// leaving the sibling spends this call did write in place.
			blessed := false

			if batchErr != nil && errors.Is(batchErr, errors.ErrTxNotFound) && !useRequireParentOutputs {
				mu.Lock()
				exists := txAlreadyExists
				mu.Unlock()

				if exists {
					batchErr = nil
					blessed = true
				} else {
					var spendingTxExists bool
					if scanErr := s.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM transactions WHERE hash = $1)", tx.TxIDChainHash()[:]).Scan(&spendingTxExists); scanErr != nil {
						s.logger.Errorf("[Spend][%s] failed to check if spending tx exists: %v", tx.TxID(), scanErr)
					}
					if spendingTxExists {
						s.logger.Warnf("[Spend][%s] parent tx not found, but tx already exists in store, assuming already blessed", tx.TxID())
						batchErr = nil
						blessed = true

						mu.Lock()
						txAlreadyExists = true
						mu.Unlock()
					}
				}
			}

			if batchErr != nil {
				spends[idx].Err = batchErr

				s.logger.Debugf("[SPEND][%s:%d] error in sql spend: %+v", spend.TxID.String(), spend.Vout, batchErr)

				var errSpent *errors.UtxoSpentErrData
				if errors.AsData(batchErr, &errSpent) {
					spends[idx].ConflictingTxID = errSpent.SpendingData.TxID
				}

				return nil
			}

			mu.Lock()
			succeeded++

			// An idempotent match wrote nothing: the output already recorded this
			// exact spend, recently. Kept apart from the fresh spends because whether
			// it may be reversed depends on why the call failed; see utxo.RollbackSet.
			// A blessed input and a historical match wrote nothing and are never
			// reversed.
			switch {
			case blessed, item.historical:
				// Wrote nothing, and a historical match is a confirmed spend that no
				// rollback may reverse.
			case item.idempotent:
				idempotentSpends = append(idempotentSpends, spend)
			default:
				spentSpends = append(spentSpends, spend)
			}
			mu.Unlock()

			return nil
		})
	}

	// This arm performs no rollback of spentSpends, and is only safe to leave
	// that way because every g.Go body above unconditionally returns nil —
	// per-item failures are recorded in spends[idx].Err, never returned to the
	// errgroup, so g.Wait() never actually observes an error today. If that
	// invariant ever changes, this arm must route through the same rollback
	// as the len(spends) != len(spentSpends) branch below, or a batch abort
	// here will leak partial spends exactly like #1214.
	if err = g.Wait(); err != nil {
		return nil, errors.NewError("error in sql spend (batched mode)", err)
	}

	if succeeded != len(spends) {
		// Atomicity contract (mirrors aerospike/spend.go rollbackPartialSpends):
		// roll back the spends that succeeded, whatever the error class of the
		// ones that failed, so no parent is left naming a spender whose record is
		// never created (#1214). Keeping partial spends for "retriable" failures
		// assumed a retry that callers do not guarantee.
		//
		// Gated on the spending tx having no record: with a record present the ref
		// is not dangling and the rollback would instead clear a slot a live tx
		// legitimately owns. An indeterminate lookup skips the rollback.
		//
		// Also skipped when any spend failed with ErrTxLocked or ErrTxCreating AND
		// nothing else in the batch proves the tx unwinnable: both are transient
		// two-phase-commit windows (see hasTransientLockFailure and
		// hasTransientCreatingFailure — the latter is inert on this backend today,
		// kept only so the two stores' guards stay in step), so a concurrent
		// attempt at the SAME txid may be spending these very inputs successfully
		// right now, and spending_data ({TxID, Vin}) carries no attempt identity
		// for the rollback to tell the two apart. See hasTransientLockFailure for
		// that reasoning and what covers this flavour of #1214 instead.
		//
		// That exclusion does not hold once the batch ALSO contains ErrSpent,
		// ErrTxConflicting, ErrFrozen, ErrUtxoHashMismatch, or a pruned-replay
		// refusal (ErrUtxoSpendingTxPruned): a concurrent attempt
		// at this same txid sees the same outpoints and hits the same unwinnable
		// failure, so it can never reach Create either — nobody can be a
		// legitimate owner of the partial spends, and the rollback is both safe
		// and required. See hasUnwinnableFailure.
		//
		// The set reversed is utxo.RollbackSet's, as on Aerospike: what this
		// call wrote, plus its idempotent matches unless an input was answered
		// with a pruned-replay answer or never answered at all, since such a
		// match may be a confirmed historical spend.
		//
		// RequireParentOutputs, on DefaultSpendAndCreateMulti's second wave,
		// takes spendRollbackSet's rule instead: it spends a record its first
		// wave wrote or found, so the existence probe would always find it and
		// never fire.
		sawTransientLock := hasTransientLockFailure(spends)
		sawTransientCreating := hasTransientCreatingFailure(spends)
		rollback := utxo.RollbackSet(spentSpends, idempotentSpends, utxo.AnyPrunedReplay(spends) || unresolved > 0)

		switch {
		case useRequireParentOutputs:
			if rollback = spendRollbackSet(spends, spentSpends); len(rollback) > 0 {
				prometheusUtxoPartialSpendRollbacks.WithLabelValues(utxo.RollbackOutcomeFired).Inc()
				s.rollbackPartialSpends(tx, rollback)
			}
		case len(rollback) == 0:
			// Nothing this call wrote, so nothing to reverse or probe for.
		case !(sawTransientLock || sawTransientCreating) || hasUnwinnableFailure(spends):
			s.probeAndRollbackPartialSpends(tx, rollback)
		default:
			// Transient suppression: record the outcome so this store's dashboard
			// signal has the same value set as aerospike's — a suppressed
			// rollback here would otherwise be invisible next to aerospike's
			// counters for the identical situation. When both signals fire in
			// the same batch, report transient_lock, mirroring aerospike's rule
			// (transient_lock has the existing dashboard history; creating is
			// inert on this backend today — see hasTransientCreatingFailure).
			outcome := utxo.RollbackOutcomeTransientLock
			if sawTransientCreating && !sawTransientLock {
				outcome = utxo.RollbackOutcomeTransientCreating
			}

			prometheusUtxoPartialSpendRollbacks.WithLabelValues(outcome).Inc()
		}

		var spendErrors error
		for _, spend := range spends {
			if spend.Err != nil {
				if spendErrors != nil {
					spendErrors = errors.Join(spendErrors, spend.Err)
				} else {
					spendErrors = spend.Err
				}
			}
		}

		return spends, errors.NewUtxoError("error in sql spend (batched mode) - errors", spendErrors)
	}

	prometheusUtxoSpend.Add(float64(len(spends)))

	return spends, nil
}

// probeAndRollbackPartialSpends reverses rollback unless the spending
// transaction has a record. With a record present the ref is not dangling and
// the rollback would instead clear a slot a live tx legitimately owns; an
// indeterminate lookup skips the rollback.
//
// rollback holds no historical match: those are classified by age when the
// input is answered, and never enter it.
func (s *Store) probeAndRollbackPartialSpends(tx *bt.Tx, rollback []*utxo.Spend) {
	if spendBeforeRollbackProbe != nil {
		spendBeforeRollbackProbe()
	}

	rbCtx, rbCancel := s.spendRollbackContext()
	defer rbCancel()

	// Detached from the caller's ctx (on the context-cancel path it is
	// already dead, and that is exactly a case where the partial spends
	// must still be cleaned up) but bounded, so a wedged database cannot
	// pin this goroutine forever. Deliberately not derived from the store's
	// context either: that is canceled on shutdown, which would make the
	// probe below fail as "indeterminate" and skip the rollback exactly
	// when a shutdown races in-flight spends. Mirrors the aerospike store.
	//
	// Deliberately re-queried here rather than reusing txAlreadyExists: a
	// stale "exists" memo is exactly what would let this rollback clear a
	// slot a live spender still owns, and a stale "not found" memo is
	// exactly what would leave a dangling ref behind. The extra query is
	// the price of the freshest possible answer at the one point where
	// getting it wrong is the failure mode we're rolling back to fix
	// (#1214). Do not "optimise" this back to the memo.
	//
	// Uses SpendRollbackTimeout, not SpendWaitTimeout: SpendWaitTimeout
	// is the end-to-end budget for ONE batched spend, while this budget
	// covers the existence probe plus rollbackSpendChunks' sequence of
	// chunked Unspend calls over the rollback set — a multiple of that
	// single-spend cost on a wide transaction. On overrun the loop
	// aborts and the remaining spends stay applied, counted via
	// prometheusUtxoSpendRollbackFailed below.
	var spendingTxExists bool
	if scanErr := s.db.QueryRowContext(rbCtx, "SELECT EXISTS(SELECT 1 FROM transactions WHERE hash = $1)", tx.TxIDChainHash()[:]).Scan(&spendingTxExists); scanErr != nil {
		s.logger.Errorf("[SPEND][%s] cannot determine whether spender exists, skipping rollback of %d partial spend(s): %v", tx.TxID(), len(rollback), scanErr)
		prometheusUtxoPartialSpendRollbacks.WithLabelValues(utxo.RollbackOutcomeIndeterminate).Inc()

		return
	}

	if spendingTxExists {
		prometheusUtxoPartialSpendRollbacks.WithLabelValues(utxo.RollbackOutcomeSpenderExists).Inc()

		return
	}

	prometheusUtxoPartialSpendRollbacks.WithLabelValues(utxo.RollbackOutcomeFired).Inc()

	s.unspendRollback(rbCtx, tx, rollback)
}

// rollbackPartialSpends reverses rollback with no existence probe, for a caller
// that wrote the spending transaction's record itself (see Spend).
func (s *Store) rollbackPartialSpends(tx *bt.Tx, rollback []*utxo.Spend) {
	rbCtx, rbCancel := s.spendRollbackContext()
	defer rbCancel()

	s.unspendRollback(rbCtx, tx, rollback)
}

// spendRollbackContext is the bounded, detached context a rollback runs under;
// see probeAndRollbackPartialSpends for why.
func (s *Store) spendRollbackContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), s.settings.UtxoStore.EffectiveSpendRollbackTimeout())
}

// unspendRollback reverses rollback in chunks and reports the outcome.
func (s *Store) unspendRollback(rbCtx context.Context, tx *bt.Tx, rollback []*utxo.Spend) {
	reverted, unspendErr := s.rollbackSpendChunks(rbCtx, rollback)
	if unspendErr != nil {
		left := len(rollback) - reverted
		s.logger.Errorf("[SPEND][%s] error in sql unspend (batched mode): reverted %d of %d partial spend(s), %d left dangling: %v",
			tx.TxID(), reverted, len(rollback), left, unspendErr)
		// Counted per dangling spend left behind, not per call: with
		// chunking, one failing chunk no longer means the whole
		// rollback failed, so this is read as a ref count.
		prometheusUtxoSpendRollbackFailed.Add(float64(left))

		return
	}

	s.logger.Warnf("[SPEND][%s] rolled back %d partial spend(s) (batched mode)", tx.TxID(), reverted)
}

// spendRollbackSet is what a failed batched Spend reverses for a
// RequireParentOutputs caller: nothing unless an input failed with a genuine
// validation error (utxo.NeedsSpendRollback), and then only the inputs this call
// wrote. Every idempotent match is held back: the record may be a live
// transaction's, and its matches are that transaction's own spends, as on
// Aerospike (spendCompletionResult.rollbackSet).
func spendRollbackSet(spends, written []*utxo.Spend) []*utxo.Spend {
	if !utxo.NeedsSpendRollback(spends, true) {
		return nil
	}

	return written
}

// deadlockRetriesExhaustedError is the error a retry loop returns after it gave up on a deadlock. It
// carries the last deadlock as its cause. isDeadlock reports false for it, so a caller that retries on
// isDeadlock does not retry an operation that has already used its retry budget, even though the cause
// in the message still names the deadlock.
type deadlockRetriesExhaustedError struct {
	err *errors.Error
}

func (e *deadlockRetriesExhaustedError) Error() string {
	return e.err.Error()
}

func (e *deadlockRetriesExhaustedError) Unwrap() error {
	return e.err
}

// isDeadlock reports whether a database error is a lock the spend batch should
// retry: a PostgreSQL deadlock (SQLSTATE 40P01), or a SQLite BUSY or LOCKED
// result. The SQLite arm matches the result code, as isLockError below and
// usql.isRetriable do, because the two codes carry different messages: BUSY is
// "database is locked", while the shared-cache table lock the sqlitememory
// engine raises when two transactions wait on each other is LOCKED, "database
// table is locked: database is deadlocked". This used to match the BUSY message
// alone, so a spend batch that collided with a create's transaction was aborted
// instead of retried (see is_deadlock_sqlite_test.go). The message check stays
// as the fallback for a driver error that is not a *sqlite.Error. The message check also
// matches a PostgreSQL deadlock by its SQLSTATE, because a teranode error wrap keeps only
// the driver error's text, so errors.As cannot find the driver error behind it.
func isDeadlock(err error) bool {
	if err == nil {
		return false
	}

	if _, exhausted := err.(*deadlockRetriesExhaustedError); exhausted {
		return false
	}

	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == usql.PgErrDeadlockDetected {
		return true
	}
	// SQLite's shared cache, which sqlitememory uses, locks whole tables and
	// reports a lock cycle between connections as SQLITE_LOCKED ("database table
	// is locked: database is deadlocked"), not SQLITE_BUSY. Concurrent validation
	// reads form that cycle with a spend transaction often enough to fail
	// Test_handleMultipleTx in services/propagation once the validator reads every
	// parent in one joined statement. SQLite's remedy is to roll back and retry,
	// which is what a true return here does.
	var sqliteErr *sqlite.Error
	if errors.As(err, &sqliteErr) && usql.IsSQLiteLockCode(sqliteErr.Code()) {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "SQLSTATE "+usql.PgErrDeadlockDetected) ||
		strings.Contains(msg, "database is locked") || strings.Contains(msg, "database table is locked")
}

// retryOnLockError runs op up to attempts times while it fails with an error
// isDeadlock recognises, and returns its last error. backoff gives the wait
// after the given failed attempt, counting from 1. what names the operation in
// the warning logged before each retry. op must be safe to run again after such
// a failure: a failed statement or rolled-back transaction holds no locks.
func retryOnLockError(ctx context.Context, logger ulogger.Logger, attempts int, backoff func(attempt int) time.Duration, what string, op func() error) error {
	for attempt := 1; ; attempt++ {
		err := op()
		if err == nil || !isDeadlock(err) || attempt >= attempts {
			return err
		}

		logger.Warnf("%s lock error (attempt %d/%d), retrying: %v", what, attempt, attempts, err)

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff(attempt)):
		}
	}
}

// linearLockBackoff waits 10ms more after each failed attempt.
func linearLockBackoff(attempt int) time.Duration {
	return time.Duration(attempt) * 10 * time.Millisecond
}

// setMinedMultiLockBackoff is Create's lock retry budget: 100ms, 200ms, 400ms. On
// sqlitememory a lock error is the engine breaking a cycle with a concurrent create,
// and a wave of concurrent creates re-forms that cycle faster than a 10-20ms backoff
// lets them finish.
func setMinedMultiLockBackoff(attempt int) time.Duration {
	return 100 * time.Millisecond << (attempt - 1)
}

// sqlRows is the part of *sql.Rows the row readers below use.
type sqlRows interface {
	Next() bool
	Scan(dest ...any) error
	Err() error
	Close() error
}

// readExistingHashes reads the hash column of every row and closes rows. An error
// part way through the rows would otherwise read as missing rows, which an UnsetMined
// write tolerates; returned, it fails the chunk, and a lock error retries it.
func readExistingHashes(rows sqlRows) (map[chainhash.Hash]bool, error) {
	defer func() {
		_ = rows.Close()
	}()

	existingHashes := make(map[chainhash.Hash]bool)

	for rows.Next() {
		var hb []byte
		if err := rows.Scan(&hb); err != nil {
			return nil, errors.NewStorageError("SQL error scanning existing hash: %v", err)
		}

		var h chainhash.Hash
		copy(h[:], hb)
		existingHashes[h] = true
	}

	if err := rows.Err(); err != nil {
		return nil, errors.NewStorageError("SQL error reading existing hashes: %v", err)
	}

	return existingHashes, nil
}

// readBlockIDs reads (hash, nullable block id) rows into each hash's block ids and
// closes rows. A hash with no block id is in the map with none. An error part way
// through the rows is returned rather than read as a short list.
func readBlockIDs(rows sqlRows) (map[chainhash.Hash][]uint32, error) {
	defer func() {
		_ = rows.Close()
	}()

	blockIDsMap := make(map[chainhash.Hash][]uint32)

	for rows.Next() {
		var hb []byte
		var blockID *uint32 // nullable from LEFT JOIN
		if err := rows.Scan(&hb, &blockID); err != nil {
			return nil, errors.NewStorageError("SQL error scanning block IDs: %v", err)
		}

		var h chainhash.Hash
		copy(h[:], hb)

		if blockID != nil {
			blockIDsMap[h] = append(blockIDsMap[h], *blockID)
		} else if _, exists := blockIDsMap[h]; !exists {
			// Ensure the hash is in the map even with no block_ids
			blockIDsMap[h] = nil
		}
	}

	if err := rows.Err(); err != nil {
		return nil, errors.NewStorageError("SQL error reading block IDs: %v", err)
	}

	return blockIDsMap, nil
}

// sendSpendBatch is the batcher callback that processes a batch of spend operations
// in a single DB transaction. Called by the go-batcher when the batch is full or
// the timeout fires. Same SQL for both PostgreSQL and SQLite.
// Mirrors aerospike/spend.go sendSpendBatchLua.
//
// Single-phase design: SELECT + UPDATE outputs (validates and marks each output as spent).
// Parents this batch spent or matched then have delete_at_height recomputed by
// setDAHIfPresent, in the same transaction and after the output update.
//
// The batcher is configured with background=false so batch callbacks are serialized.
// This prevents PostgreSQL deadlocks that occur when concurrent batches lock
// overlapping output rows (same transaction_id, different idx) in different orders.
// Aerospike doesn't need this because it uses optimistic single-key operations
// without DB-level row locking.
func (s *Store) sendSpendBatch(batch []*batchSpend) {
	settled := make(chan struct{})
	defer close(settled)
	active := make([]*batchSpend, 0, len(batch))
	for _, item := range batch {
		if item == nil {
			continue
		}
		// Publish settled before the handoff. A failed caller CAS then sees
		// the initialized channel and waits for transaction cleanup.
		item.settled = settled
		if !item.execution.CompareAndSwap(spendQueued, spendExecuting) {
			continue
		}
		active = append(active, item)
	}
	batch = active
	if len(batch) == 0 {
		return
	}
	// A batch containing one call uses that call's cancellation directly.
	// A mixed batch is aborted only once every call in it has ended. One
	// caller's cancellation or wait timeout must not fail the spends of the
	// others: they are still waiting for an answer, and a client that
	// disconnects could otherwise abort every transaction batched with its
	// own. A call that ended before the batch finishes still gets the
	// batch's real answer, since its caller waits for it before any rollback.
	ctx := s.ctx
	primary := batch[0].call
	singleCall := primary != nil
	for _, item := range batch {
		if item.call != primary {
			singleCall = false
			break
		}
	}
	if singleCall {
		ctx = primary.ctx
	} else {
		var release func()
		ctx, release = s.mixedSpendBatchContext(batch)
		defer release()
	}
	defer func() {
		if ctx.Err() != nil {
			for _, item := range active {
				item.interrupted = true
			}
		}
	}()
	s.retrySpendBatchContext(ctx, batch, func(batch []*batchSpend) bool {
		return s.trySendSpendBatch(ctx, batch)
	})
}

// mixedSpendBatchContext returns the context a batch holding several calls runs
// under: the store's, cancelled once every call in the batch has ended. An item
// with no call has no caller that can end, so a batch holding one never aborts.
// The caller defers release once the batch is done.
func (s *Store) mixedSpendBatchContext(batch []*batchSpend) (ctx context.Context, release func()) {
	calls := make(map[*spendCall]struct{})

	for _, item := range batch {
		if item.call == nil {
			return s.ctx, func() {}
		}

		calls[item.call] = struct{}{}
	}

	ctx, cancel := context.WithCancel(s.ctx)

	var remaining atomic.Int64
	remaining.Store(int64(len(calls)))

	stops := make([]func() bool, 0, len(calls))

	for call := range calls {
		stops = append(stops, context.AfterFunc(call.ctx, func() {
			if remaining.Add(-1) == 0 {
				cancel()
			}
		}))
	}

	return ctx, func() {
		for _, stop := range stops {
			stop()
		}

		cancel()
	}
}

// retrySpendBatch runs try over batch until it reports no lock error, and
// answers every item itself when the retries run out or the store context is
// cancelled while waiting.
func (s *Store) retrySpendBatch(batch []*batchSpend, try func([]*batchSpend) bool) {
	s.retrySpendBatchContext(s.ctx, batch, try)
}

func (s *Store) retrySpendBatchContext(ctx context.Context, batch []*batchSpend, try func([]*batchSpend) bool) {
	// Same budget as Create's lock retry (100ms, 200ms, 400ms). On sqlitememory a
	// lock error is the engine breaking a cycle with a concurrent create, and a
	// wave of concurrent creates re-forms that cycle faster than a 10-20ms
	// backoff lets them finish, so the old 30ms budget failed the spend. On
	// Postgres the same budget applies to a real deadlock (40P01), and because
	// the batcher is serialized the spends behind it wait up to ~700ms.
	const maxRetries = 3

	for attempt := 0; ; attempt++ {
		// A retried attempt starts from the store's current state: an input
		// classified idempotent last time may be written fresh this time, and a
		// stale flag would then keep a spend this call wrote out of the rollback.
		for _, item := range batch {
			item.idempotent = false
			item.historical = false
		}

		retryable := try(batch)
		if !retryable {
			return
		}

		if attempt >= maxRetries {
			break
		}

		backoff := time.Duration(100<<attempt) * time.Millisecond
		s.logger.Warnf("[Spend] deadlock or lifted freeze detected (attempt %d/%d), retrying batch of %d items in %v", attempt+1, maxRetries+1, len(batch), backoff)

		select {
		case <-ctx.Done():
			for _, item := range batch {
				item.errCh <- errors.NewStorageError("[Spend] deadlock retry cancelled", ctx.Err())
			}

			return
		case <-time.After(backoff):
		}
	}
	// Exhausted retries — send error to all items
	for _, item := range batch {
		item.errCh <- errors.NewStorageError("[Spend] deadlock or lifted freeze persisted after %d retries", maxRetries)
	}
}

// trySendSpendBatch attempts to process a spend batch in a single DB transaction.
// Returns true if the error was a retryable deadlock and the batch should be retried.
// Returns false if the batch completed (success or non-retryable error) and results
// have been sent to all item errCh channels.
func (s *Store) trySendSpendBatch(ctx context.Context, batch []*batchSpend) (retryable bool) {
	if s.settings.UtxoStore.BatchSQLOperations && s.engine == "postgres" {
		return s.trySendSpendBatchBulk(ctx, batch)
	}
	return s.trySendSpendBatchPerRow(ctx, batch)
}

// spendUpdateRow is one output row the bulk spend UPDATE sets spending data on.
type spendUpdateRow struct {
	batchIdx      int
	transactionID int
	vout          uint32
	spendingData  []byte
	blockHeight   uint32
}

// sortSpendUpdateRows orders rows by (transaction_id, idx), the order every bulk
// spend takes its row locks in.
func sortSpendUpdateRows(rows []spendUpdateRow) {
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].transactionID != rows[j].transactionID {
			return rows[i].transactionID < rows[j].transactionID
		}

		return rows[i].vout < rows[j].vout
	})
}

// spendSelectResult holds the result of a bulk SELECT for a single spend item.
type spendSelectResult struct {
	batchIdx               int
	transactionID          int
	coinbaseSpendingHeight uint32
	utxoHash               []byte
	spendingDataBytes      []byte
	spendingHeight         sql.NullInt64 // the height recorded with spendingDataBytes, NULL when none
	spenderExists          bool          // a transactions row exists for the spender spendingDataBytes names
	frozen                 bool
	conflicting            bool
	locked                 bool
	spendableIn            *uint32
}

// classifyIdempotentMatch answers an input whose output already records exactly
// its spend. recorded is the height stored with that spend and spenderExists
// says whether the spender's transactions row is in the store.
//
// A match is historical by its age (utxo.IsHistoricalSpend); a match with no
// recorded height never is. A historical match
// whose spender has no record is a replay of a transaction the pruner removed,
// and refused. A historical match whose spender is stored is an ordinary match,
// for a transaction that outlived the retention (one that waited unmined, say),
// and reports historical so that no rollback reverses it. A young match is an
// earlier attempt at this call and reports not historical.
func (s *Store) classifyIdempotentMatch(item *batchSpend, recorded sql.NullInt64, spenderExists bool) (historical bool, refused error) {
	retention := s.settings.GetUtxoStoreBlockHeightRetention()
	if !utxo.IsHistoricalSpend(uint32(recorded.Int64), recorded.Valid, item.blockHeight, retention) {
		return false, nil
	}

	if !spenderExists {
		// The output names a spender with no record, recorded long ago. That is
		// a pruned replay, or an earlier attempt that left the spend behind and
		// never created its transaction. Name both heights, so an operator can
		// find and free the output if it is the second.
		s.logger.Warnf("[Spend] refusing %s:%d as a replay of pruned transaction %s: spend recorded at %d, incoming at %d, spender has no record",
			item.spend.TxID, item.spend.Vout, item.spend.SpendingData.TxID, recorded.Int64, item.blockHeight)

		return false, errors.NewUtxoSpendingTxPrunedError(errSpendTxPruned, item.spend.TxID, item.spend.Vout)
	}

	return true, nil
}

// trySendSpendBatchBulk uses bulk SELECT + bulk UPDATE for PostgreSQL.
func (s *Store) trySendSpendBatchBulk(ctx context.Context, batch []*batchSpend) (retryable bool) {
	// The rechecks after the initial SELECT must see commits made since it,
	// regardless of the PostgreSQL role or database's default isolation.
	txn, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		for _, item := range batch {
			item.errCh <- errors.NewStorageError("[Spend] failed to begin transaction", err)
		}
		return false
	}
	defer func() {
		_ = txn.Rollback()
	}()

	// Phase 1: Bulk SELECT — fetch all output states in one query
	// Build VALUES list: (hash, idx, batch_idx)
	var sb strings.Builder
	// The height the output's spend was recorded at, and whether the spender
	// that spend names has a record, come back with the output. Phase 2 uses
	// them only when that recorded spend is exactly the incoming one (see
	// classifyIdempotentMatch). The join finds nothing for an unspent output,
	// whose spending_data is NULL, and Unspend clears the height with the
	// spending data, so a replay after an Unspend meets a free output.
	sb.WriteString(`
		SELECT v.batch_idx,
		       o.transaction_id, o.coinbase_spending_height, o.utxo_hash,
		       o.spending_data, o.frozen OR t.frozen AS frozen, t.conflicting, t.locked, o.spendableIn,
		       o.spending_height, st.id IS NOT NULL
		FROM (VALUES `)
	args := make([]interface{}, 0, len(batch)*3)
	paramIdx := 1
	for i, item := range batch {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(fmt.Sprintf("($%d::bytea,$%d::bigint,$%d::int)", paramIdx, paramIdx+1, paramIdx+2))

		args = append(args, item.spend.TxID[:], item.spend.Vout, i)
		paramIdx += 3
	}
	sb.WriteString(`) AS v(hash,idx,batch_idx)
		JOIN transactions t ON t.hash = v.hash
		JOIN outputs o ON o.transaction_id = t.id AND o.idx = v.idx
		LEFT JOIN transactions st ON st.hash = substring(o.spending_data from 1 for 32)`)

	rows, err := txn.QueryContext(ctx, sb.String(), args...)
	if err != nil {
		if isDeadlock(err) {
			return true
		}
		for _, item := range batch {
			item.errCh <- errors.NewStorageError("[Spend] failed: bulk SELECT outputs", err)
		}
		return false
	}

	// Parse results into a map by batch index
	resultMap := make(map[int]*spendSelectResult, len(batch))
	for rows.Next() {
		r := &spendSelectResult{}
		if err := rows.Scan(&r.batchIdx, &r.transactionID, &r.coinbaseSpendingHeight,
			&r.utxoHash, &r.spendingDataBytes, &r.frozen, &r.conflicting, &r.locked, &r.spendableIn, &r.spendingHeight, &r.spenderExists); err != nil {
			rows.Close()
			if isDeadlock(err) {
				return true
			}
			for _, item := range batch {
				item.errCh <- errors.NewStorageError("[Spend] failed: scanning bulk SELECT results", err)
			}
			return false
		}
		resultMap[r.batchIdx] = r
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		if isDeadlock(err) {
			return true
		}
		for _, item := range batch {
			item.errCh <- errors.NewStorageError("[Spend] failed: reading bulk SELECT results", err)
		}
		return false
	}
	if err := rows.Close(); err != nil {
		if isDeadlock(err) {
			return true
		}
		for _, item := range batch {
			item.errCh <- errors.NewStorageError("[Spend] failed: closing bulk SELECT results", err)
		}
		return false
	}

	if s.afterSpendSelect != nil {
		s.afterSpendSelect()
	}

	// Phase 2: Validate each item and build the bulk UPDATE set
	validationErrors := make(map[int]error, len(batch))
	var toUpdate []spendUpdateRow
	// Parent tx IDs from idempotent re-spends (output already carries matching
	// spending_data). The CTE-based DAH recompute below only covers parents
	// touched by the bulk UPDATE, so it would miss these. Recording them here
	// lets us run a post-UPDATE DAH recompute so parents whose DAH was left
	// NULL by a pre-fix spend still get healed — matching the per-row path.
	idempotentParentIDs := make(map[int]struct{})
	// Note: we intentionally do NOT track conflicting parents as a separate
	// set. The post-UPDATE setDAH loop below already runs for every parent
	// that successfully had an output spent (via dedupedUpdate+updatedSet) or
	// idempotent-matched (via idempotentParentIDs), and setDAH internally
	// handles conflicting-vs-non-conflicting DAH semantics. Because we added
	// "AND NOT t.conflicting" to the CTE's dah_upd clause, conflicting parents
	// are exclusively routed through setDAH — no duplication, no risk of
	// calling setDAH for a parent whose items all ended up in validationErrors.

	for i, item := range batch {
		spend := item.spend
		r, found := resultMap[i]
		if !found {
			validationErrors[i] = errors.NewTxNotFoundError(errOutputNotFound, spend.TxID, spend.Vout)
			continue
		}

		if r.frozen {
			validationErrors[i] = errors.NewUtxoFrozenError(errSpendUtxoFrozen, spend.TxID, spend.Vout)
			continue
		}
		if r.conflicting && !item.ignoreConflicting {
			validationErrors[i] = errors.NewTxConflictingError("[Spend] tx is conflicting for %s:%d", spend.TxID, spend.Vout)
			continue
		}
		if r.locked && !item.ignoreLocked {
			validationErrors[i] = errors.NewTxLockedError("[Spend] utxo is not spendable for %s:%d", spend.TxID, spend.Vout)
			continue
		}
		// spendableIn is the alert system's height-gated hold, not the parent tx's
		// own in-flight commit (that's r.locked, above); it belongs on
		// NewUtxoFrozenError, not NewTxLockedError, otherwise the validator retries
		// a freeze that will not clear for many blocks.
		if r.spendableIn != nil && *r.spendableIn > 0 && item.blockHeight < *r.spendableIn {
			validationErrors[i] = errors.NewUtxoFrozenError("[Spend] utxo %s:%d is not spendable until %d", spend.TxID, spend.Vout, *r.spendableIn)
			continue
		}

		// Check if already spent by a different transaction
		if len(r.spendingDataBytes) > 0 && spend.SpendingData != nil && !bytes.Equal(r.spendingDataBytes, spend.SpendingData.Bytes()) {
			existingSpendData, parseErr := spendpkg.NewSpendingDataFromBytes(r.spendingDataBytes)
			if parseErr != nil {
				validationErrors[i] = errors.NewProcessingError(errFailedCreateSpendingData, parseErr)
				continue
			}
			validationErrors[i] = errors.NewUtxoSpentError(*spend.TxID, spend.Vout, *spend.UTXOHash, existingSpendData)
			continue
		}

		if len(r.spendingDataBytes) > 0 {
			// The output records exactly this spend. A historical record whose
			// spender has no record of its own is a replay of a transaction the
			// pruner removed: refused, and nothing is written.
			historical, refused := s.classifyIdempotentMatch(item, r.spendingHeight, r.spenderExists)
			if refused != nil {
				validationErrors[i] = refused
				continue
			}

			// Idempotent re-spend: same spending data — treat as success without UPDATE.
			// Record the parent so DAH can still be (re)evaluated and heal NULL DAHs
			// left by spends that happened before the DAH-on-spend fix landed.
			idempotentParentIDs[r.transactionID] = struct{}{}
			item.idempotent = !historical
			item.historical = historical
			continue
		}

		if !item.skipUTXOHashCheck && !bytes.Equal(r.utxoHash, spend.UTXOHash[:]) {
			validationErrors[i] = errors.NewUtxoHashMismatchError("[Spend] utxo hash mismatch for %s:%d", spend.TxID, spend.Vout)
			continue
		}
		if r.coinbaseSpendingHeight > 0 && r.coinbaseSpendingHeight > item.blockHeight {
			validationErrors[i] = errors.NewTxCoinbaseImmatureError("[Spend] coinbase utxo not ready to spend for %s:%d, requires height %d, current %d", spend.TxID, spend.Vout, r.coinbaseSpendingHeight, item.blockHeight)
			continue
		}

		toUpdate = append(toUpdate, spendUpdateRow{
			batchIdx:      i,
			transactionID: r.transactionID,
			vout:          spend.Vout,
			spendingData:  spend.SpendingData.Bytes(),
			blockHeight:   item.blockHeight,
		})
	}

	// Phase 3: Deduplicate toUpdate entries targeting the same (transactionID, vout).
	// Within a single UPDATE statement, PostgreSQL can only affect each row once.
	// Duplicate entries fall into two categories:
	//   1. Same spending data (same tx, idempotent re-spend): drop duplicate, mark successful after UPDATE.
	//   2. Different spending data (two competing txs, double-spend): the first arrival wins; record
	//      the second as UTXO_SPENT immediately — do NOT let it silently succeed.
	type utxoKey struct {
		transactionID int
		vout          uint32
	}
	type seenEntry struct {
		batchIdx     int
		spendingData []byte
	}
	seenKeys := make(map[utxoKey]seenEntry, len(toUpdate)) // key -> first entry
	// These conflicts name a winner from this transaction, so they cannot
	// survive any failure after the UPDATE that rolls its writes back.
	uncommittedConflicts := make(map[int]struct{})
	var dedupedUpdate []spendUpdateRow
	for _, u := range toUpdate {
		key := utxoKey{u.transactionID, u.vout}
		if entry, seen := seenKeys[key]; seen {
			if !bytes.Equal(entry.spendingData, u.spendingData) {
				// Two different transactions competing for the same UTXO in this batch.
				// First arrival wins; record the second as a double-spend now.
				spend := batch[u.batchIdx].spend
				existingSpendData, parseErr := spendpkg.NewSpendingDataFromBytes(entry.spendingData)
				if parseErr != nil {
					validationErrors[u.batchIdx] = errors.NewProcessingError(errFailedCreateSpendingData, parseErr)
				} else {
					validationErrors[u.batchIdx] = errors.NewUtxoSpentError(*spend.TxID, spend.Vout, *spend.UTXOHash, existingSpendData)
					uncommittedConflicts[u.batchIdx] = struct{}{}
				}
			}
			// else: same spending data — idempotent re-spend, will be marked successful after UPDATE
		} else {
			seenKeys[key] = seenEntry{batchIdx: u.batchIdx, spendingData: u.spendingData}
			dedupedUpdate = append(dedupedUpdate, u)
		}
	}

	// Take the rows in one consistent order, so two batches that update
	// overlapping outputs lock them in the same order instead of each waiting on
	// the other. Postgres does not promise to visit an UPDATE ... FROM (VALUES)
	// in list order, so this makes a deadlock less likely rather than impossible,
	// and sendSpendBatch keeps its deadlock retries. The dedup above has already
	// settled first-arrival-wins, so sorting here changes no outcome.
	sortSpendUpdateRows(dedupedUpdate)

	// Bulk UPDATE with optimistic locking. Every write of a NULL spending_data
	// also requires frozen = false, so a freeze that commits after the bulk
	// SELECT stops the spend: Postgres re-checks the WHERE against the newest
	// committed row under READ COMMITTED. transactions.frozen is only set when
	// the row is created, so the SELECT's read of it cannot go stale.
	//
	// upd_idem, the arm for an output that already records this spend, and the
	// re-check below catch a concurrent attempt at the same spend that committed
	// after the SELECT. That attempt may have run at a different height, so both
	// read the recorded height and whether the spender exists, and classify the
	// match by age as the SELECT does (lateMatch).
	//
	// When retention > 0, the UPDATE is wrapped in a CTE that also runs a DAH
	// recompute on any parent tx whose last unspent output was just drained.
	// Mirrors aerospike's inline setDeleteAtHeight Lua call; without this, mined
	// txs spent gradually over time never get a DAH and disk usage grows unbounded.
	updatedSet := make(map[int]bool) // batchIdx -> updated

	// lateMatch answers an output that records exactly this spend, written by a
	// concurrent attempt after the SELECT. That attempt's height may be far below
	// this call's, so the match is classified by age as the SELECT's are: a
	// historical one with no spender is refused, and a historical one with a
	// spender is kept out of any rollback.
	lateMatch := func(bIdx int, recorded sql.NullInt64, spenderExists, healDAH bool) {
		item := batch[bIdx]

		historical, refused := s.classifyIdempotentMatch(item, recorded, spenderExists)
		if refused != nil {
			validationErrors[bIdx] = refused
			return
		}

		updatedSet[bIdx] = true

		if healDAH {
			idempotentParentIDs[resultMap[bIdx].transactionID] = struct{}{}
		}

		item.idempotent = !historical
		item.historical = historical
	}
	if len(dedupedUpdate) > 0 {
		retention := s.settings.GetUtxoStoreSpentDeleteRetention()
		wrapDAH := retention > 0

		var ub strings.Builder
		// Both shapes open the same CTE over the VALUES list. The non-DAH branch
		// used to be a single UPDATE ... RETURNING, which cannot report whether a
		// row was already spent by this same spender: RETURNING evaluates against
		// the POST-update row on both engines, so the comparison it returned was
		// unconditionally true and every fresh write came back flagged idempotent.
		// Splitting the write from the already-matching rows is the only way to
		// read that distinction, so both branches now do it.
		ub.WriteString(`WITH v(transaction_id,idx,spending_data,batch_idx,spending_height) AS (VALUES `)
		updateArgs := make([]interface{}, 0, len(dedupedUpdate)*5+1)
		pidx := 1
		for j, u := range dedupedUpdate {
			if j > 0 {
				ub.WriteByte(',')
			}
			ub.WriteString(fmt.Sprintf("($%d::bigint,$%d::bigint,$%d::bytea,$%d::int,$%d::int)", pidx, pidx+1, pidx+2, pidx+3, pidx+4))
			updateArgs = append(updateArgs, u.transactionID, u.vout, u.spendingData, u.batchIdx, u.blockHeight)
			pidx += 5
		}
		if wrapDAH {
			newDAH := int64(s.GetBlockHeight() + 1 + retention)
			dahIdx := pidx
			updateArgs = append(updateArgs, newDAH)
			// In-statement stamp for this path; setDAH below skips when it already holds it.
			flooredDAH := flooredDAHSQL("p.transaction_id", fmt.Sprintf("$%d", dahIdx), retention)
			// Postgres CTEs share a snapshot, so the count(*) over outputs inside
			// dah_upd sees the PRE-update state. "unspent-before == spent_in_batch"
			// ⇔ this batch just drained the tx's last unspent output.
			//
			// We split the UPDATE into two sibling CTEs:
			//   * upd_spent — only rows that were genuinely NULL before this UPDATE,
			//     i.e. truly spent by this batch. These feed the drain check.
			//   * upd_idem  — rows that were already spent with matching spending_data
			//     at statement-snapshot time (idempotent re-spend). Reported as
			//     "updated" so the caller sees success, but NOT counted in
			//     spent_in_batch — otherwise the count would exceed the real
			//     pre-state unspent count and the drain check would falsely miss.
			//
			// Edge case: if a concurrent transaction commits matching
			// spending_data AFTER our statement snapshot is taken, neither CTE
			// catches it (upd_spent's EPQ recheck sees non-NULL, upd_idem's
			// snapshot predicate sees NULL). That race is caught by a second
			// fresh-snapshot re-check after the statement — see the
			// concurrent-idempotent re-check below.
			ub.WriteString(fmt.Sprintf(`),
			upd_spent AS (
				UPDATE outputs o SET spending_data = v.spending_data, spending_height = v.spending_height FROM v
				WHERE o.transaction_id = v.transaction_id AND o.idx = v.idx
				  AND o.spending_data IS NULL
				  AND o.frozen = false
				RETURNING v.batch_idx, o.transaction_id
			),
			upd_idem AS (
				SELECT v.batch_idx, o.spending_height,
				       EXISTS(SELECT 1 FROM transactions st WHERE st.hash = substring(o.spending_data from 1 for 32)) AS spender_exists
				FROM v
				JOIN outputs o
				  ON o.transaction_id = v.transaction_id AND o.idx = v.idx
				WHERE o.spending_data = v.spending_data
			),
			parents AS (
				SELECT transaction_id, count(*) AS spent_in_batch FROM upd_spent GROUP BY transaction_id
			),
			-- Aggregate the pre-update unspent count for every touched parent in
			-- one scan over outputs (driven by the parents set). Avoids the
			-- correlated subquery-per-parent pattern the drain check used to
			-- issue, which scaled with #parents × index lookup rather than
			-- #touched-outputs.
			unspent_before AS (
				SELECT o.transaction_id, count(*) AS n_unspent
				FROM outputs o
				JOIN parents p ON p.transaction_id = o.transaction_id
				WHERE o.spending_data IS NULL
				  AND `+s.inUTXOSetSQL()+`
				GROUP BY o.transaction_id
			),
			parent_dah AS (
				SELECT p.transaction_id, p.spent_in_batch, %s AS new_dah
				FROM parents p
			),
			dah_upd AS (
				UPDATE transactions t SET delete_at_height = p.new_dah
				FROM parent_dah p
				LEFT JOIN unspent_before u ON u.transaction_id = p.transaction_id
				WHERE t.id = p.transaction_id
				  AND t.preserve_until IS NULL
				  AND t.unmined_since IS NULL
				  AND NOT t.conflicting
				  AND EXISTS (SELECT 1 FROM block_ids bi WHERE bi.transaction_id = t.id)
				  AND COALESCE(u.n_unspent, 0) = p.spent_in_batch
				  AND (t.delete_at_height IS NULL OR t.delete_at_height < p.new_dah)
				RETURNING 1
			)
			-- The two arms are reported apart, not unioned blind. upd_idem is a
			-- row whose output already recorded exactly this spend at the
			-- statement's snapshot (committed between the SELECT phase and this
			-- statement), so this call wrote nothing for it. A match committed
			-- after the snapshot is answered by the missed-row re-check below.
			-- Reported as a fresh write it would
			-- join the rollback set and a later failure on a sibling input would
			-- reverse a spend this call never made. See utxo.RollbackSet.
			SELECT batch_idx, false AS idempotent, NULL::bigint AS spending_height, false AS spender_exists FROM upd_spent
			UNION ALL
			SELECT batch_idx, true AS idempotent, spending_height::bigint, spender_exists FROM upd_idem`, flooredDAH))
		} else {
			ub.WriteString(`),
			upd_spent AS (
				UPDATE outputs o
				SET spending_data = v.spending_data, spending_height = v.spending_height
				FROM v
				WHERE o.transaction_id = v.transaction_id AND o.idx = v.idx
				  AND o.spending_data IS NULL
				  AND o.frozen = false
				RETURNING v.batch_idx
			),
			upd_idem AS (
				SELECT v.batch_idx, o.spending_height,
				       EXISTS(SELECT 1 FROM transactions st WHERE st.hash = substring(o.spending_data from 1 for 32)) AS spender_exists
				FROM v
				JOIN outputs o
				  ON o.transaction_id = v.transaction_id AND o.idx = v.idx
				WHERE o.spending_data = v.spending_data
			)
			SELECT batch_idx, false AS idempotent, NULL::bigint AS spending_height, false AS spender_exists FROM upd_spent
			UNION ALL
			SELECT batch_idx, true AS idempotent, spending_height::bigint, spender_exists FROM upd_idem`)
		}

		if spendBeforeWrite != nil {
			spendBeforeWrite()
		}

		uRows, err := txn.QueryContext(ctx, ub.String(), updateArgs...)
		if err != nil {
			if isDeadlock(err) {
				return true
			}
			failSpendBatch(batch, validationErrors, uncommittedConflicts, "[Spend] failed: bulk UPDATE outputs", err)
			return false
		}

		for uRows.Next() {
			var (
				bIdx          int
				wasIdem       bool
				recorded      sql.NullInt64
				spenderExists bool
			)

			if err := uRows.Scan(&bIdx, &wasIdem, &recorded, &spenderExists); err != nil {
				uRows.Close()
				if isDeadlock(err) {
					return true
				}
				failSpendBatch(batch, validationErrors, uncommittedConflicts, "[Spend] failed: scanning bulk UPDATE results", err)
				return false
			}
			if wasIdem && bIdx >= 0 && bIdx < len(batch) && batch[bIdx] != nil {
				lateMatch(bIdx, recorded, spenderExists, false)
				continue
			}

			updatedSet[bIdx] = true
		}
		if err := uRows.Err(); err != nil {
			uRows.Close()
			if isDeadlock(err) {
				return true
			}
			failSpendBatch(batch, validationErrors, uncommittedConflicts, "[Spend] failed: reading bulk UPDATE results", err)
			return false
		}
		if err := uRows.Close(); err != nil {
			if isDeadlock(err) {
				return true
			}
			failSpendBatch(batch, validationErrors, uncommittedConflicts, "[Spend] failed: closing bulk UPDATE results", err)
			return false
		}

		// Check for items that were not updated (concurrent spend between SELECT and UPDATE)
		// First pass: items absent from upd_spent AND upd_idem are candidates
		// for UtxoSpentError. Gather them for a concurrent-idempotent re-check
		// against a fresh snapshot before we finalise the error.
		var missedIdxs []int
		for _, u := range dedupedUpdate {
			if !updatedSet[u.batchIdx] {
				missedIdxs = append(missedIdxs, u.batchIdx)
			}
		}

		// The bulk UPDATE and the sibling upd_idem CTE share one statement
		// snapshot. If a concurrent transaction commits the SAME spending_data
		// on one of our target rows after our snapshot is taken, upd_spent's
		// EPQ recheck will reject the row (spending_data no longer NULL) and
		// upd_idem's snapshot-level predicate won't match it (NULL at snapshot,
		// filter is `= v.spending_data`). The row ends up in neither RETURNING
		// set and would be wrongly marked as UtxoSpentError.
		//
		// Run a second, fresh-snapshot SELECT over the missed rows to catch
		// those concurrent idempotent commits. Anything whose current
		// spending_data matches ours is a successful idempotent spend.
		//
		// The same re-check finds rows a freeze committed after the bulk
		// SELECT: the UPDATE's frozen guard skipped them, and they are still
		// unspent and now frozen. Those get UtxoFrozenError, not UtxoSpentError.
		//
		// A row that is unspent and unfrozen at the re-check had a freeze that made
		// the write miss and was lifted before the re-check. The coin is spendable
		// again, so the batch is retried rather than reporting it spent.
		frozenSet := make(map[int]bool)
		if len(missedIdxs) > 0 {
			if spendBeforeRecheck != nil {
				spendBeforeRecheck()
			}

			var sb strings.Builder
			// A row that now records exactly this spend was written by a concurrent
			// attempt at it after the SELECT found the output unspent. It is
			// classified by age like any match (lateMatch). Any other row
			// is a concurrent spend, a freeze, or a lifted freeze to retry.
			sb.WriteString(`SELECT v.batch_idx,
			       o.spending_data = v.spending_data, o.frozen, o.spending_height::bigint,
			       EXISTS(SELECT 1 FROM transactions st WHERE st.hash = substring(o.spending_data from 1 for 32))
			FROM (VALUES `)
			args := make([]interface{}, 0, len(missedIdxs)*4)
			pidx := 1
			for i, bIdx := range missedIdxs {
				if i > 0 {
					sb.WriteByte(',')
				}
				sb.WriteString(fmt.Sprintf("($%d::bigint,$%d::bigint,$%d::bytea,$%d::int)", pidx, pidx+1, pidx+2, pidx+3))
				spend := batch[bIdx].spend
				r := resultMap[bIdx]
				args = append(args, r.transactionID, spend.Vout, spend.SpendingData.Bytes(), bIdx)
				pidx += 4
			}
			sb.WriteString(`) AS v(transaction_id,idx,spending_data,batch_idx)
			JOIN outputs o ON o.transaction_id = v.transaction_id AND o.idx = v.idx
			WHERE o.spending_data = v.spending_data
			   OR o.spending_data IS NULL`)

			iRows, err := txn.QueryContext(ctx, sb.String(), args...)
			if err != nil {
				if isDeadlock(err) {
					return true
				}
				failSpendBatch(batch, validationErrors, uncommittedConflicts, "[Spend] failed: concurrent-idempotent re-check", err)
				return false
			}
			for iRows.Next() {
				var (
					bIdx          int
					idem          sql.NullBool
					nowFrozen     bool
					recorded      sql.NullInt64
					spenderExists bool
				)
				if err := iRows.Scan(&bIdx, &idem, &nowFrozen, &recorded, &spenderExists); err != nil {
					iRows.Close()
					if isDeadlock(err) {
						return true
					}
					failSpendBatch(batch, validationErrors, uncommittedConflicts, "[Spend] failed: scanning concurrent-idempotent re-check", err)
					return false
				}
				if !idem.Valid { // spending_data IS NULL: unspent now
					if nowFrozen {
						frozenSet[bIdx] = true
						continue
					}
					iRows.Close()
					return true
				}
				if !idem.Bool {
					continue
				}
				// Parent has just had its output confirmed-spent by someone
				// else with our exact spending_data. Treat it as an idempotent
				// match for DAH-healing purposes too.
				lateMatch(bIdx, recorded, spenderExists, true)
			}
			if err := iRows.Err(); err != nil {
				iRows.Close()
				if isDeadlock(err) {
					return true
				}
				failSpendBatch(batch, validationErrors, uncommittedConflicts, "[Spend] failed: reading concurrent-idempotent re-check", err)
				return false
			}
			if err := iRows.Close(); err != nil {
				if isDeadlock(err) {
					return true
				}
				failSpendBatch(batch, validationErrors, uncommittedConflicts, "[Spend] failed: closing concurrent-idempotent re-check", err)
				return false
			}
		}

		// Anything still not in updatedSet after the re-check, and not already
		// answered (a vanished parent, say), is either frozen by a concurrent
		// freeze or a genuine UtxoSpentError (row was concurrently spent by a
		// DIFFERENT spender). Pruned replays never get here: they are refused
		// before the update, from the age of the recorded spend.
		for _, u := range dedupedUpdate {
			if _, answered := validationErrors[u.batchIdx]; answered {
				continue
			}
			if !updatedSet[u.batchIdx] {
				spend := batch[u.batchIdx].spend
				if frozenSet[u.batchIdx] {
					validationErrors[u.batchIdx] = errors.NewUtxoFrozenError(errSpendUtxoFrozen, spend.TxID, spend.Vout)
					continue
				}
				validationErrors[u.batchIdx] = errors.NewUtxoSpentError(*spend.TxID, spend.Vout, *spend.UTXOHash, spend.SpendingData)
			}
		}
		// A duplicate (same UTXO, same spending data) takes its representative's
		// answer, whatever it was. Double-spend duplicates (different spending
		// data) are already in validationErrors and are skipped. The
		// representative can be refused after the dedup: as frozen, or as spent
		// by a concurrent spender. Promoting only successes left a refused
		// representative's duplicate with no entry, so it was signalled nil, and
		// its caller went on as if the spend had succeeded.
		// The duplicate gets its own error value: Spend() joins a tx's input
		// errors in place, so a shared value would chain two callers' errors together.
		for _, u := range toUpdate {
			key := utxoKey{u.transactionID, u.vout}
			if entry, ok := seenKeys[key]; ok && entry.batchIdx != u.batchIdx {
				if !bytes.Equal(entry.spendingData, u.spendingData) {
					continue
				}

				if updatedSet[entry.batchIdx] {
					updatedSet[u.batchIdx] = true
					// The duplicate wrote nothing itself; it is idempotent exactly
					// when its representative is, which decides its rollback.
					batch[u.batchIdx].idempotent = batch[entry.batchIdx].idempotent
					batch[u.batchIdx].historical = batch[entry.batchIdx].historical
				} else if repErr, refused := validationErrors[entry.batchIdx]; refused {
					spend := batch[u.batchIdx].spend
					switch {
					case errors.Is(repErr, errors.ErrUtxoSpendingTxPruned):
						validationErrors[u.batchIdx] = errors.NewUtxoSpendingTxPrunedError(errSpendTxPruned, spend.TxID, spend.Vout)
					case frozenSet[entry.batchIdx]:
						validationErrors[u.batchIdx] = errors.NewUtxoFrozenError(errSpendUtxoFrozen, spend.TxID, spend.Vout)
					default:
						validationErrors[u.batchIdx] = errors.NewUtxoSpentError(*spend.TxID, spend.Vout, *spend.UTXOHash, spend.SpendingData)
					}
				}
			}
		}
	}

	// Post-UPDATE DAH recompute via setDAH for every parent touched by this
	// bulk batch. The CTE's dah_upd clause is an in-statement fast path that
	// succeeds in the single-writer case, but it can miss DAH under concurrent
	// spends of different outputs of the same parent: each statement only sees
	// its own snapshot, so both observe unspent_before > spent_in_batch, skip
	// dah_upd, and leave DAH NULL even though the parent is fully drained
	// after both commits. Calling setDAH afterwards locks the row and then reads
	// in a fresh statement under READ COMMITTED, which sees (a) the latest
	// committed writes of any concurrent spend plus (b) this transaction's own
	// pending writes — so whoever commits last correctly deterministically sets DAH.
	//
	// setDAH is idempotent w.r.t. the CTE: if the CTE already set DAH to
	// newDAH, setDAH sees conditions met + existingDAH >= newDAH and skips the
	// write. Extra round-trip cost is O(distinct parents), bounded by batch size.
	//
	// The set also includes idempotent parents (Phase 1 SELECT already showed
	// the output spent with matching spending_data — the CTE skips them).
	// Conflicting parents are NOT tracked separately: they arrive via the
	// same dedupedUpdate / idempotent paths whenever a spend actually targets
	// them, and setDAH internally picks the conflicting-DAH semantics.
	touchedParents := make(map[int]struct{}, len(dedupedUpdate)+len(idempotentParentIDs))
	for _, u := range dedupedUpdate {
		// Only count parents whose UPDATE actually landed — avoids issuing
		// setDAH for rows lost to a concurrent spender (UtxoSpentError path).
		if updatedSet[u.batchIdx] {
			touchedParents[u.transactionID] = struct{}{}
		}
	}
	for p := range idempotentParentIDs {
		touchedParents[p] = struct{}{}
	}
	if s.settings.GetUtxoStoreSpentDeleteRetention() > 0 && len(touchedParents) > 0 {
		// Sort parent IDs before calling setDAH so concurrent bulk batches
		// acquire row locks on `transactions` in a deterministic order. Map
		// iteration is randomised per-run, which under contention would
		// otherwise inflate deadlock rates.
		sortedParents := make([]int, 0, len(touchedParents))
		for parentID := range touchedParents {
			sortedParents = append(sortedParents, parentID)
		}
		sort.Ints(sortedParents)
		for _, parentID := range sortedParents {
			present, err := s.setDAHIfPresent(ctx, txn, parentID)
			if err != nil {
				if isDeadlock(err) {
					return true
				}
				failSpendBatch(batch, validationErrors, uncommittedConflicts, "[Spend] failed to recompute DAH for bulk spend fallback", err)
				return false
			}

			if !present {
				// The pruner deleted this parent while the batch waited for its row lock.
				// Only the spends of that parent are affected: they get the answer a
				// parent that was already gone gives, and the rest of the batch commits.
				for i, item := range batch {
					if _, answered := validationErrors[i]; answered {
						continue
					}

					if r, ok := resultMap[i]; ok && r.transactionID == parentID {
						validationErrors[i] = errors.NewTxNotFoundError(errOutputNotFound, item.spend.TxID, item.spend.Vout)
						item.idempotent = false
						item.historical = false
					}
				}
			}
		}
	}

	// Commit
	if err := txn.Commit(); err != nil {
		if isDeadlock(err) {
			return true
		}
		failSpendBatch(batch, validationErrors, uncommittedConflicts, "[Spend] failed to commit transaction", err)
		return false
	}

	// Signal results
	for i, item := range batch {
		if valErr, ok := validationErrors[i]; ok {
			item.errCh <- valErr
		} else {
			item.errCh <- nil // success
		}
	}
	return false
}

// failSpendBatch answers every item of a bulk spend batch after a statement of
// the batch failed. An item the batch has already refused keeps its refusal,
// except a conflict in uncommittedConflicts: it names a winner whose write the
// rollback undoes, so it gets the storage error. Every other item gets a
// storage error built from msg and err. Every
// failure arm of the bulk path that runs once validationErrors exists goes
// through here. Overwriting a refusal with a storage error turned a final
// rejection into one the caller retries, and it hid a pruned-replay answer from
// utxo.AnyPrunedReplay, so the rollback reversed idempotent matches that are
// confirmed historical spends (utxo.RollbackSet).
func failSpendBatch(batch []*batchSpend, validationErrors map[int]error, uncommittedConflicts map[int]struct{}, msg string, err error) {
	for i := range uncommittedConflicts {
		delete(validationErrors, i)
	}

	for i, item := range batch {
		if valErr, ok := validationErrors[i]; ok {
			item.errCh <- valErr
		} else {
			item.errCh <- errors.NewStorageError(msg, err)
		}
	}
}

// trySendSpendBatchPerRow processes a spend batch with per-row SELECT+UPDATE (original behavior).
// Used for SQLite or when BatchSQLOperations is disabled.
func (s *Store) trySendSpendBatchPerRow(ctx context.Context, batch []*batchSpend) (retryable bool) {
	var txOptions *sql.TxOptions
	if s.engine == "postgres" {
		// Match the bulk path's isolation; keep SQLite's defaults.
		txOptions = &sql.TxOptions{Isolation: sql.LevelReadCommitted}
	}
	txn, err := s.db.BeginTx(ctx, txOptions)
	if err != nil {
		for _, item := range batch {
			item.errCh <- errors.NewStorageError("[Spend] failed to begin transaction", err)
		}
		return false
	}
	defer func() {
		_ = txn.Rollback()
	}()

	q1 := `
		SELECT
		 o.transaction_id
		,o.coinbase_spending_height
		,o.utxo_hash
		,o.spending_data
		,o.frozen OR t.frozen AS frozen
		,t.conflicting
		,t.locked
		,o.spendableIn
		,o.spending_height
		,EXISTS (SELECT 1 FROM transactions st WHERE st.hash = substr(o.spending_data, 1, 32))
		FROM outputs o
		JOIN transactions t ON o.transaction_id = t.id
		WHERE t.hash = $1
		AND o.idx = $2
	`

	// Optimistic locking: spending_data IS NULL guard prevents concurrent double-spend.
	// The frozen guard makes the write re-check a freeze that committed after q1 read
	// the row: under READ COMMITTED Postgres re-evaluates this WHERE against the newest
	// committed row, so the spend writes nothing instead of spending a frozen coin.
	// transactions.frozen is only set when the row is created, so q1's read of it
	// cannot go stale and needs no guard here. A concurrent attempt at
	// the same spend that commits after q1 saw the output unspent makes this
	// write miss. The recheck below then reads that match's height and spender
	// and classifies it by age, as q1's matches and the bulk path's are.
	q2 := `
		UPDATE outputs
		SET spending_data = $1, spending_height = $4
		WHERE transaction_id = $2
		AND idx = $3
		AND spending_data IS NULL
		AND frozen = false
	`

	// qRow reads the row again when q2 wrote nothing, to tell a freeze from a spend.
	qRow := `
		SELECT spending_data, frozen, spending_height,
		       EXISTS (SELECT 1 FROM transactions st WHERE st.hash = substr(spending_data, 1, 32))
		FROM outputs
		WHERE transaction_id = $1
		AND idx = $2
	`

	successItems := make([]*batchSpend, 0, len(batch))
	spentParentIDs := make(map[int]struct{}, len(batch))  // distinct parent tx ids whose outputs were just spent
	parentOfItem := make(map[*batchSpend]int, len(batch)) // the parent each success item spends
	vanished := make(map[*batchSpend]error)               // success items whose parent the prune deleted
	validationErrors := make(map[int]error)               // index -> validation error (non-retryable)
	aborted := false

	// q1 reads this transaction's own uncommitted writes, so a later claim on an
	// output written earlier in the batch gets a conflict naming that winner. Such
	// a conflict cannot survive a rollback of the winner's write.
	type writtenOutput struct{ transactionID, vout int }
	writtenOutputs := make(map[writtenOutput]struct{}, len(batch))
	uncommittedConflicts := make(map[int]struct{})
	// A rollback replaces each such conflict with a storage error, answered once.
	dropUncommittedConflicts := func(batchItems []*batchSpend, message string, cause error) {
		for i := range uncommittedConflicts {
			delete(validationErrors, i)
			batchItems[i].errCh <- errors.NewStorageError(message, cause)
		}
	}

	// Phase 1: SELECT + validate + UPDATE outputs
	for i, item := range batch {
		if aborted {
			item.errCh <- errors.NewStorageError("[Spend] batch aborted due to previous DB error")
			continue
		}

		spend := item.spend

		var (
			transactionID          int
			coinbaseSpendingHeight uint32
			utxoHash               []byte
			spendingDataBytes      []byte
			spendingHeight         sql.NullInt64
			spenderExists          bool
			frozen                 bool
			conflicting            bool
			locked                 bool
			spendableIn            *uint32
		)

		err = txn.QueryRowContext(ctx, q1, spend.TxID[:], spend.Vout).Scan(
			&transactionID, &coinbaseSpendingHeight, &utxoHash,
			&spendingDataBytes, &frozen, &conflicting, &locked, &spendableIn, &spendingHeight, &spenderExists,
		)
		if s.afterSpendSelect != nil {
			s.afterSpendSelect()
		}
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				validationErrors[i] = errors.NewTxNotFoundError(errOutputNotFound, spend.TxID, spend.Vout)
				continue
			}
			if isDeadlock(err) {
				return true // retryable
			}
			item.errCh <- errors.NewStorageError("[Spend] failed: SELECT output %s:%d - %v", spend.TxID, spend.Vout, err)
			aborted = true
			continue
		}

		// Validate the UTXO state
		if frozen {
			validationErrors[i] = errors.NewUtxoFrozenError(errSpendUtxoFrozen, spend.TxID, spend.Vout)
			continue
		}

		if conflicting && !item.ignoreConflicting {
			validationErrors[i] = errors.NewTxConflictingError("[Spend] tx is conflicting for %s:%d", spend.TxID, spend.Vout)
			continue
		}

		if locked && !item.ignoreLocked {
			validationErrors[i] = errors.NewTxLockedError("[Spend] utxo is not spendable for %s:%d", spend.TxID, spend.Vout)
			continue
		}

		// spendableIn is the alert system's height-gated hold, not the parent tx's
		// own in-flight commit (that's locked, above); it belongs on
		// NewUtxoFrozenError, not NewTxLockedError, otherwise the validator retries
		// a freeze that will not clear for many blocks.
		if spendableIn != nil && *spendableIn > 0 && item.blockHeight < *spendableIn {
			validationErrors[i] = errors.NewUtxoFrozenError("[Spend] utxo %s:%d is not spendable until %d", spend.TxID, spend.Vout, *spendableIn)
			continue
		}

		// Check if already spent by a different transaction
		if len(spendingDataBytes) > 0 && spend.SpendingData != nil && !bytes.Equal(spendingDataBytes, spend.SpendingData.Bytes()) {
			existingSpendData, parseErr := spendpkg.NewSpendingDataFromBytes(spendingDataBytes)
			if parseErr != nil {
				validationErrors[i] = errors.NewProcessingError(errFailedCreateSpendingData, parseErr)
				continue
			}
			validationErrors[i] = errors.NewUtxoSpentError(*spend.TxID, spend.Vout, *spend.UTXOHash, existingSpendData)
			if _, written := writtenOutputs[writtenOutput{transactionID, int(spend.Vout)}]; written {
				uncommittedConflicts[i] = struct{}{}
			}
			continue
		}

		// The output records exactly this spend: refuse it when it is a historical
		// match with no spender record, a replay of a transaction the pruner
		// removed. See classifyIdempotentMatch.
		matchHistorical := false
		if len(spendingDataBytes) > 0 && spend.SpendingData != nil {
			var refused error
			if matchHistorical, refused = s.classifyIdempotentMatch(item, spendingHeight, spenderExists); refused != nil {
				validationErrors[i] = refused
				continue
			}
		}

		// Check UTXO hash matches
		if !item.skipUTXOHashCheck && !bytes.Equal(utxoHash, spend.UTXOHash[:]) {
			validationErrors[i] = errors.NewUtxoHashMismatchError("[Spend] utxo hash mismatch for %s:%d", spend.TxID, spend.Vout)
			continue
		}

		// Check coinbase maturity
		if coinbaseSpendingHeight > 0 && coinbaseSpendingHeight > item.blockHeight {
			validationErrors[i] = errors.NewTxCoinbaseImmatureError("[Spend] coinbase utxo not ready to spend for %s:%d, requires height %d, current %d", spend.TxID, spend.Vout, coinbaseSpendingHeight, item.blockHeight)
			continue
		}

		if spendBeforeWrite != nil {
			spendBeforeWrite()
		}

		// UPDATE outputs with optimistic locking
		result, err := txn.ExecContext(ctx, q2, spend.SpendingData.Bytes(), transactionID, spend.Vout, item.blockHeight)
		if err != nil {
			if isDeadlock(err) {
				return true // retryable
			}
			item.errCh <- errors.NewStorageError("[Spend] failed: UPDATE outputs for %s:%d", spend.TxID, spend.Vout, err)
			aborted = true
			continue
		}

		affected, err := result.RowsAffected()
		if err != nil {
			item.errCh <- errors.NewStorageError("[Spend] failed getting affected rows for %s:%d", spend.TxID, spend.Vout, err)
			aborted = true
			continue
		}

		if affected == 0 {
			// Idempotent re-spend: same tx spending the same output again.
			// Still record the parent so DAH can be (re)evaluated — this heals DAHs
			// that an earlier spend (before the DAH-on-spend fix) failed to set.
			if len(spendingDataBytes) > 0 && spend.SpendingData != nil && bytes.Equal(spendingDataBytes, spend.SpendingData.Bytes()) {
				item.idempotent = !matchHistorical
				item.historical = matchHistorical
				successItems = append(successItems, item)
				parentOfItem[item] = transactionID
				spentParentIDs[transactionID] = struct{}{}
				continue
			}
			// Frozen or spent by a different tx between SELECT and UPDATE. Read the
			// row again, in a fresh statement snapshot, to say which.
			if spendBeforeRecheck != nil {
				spendBeforeRecheck()
			}

			var (
				currentSpendingData   []byte
				currentFrozen         bool
				currentHeight         sql.NullInt64
				currentSpenderPresent bool
			)

			if err = txn.QueryRowContext(ctx, qRow, transactionID, spend.Vout).Scan(&currentSpendingData, &currentFrozen, &currentHeight, &currentSpenderPresent); err != nil {
				// The output was deleted after q1 read it: fail this item only, as q1 does.
				if errors.Is(err, sql.ErrNoRows) {
					validationErrors[i] = errors.NewTxNotFoundError(errOutputNotFound, spend.TxID, spend.Vout)
					continue
				}
				if isDeadlock(err) {
					return true // retryable
				}
				item.errCh <- errors.NewStorageError("[Spend] failed: re-reading output %s:%d", spend.TxID, spend.Vout, err)
				aborted = true
				continue
			}

			if len(currentSpendingData) == 0 {
				if currentFrozen {
					validationErrors[i] = errors.NewUtxoFrozenError(errSpendUtxoFrozen, spend.TxID, spend.Vout)
					continue
				}

				// A freeze made the write miss and was lifted before this read, so the
				// coin is unspent and spendable again. Reporting it spent would mark the
				// spending tx as conflicting, so retry the batch instead.
				return true
			}

			if spend.SpendingData != nil && bytes.Equal(currentSpendingData, spend.SpendingData.Bytes()) {
				// A concurrent attempt at this same spend committed after q1. It may
				// have run at a much lower height, so classify it by age as q1's
				// matches are: a historical match with no spender is refused, and one
				// with a spender stays out of any rollback.
				historical, refused := s.classifyIdempotentMatch(item, currentHeight, currentSpenderPresent)
				if refused != nil {
					validationErrors[i] = refused
					continue
				}

				item.idempotent = !historical
				item.historical = historical
				successItems = append(successItems, item)
				parentOfItem[item] = transactionID
				spentParentIDs[transactionID] = struct{}{}
				continue
			}

			// spendingDataBytes was NULL from SELECT (WHERE spending_data IS NULL),
			// so we don't have the actual conflicting spender — use current spend data.
			validationErrors[i] = errors.NewUtxoSpentError(*spend.TxID, spend.Vout, *spend.UTXOHash, spend.SpendingData)
			continue
		}

		writtenOutputs[writtenOutput{transactionID, int(spend.Vout)}] = struct{}{}
		successItems = append(successItems, item)
		parentOfItem[item] = transactionID
		spentParentIDs[transactionID] = struct{}{}
	}

	// If aborted, roll back — send errors for items not yet notified
	if aborted {
		dropUncommittedConflicts(batch, "[Spend] batch rolled back due to DB error", nil)
		for i, item := range batch {
			if valErr, ok := validationErrors[i]; ok {
				item.errCh <- valErr
			}
			// Items that already received errors via errCh (DB errors) or
			// successItems are handled: successItems get rollback error below
		}
		for _, item := range successItems {
			item.errCh <- errors.NewStorageError("[Spend] batch rolled back due to DB error")
		}
		return false
	}

	// Recompute DAH for every parent tx whose outputs were just spent. Mirrors
	// aerospike's inline setDeleteAtHeight Lua call — if this batch drained the
	// last unspent output of a mined, on-longest-chain tx, setDAH sets DAH so
	// the pruner can later reclaim it. Without this, mined txs spent gradually
	// over time never become prunable and disk usage grows unbounded.
	//
	// Sort parent IDs so concurrent per-row batches acquire row locks in a
	// deterministic order and don't deadlock on cross-batch lock orderings.
	sortedSpentParents := make([]int, 0, len(spentParentIDs))
	for parentID := range spentParentIDs {
		sortedSpentParents = append(sortedSpentParents, parentID)
	}
	sort.Ints(sortedSpentParents)
	for _, parentID := range sortedSpentParents {
		present, err := s.setDAHIfPresent(ctx, txn, parentID)
		if err != nil {
			if isDeadlock(err) {
				return true
			}
			dropUncommittedConflicts(batch, "[Spend] failed to recompute DAH", err)
			for i, item := range batch {
				if valErr, ok := validationErrors[i]; ok {
					item.errCh <- valErr
				}
			}
			for _, item := range successItems {
				item.errCh <- errors.NewStorageError("[Spend] failed to recompute DAH", err)
			}
			return false
		}

		if !present {
			// The pruner deleted this parent while the batch waited for its row lock. Only
			// the spends of that parent are affected: they get the answer a parent that was
			// already gone gives, and the rest of the batch commits.
			for _, item := range successItems {
				if parentOfItem[item] == parentID {
					vanished[item] = errors.NewTxNotFoundError(errOutputNotFound, item.spend.TxID, item.spend.Vout)
					item.idempotent = false
					item.historical = false
				}
			}
		}
	}

	// Commit
	if err := txn.Commit(); err != nil {
		if isDeadlock(err) {
			return true // retryable
		}
		dropUncommittedConflicts(batch, "[Spend] failed to commit transaction", err)
		for i, item := range batch {
			if valErr, ok := validationErrors[i]; ok {
				item.errCh <- valErr
			}
		}
		for _, item := range successItems {
			item.errCh <- errors.NewStorageError("[Spend] failed to commit transaction", err)
		}
		return false
	}

	// Signal results: validation errors and successes
	for i, item := range batch {
		if valErr, ok := validationErrors[i]; ok {
			item.errCh <- valErr
		}
	}
	for _, item := range successItems {
		item.errCh <- vanished[item]
	}
	return false
}

// minedFloorSQL returns a SQL expression for the lowest delete_at_height a row may
// carry once it has been mined: its highest block height plus retention. It is NULL
// for a row with no block_ids rows, so a comparison against it is never true and
// callers fall through to their unfloored branch. retention is an integer, not user
// input, so it is formatted in rather than bound.
func minedFloorSQL(txIDExpr string, retention uint32) string {
	return fmt.Sprintf("(SELECT MAX(bi.block_height) + %d FROM block_ids bi WHERE bi.transaction_id = %s)", retention, txIDExpr)
}

// flooredDAHSQL wraps a delete_at_height stamp so it is never below the row's mined
// floor. A stamp taken from the store's cached tip lags the block being processed,
// and the pruner deletes purely on the stamp, so a record could be pruned inside the
// retention window of the block it was mined in. The floor only ever raises a stamp.
func flooredDAHSQL(txIDExpr, newDAHExpr string, retention uint32) string {
	floor := minedFloorSQL(txIDExpr, retention)

	return fmt.Sprintf("CASE WHEN %[1]s > %[2]s THEN %[1]s ELSE %[2]s END", floor, newDAHExpr)
}

// setDAHBeforeWrite runs between the eligibility read and the write in setDAH. It is nil
// outside tests, which use it to interleave a competing writer.
var setDAHBeforeWrite func()

// setDAHAfterRead runs in setDAH right after the eligibility read, before any decision.
// It is nil outside tests. Unlike setDAHBeforeWrite it also runs when setDAH decides to
// write nothing.
var setDAHAfterRead func()

// setMinedAfterBlockIDs runs in setMinedMultiChunk between the block_ids write and the
// transactions UPDATE. It is nil outside tests, which use it to run a spend's setDAH
// inside that window.
var setMinedAfterBlockIDs func()

// spendBeforeWrite runs in both spend paths after the outputs have been read and
// checked and before the spend is written. It is nil outside tests, which use it to
// commit a freeze inside that gap.
var spendBeforeWrite func()

// spendBeforeRecheck runs in both spend paths after a guarded write missed a row and
// before the row is read again. It is nil outside tests, which use it to undo a freeze
// inside that gap.
var spendBeforeRecheck func()

// spendBeforeRollbackProbe runs when a failed Spend hands its rollback set to
// probeAndRollbackPartialSpends, before the existence probe. It is nil outside
// tests, which use it to commit a concurrent change after the spend's reads.
var spendBeforeRollbackProbe func()

// setDAHAfterLock runs in setDAH right after the Postgres row lock is taken and before
// the eligibility read. It is nil outside tests, which use it to observe lock order and
// to complete a lock cycle.
var setDAHAfterLock func(transactionID int)

// setDAH recomputes the delete_at_height of one transaction row. A row that is gone has
// nothing to stamp, so that is not an error: see setDAHIfPresent.
func (s *Store) setDAH(ctx context.Context, txn *sql.Tx, transactionID int) error {
	_, err := s.setDAHIfPresent(ctx, txn, transactionID)

	return err
}

// setDAHIfPresent is setDAH, and reports whether the row was there. The row is gone when the
// pruner deleted it while this transaction waited for the row lock (the pruner locks every
// candidate until it commits), or on SQLite when it was deleted before the read. A deleted
// row has nothing to stamp. Failing on it would answer every other spend of a batch with a
// storage error for a parent that only one of them touched, so the caller decides what the
// spends on that parent get.
func (s *Store) setDAHIfPresent(ctx context.Context, txn *sql.Tx, transactionID int) (present bool, err error) {
	if s.settings.GetUtxoStoreSpentDeleteRetention() == 0 {
		return true, nil
	}

	// Postgres: lock the row in its own statement before the read below, so the read
	// sees every committed writer and none can change eligibility until this
	// transaction ends. SQLite takes no lock: its single writer and the caller's open
	// write transaction already serialise these writers.
	if s.engine == "postgres" {
		var lockedID int

		if lockErr := txn.QueryRowContext(ctx, "SELECT id FROM transactions WHERE id = $1 FOR NO KEY UPDATE", transactionID).Scan(&lockedID); lockErr != nil {
			if errors.Is(lockErr, sql.ErrNoRows) {
				return false, nil
			}

			return false, errors.NewStorageError("[setDAH] error locking transaction %d", transactionID, lockErr)
		}

		if setDAHAfterLock != nil {
			setDAHAfterLock(transactionID)
		}
	}

	// Check transaction state: unspent outputs, conflicting, mined status, longest chain.
	// Mirrors aerospike setDeleteAtHeight which requires:
	//   allSpent AND hasBlockIDs AND isOnLongestChain (for non-conflicting txs)
	qUnspent := `
		SELECT count(o.idx), t.conflicting, t.preserve_until IS NOT NULL,
		       EXISTS(SELECT 1 FROM block_ids WHERE transaction_id = t.id) AS has_blocks,
		       t.unmined_since IS NULL AS is_on_longest_chain,
		       t.delete_at_height,
		       (SELECT MAX(bi.block_height) FROM block_ids bi WHERE bi.transaction_id = t.id) AS max_block_height
		FROM transactions t
		LEFT JOIN outputs o ON t.id = o.transaction_id
		   AND o.spending_data IS NULL
		   AND ` + s.inUTXOSetSQL() + `
		WHERE t.id = $1
		GROUP BY t.id
	`

	var (
		unspent              int
		conflicting          bool
		hasPreserveUntil     bool
		hasBlocks            bool
		isOnLongestChain     bool
		existingDAH          sql.NullInt64
		maxBlockHeight       sql.NullInt64
		deleteAtHeightOrNull sql.NullInt64
	)

	if scanErr := txn.QueryRowContext(ctx, qUnspent, transactionID).Scan(&unspent, &conflicting, &hasPreserveUntil, &hasBlocks, &isOnLongestChain, &existingDAH, &maxBlockHeight); scanErr != nil {
		if errors.Is(scanErr, sql.ErrNoRows) {
			return false, nil
		}

		return false, errors.NewStorageError("[setDAH] error checking for unspent outputs for %d", transactionID, scanErr)
	}

	if setDAHAfterRead != nil {
		setDAHAfterRead()
	}

	// If preserve_until is set, don't touch DAH (mirrors aerospike)
	if hasPreserveUntil {
		return true, nil
	}

	retention := s.settings.GetUtxoStoreSpentDeleteRetention()
	// +1 because blockHeight is updated asynchronously via blockchain notifications
	// and lags behind during block processing (mirrors aerospike set_mined.go:162)
	newDAH := int64(s.GetBlockHeight() + 1 + retention)

	// never stamp a mined record below its highest block height + retention: the cached
	// tip above lags the block being processed and the pruner deletes purely on the stamp
	minedFloor := int64(-1)
	if maxBlockHeight.Valid {
		minedFloor = maxBlockHeight.Int64 + int64(retention)
		if minedFloor > newDAH {
			newDAH = minedFloor
		}
	}

	if conflicting {
		// Conflicting: set DAH only if not already set (mirrors aerospike line 944-951),
		// but raise one stamped from a lagging tip before the record was mined
		if !existingDAH.Valid {
			_ = deleteAtHeightOrNull.Scan(newDAH)
		} else if existingDAH.Int64 < minedFloor {
			_ = deleteAtHeightOrNull.Scan(minedFloor)
		} else {
			// Keep existing DAH
			deleteAtHeightOrNull = existingDAH
		}
	} else if unspent == 0 && hasBlocks && isOnLongestChain {
		// All outputs spent AND mined AND on longest chain: set/bump DAH
		// Mirrors aerospike: allSpent AND hasBlockIDs AND isOnLongestChain
		if !existingDAH.Valid || existingDAH.Int64 < newDAH {
			_ = deleteAtHeightOrNull.Scan(newDAH)
		} else {
			// Keep existing higher DAH
			deleteAtHeightOrNull = existingDAH
		}
	} else if existingDAH.Valid {
		// Conditions no longer met (e.g., unspend, no longer on longest chain):
		// Clear DAH (mirrors aerospike clearing DAH when conditions aren't met)
		// deleteAtHeightOrNull stays NULL
	}
	// else: conditions not met and no existing DAH, leave as NULL

	// Write only to raise or clear. A decision at or below the stored stamp, or a NULL
	// over a NULL, writes nothing, which saves a needless write on the bulk path.
	if !deleteAtHeightOrNull.Valid && !existingDAH.Valid {
		return true, nil
	}

	if deleteAtHeightOrNull.Valid && existingDAH.Valid && existingDAH.Int64 >= deleteAtHeightOrNull.Int64 {
		return true, nil
	}

	if setDAHBeforeWrite != nil {
		setDAHBeforeWrite()
	}

	return true, s.writeDAH(ctx, txn, transactionID, deleteAtHeightOrNull, retention)
}

// writeDAH stores a delete_at_height decision taken under the row lock (Postgres). A
// value is raised to the row's mined floor and never lowers a stamp already stored, as
// a second guard. The query text is constant and the retention is bound as $3. A NULL
// clears the stamp. A row that PreserveTransactions protects is left untouched.
func (s *Store) writeDAH(ctx context.Context, txn *sql.Tx, transactionID int, value sql.NullInt64, retention uint32) error {
	const qUpdate = `
		UPDATE transactions
		SET delete_at_height = CASE
		        WHEN preserve_until IS NOT NULL THEN delete_at_height
		        WHEN CAST($2 AS BIGINT) IS NULL THEN NULL
		        WHEN delete_at_height IS NOT NULL AND delete_at_height > (
		            CASE WHEN (SELECT MAX(bi.block_height) + CAST($3 AS BIGINT) FROM block_ids bi WHERE bi.transaction_id = transactions.id) > CAST($2 AS BIGINT) THEN (SELECT MAX(bi.block_height) + CAST($3 AS BIGINT) FROM block_ids bi WHERE bi.transaction_id = transactions.id) ELSE CAST($2 AS BIGINT) END
		        ) THEN delete_at_height
		        ELSE (
		            CASE WHEN (SELECT MAX(bi.block_height) + CAST($3 AS BIGINT) FROM block_ids bi WHERE bi.transaction_id = transactions.id) > CAST($2 AS BIGINT) THEN (SELECT MAX(bi.block_height) + CAST($3 AS BIGINT) FROM block_ids bi WHERE bi.transaction_id = transactions.id) ELSE CAST($2 AS BIGINT) END
		        )
		    END
		WHERE id = $1
	`

	if _, err := txn.ExecContext(ctx, qUpdate, transactionID, value, int64(retention)); err != nil {
		return errors.NewStorageError("[setDAH] error setting DAH for %d", transactionID, err)
	}

	return nil
}

// Unspend reverses a previous spend operation, marking UTXOs as unspent.
// This removes the spending transaction ID and any expiration timestamp.
// Commonly used during blockchain reorganizations.
//
// The parents' locked flag and deletion date are written once per parent in
// ascending id order, the order the spend batches lock them in, and the whole
// transaction retries a PostgreSQL deadlock with the spend batch's budget.
func (s *Store) Unspend(ctx context.Context, spends []*utxo.Spend, flagAsLocked ...bool) (err error) {
	defer wrapDriverFault(&err)

	const maxRetries = 3

	for attempt := 0; ; attempt++ {
		err := s.unspendOnce(ctx, spends, flagAsLocked...)
		if !isDeadlock(err) {
			return err
		}

		if attempt >= maxRetries {
			return &deadlockRetriesExhaustedError{errors.NewStorageError("[Unspend] deadlock persisted after %d retries", maxRetries, err)}
		}

		backoff := time.Duration(100<<attempt) * time.Millisecond
		s.logger.Warnf("[Unspend] deadlock detected (attempt %d/%d), retrying %d spends in %v", attempt+1, maxRetries+1, len(spends), backoff)

		select {
		case <-ctx.Done():
			return errors.NewStorageError("[Unspend] deadlock retry cancelled", ctx.Err())
		case <-time.After(backoff):
		}
	}
}

func (s *Store) unspendOnce(ctx context.Context, spends []*utxo.Spend, flagAsLocked ...bool) error {
	txn, err := s.db.Begin()
	if err != nil {
		return err
	}

	defer func() {
		_ = txn.Rollback()
	}()

	// Match-on-spending_data is the safety guarantee: we only clear spending_data
	// when the caller's expected value matches what's stored. This prevents a stale
	// or wrong Spend record from silently wiping the legitimate spend.
	// SpendingData is mandatory: every production caller derives spends from
	// Spend()/SetConflicting()/GetSpends(), all of which populate it.
	q1 := `
		UPDATE outputs
		SET spending_data = NULL, spending_height = NULL
		WHERE transaction_id IN (
			SELECT id FROM transactions WHERE hash = $1
		)
		AND idx = $2
		AND spending_data = $3
		RETURNING transaction_id
	`

	// qFindTxID runs after q1 returns 0 rows. Unspend is idempotent: if the output
	// row exists but our caller doesn't own the spend (stored data is NULL or
	// belongs to someone else), we no-op on spending_data but still need the
	// transaction_id to apply the DAH housekeeping below. Only a missing row is a
	// real error (NotFound). Mirrors stores/utxo/aerospike/teranode.lua where the
	// unspend UDF returns STATUS_OK with no bin mutation for the same non-owning
	// cases.
	qFindTxID := `
		SELECT transaction_id FROM outputs
		WHERE transaction_id IN (
			SELECT id FROM transactions WHERE hash = $1
		)
		AND idx = $2
	`

	// Only touch the parent's locked flag when the caller explicitly supplies one.
	// The Aerospike unspend UDF never mutates locked (it is cleared on setMined),
	// so a plain spend-rollback (no flagAsLocked) must leave locked untouched here
	// too — otherwise an overlapping rollback would clear an independently-set 2PC
	// locked flag and make a parent's outputs spendable before 2PC completes.
	// No caller in teranode passes the flag: conflict processing locks and
	// unlocks parents through SetConflictLocks, which checks the lock's owner.
	flagLockedProvided := len(flagAsLocked) > 0

	locked := false
	if flagLockedProvided {
		locked = flagAsLocked[0]
	}

	q2 := `
		UPDATE transactions
		SET
			locked = $2, conflict_owner = NULL
		WHERE id = $1
	`

	parentIDs := make(map[int]struct{}, len(spends))

	for _, spend := range spends {
		select {
		case <-ctx.Done():
			return ctx.Err()

		default:
			if spend == nil {
				continue
			}

			if spend.SpendingData == nil {
				return errors.NewProcessingError("[Unspend] SpendingData is required for %s:%d", spend.TxID, spend.Vout)
			}

			var transactionID int

			err = txn.QueryRowContext(ctx, q1, spend.TxID[:], spend.Vout, spend.SpendingData.Bytes()).Scan(&transactionID)
			if err != nil {
				if !errors.Is(err, sql.ErrNoRows) {
					return err
				}

				// q1 declined to clear — caller isn't the spend's current owner.
				// Look up the transaction_id directly so the housekeeping below
				// still runs; the only real error here is a missing row.
				if err = txn.QueryRowContext(ctx, qFindTxID, spend.TxID[:], spend.Vout).Scan(&transactionID); err != nil {
					if errors.Is(err, sql.ErrNoRows) {
						return errors.NewNotFoundError(errOutputNotFound, spend.TxID, spend.Vout)
					}

					return err
				}
			}

			parentIDs[transactionID] = struct{}{}
		}
	}

	sortedIDs := make([]int, 0, len(parentIDs))
	for id := range parentIDs {
		sortedIDs = append(sortedIDs, id)
	}

	sort.Ints(sortedIDs)

	for _, transactionID := range sortedIDs {
		if flagLockedProvided {
			if _, err = txn.ExecContext(ctx, q2, transactionID, locked); err != nil {
				return errors.NewStorageError("[Unspend] error removing tombstone for transaction %d", transactionID, err)
			}
		}

		if err = s.setDAH(ctx, txn, transactionID); err != nil {
			return err
		}
	}

	if err = txn.Commit(); err != nil {
		return err
	}

	for _, spend := range spends {
		if spend != nil {
			prometheusUtxoReset.Inc()
		}
	}

	return nil
}

// Delete removes a transaction and all its associated data.
// This includes inputs, outputs, and block references.
func (s *Store) Delete(ctx context.Context, hash *chainhash.Hash) (err error) {
	defer wrapDriverFault(&err)

	// No single lock order suits every writer of a transaction's rows: the
	// pruner locks the row and then cascades into outputs, while Spend and
	// Unspend lock outputs and then the row. So Delete retries a deadlock, with
	// Unspend's budget, as those writers do.
	return retryOnLockError(ctx, s.logger, setMinedMultiRetries, setMinedMultiLockBackoff, "[Delete]", func() error {
		return s.deleteOnce(ctx, hash)
	})
}

func (s *Store) deleteOnce(ctx context.Context, hash *chainhash.Hash) error {
	// Start a database transaction
	txn, err := s.db.Begin()
	if err != nil {
		return err
	}

	defer func() {
		_ = txn.Rollback()
	}()

	deleteBlockIDs := `
		DELETE FROM block_ids
		WHERE transaction_id IN (
			SELECT id FROM transactions WHERE hash = $1
		)
	`
	deleteOutputs := `
		DELETE FROM outputs
		WHERE transaction_id IN (
			SELECT id FROM transactions WHERE hash = $1
		)
	`
	deleteInputs := `
		DELETE FROM inputs
		WHERE transaction_id IN (
			SELECT id FROM transactions WHERE hash = $1
		)
	`
	deleteTransaction := `
		DELETE FROM transactions
		WHERE hash = $1
	`

	statements := []string{deleteBlockIDs, deleteOutputs, deleteInputs, deleteTransaction}

	if s.engine == "postgres" {
		// Postgres row locks should follow the order the other writers use, or
		// Delete deadlocks with them more often. Delete still retries a deadlock
		// that happens (see Delete). Spend and
		// Unspend lock outputs and then the transaction row (setDAH); mining
		// locks the transaction row and then block_ids. So Delete removes the
		// outputs and inputs first, then locks the transaction row inside the
		// block_ids statement, then deletes the row. Same four statements.
		statements = []string{
			deleteOutputs,
			deleteInputs,
			`DELETE FROM block_ids
			WHERE transaction_id IN (
				SELECT id FROM transactions WHERE hash = $1 FOR UPDATE
			)`,
			deleteTransaction,
		}
	}

	for _, q := range statements {
		if _, err = txn.ExecContext(ctx, q, hash[:]); err != nil {
			return err
		}
	}

	// Commit the transaction
	if err := txn.Commit(); err != nil {
		return err
	}

	prometheusUtxoDelete.Inc()

	return nil
}

// DeleteComplete removes a transaction and all its associated data. The SQL store
// never paginates a transaction across records, so its Delete already removes the
// whole transaction; DeleteComplete is therefore equivalent to Delete here.
func (s *Store) DeleteComplete(ctx context.Context, hash *chainhash.Hash) error {
	return s.Delete(ctx, hash)
}

// DeleteCompleteAndUnspend runs the delete and the reversal as separate calls
// (utxo.DeleteCompleteThenUnspend).
func (s *Store) DeleteCompleteAndUnspend(ctx context.Context, hash *chainhash.Hash, spends []*utxo.Spend, created bool) error {
	return utxo.DeleteCompleteThenUnspend(ctx, s, hash, spends, created)
}

// EndCreateFirstRollback is DeleteComplete here. The SQL store has no tentative state, so
// BeginCreateFirstRollback never marks a record and nothing calls this for one.
func (s *Store) EndCreateFirstRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte) error {
	return s.DeleteComplete(ctx, hash)
}

// TakeRollbackHold reports false and writes nothing. The SQL store has no tentative state, so
// no record is rolling back and no hold exists.
func (s *Store) TakeRollbackHold(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error) {
	return false, nil
}

// ReleaseRollbackHold does nothing. The SQL store has no tentative state, so no hold is taken.
func (s *Store) ReleaseRollbackHold(ctx context.Context, hash *chainhash.Hash, attempt []byte) error {
	return nil
}

// ClearCreateFirstHold reports false and writes nothing. The SQL store has no tentative state,
// so it never leaves a hold.
func (s *Store) ClearCreateFirstHold(ctx context.Context, hash *chainhash.Hash, adopt bool) (bool, error) {
	return false, nil
}

// BeginCreateFirstRollback reports false and writes nothing. The SQL store has no
// tentative-create state (SupportsCreateFirst is false), so every record is final and there
// is nothing to roll back.
func (s *Store) BeginCreateFirstRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error) {
	return false, nil
}

func (s *Store) SetMinedMulti(ctx context.Context, hashes []*chainhash.Hash, minedBlockInfo utxo.MinedBlockInfo) (_ map[chainhash.Hash][]uint32, err error) {
	defer wrapDriverFault(&err)

	if len(hashes) == 0 {
		return make(map[chainhash.Hash][]uint32), nil
	}

	resultMap := make(map[chainhash.Hash][]uint32)

	// missingErr is the first chunk's report of hashes with no row. Those chunks marked the rest, so
	// the later chunks still run, and the call returns it once every chunk is done.
	var missingErr error

	// Process hashes in chunks to stay within SQLite's parameter limit (999)
	for i := 0; i < len(hashes); i += maxINClauseSize {
		end := i + maxINClauseSize
		if end > len(hashes) {
			end = len(hashes)
		}

		// Check context before processing each chunk
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}

		var chunkResult map[chainhash.Hash][]uint32

		err := retryOnLockError(ctx, s.logger, setMinedMultiRetries, setMinedMultiLockBackoff, "[SetMinedMulti] chunk", func() error {
			var err error

			chunkResult, err = s.setMinedMultiChunk(ctx, hashes[i:end], minedBlockInfo)

			return err
		})
		if err != nil {
			if !utxo.SetMinedOnlyMissing(err) {
				return nil, errors.NewStorageError("SQL error in SetMinedMulti (chunk %d-%d): %v", i, end-1, err)
			}

			if missingErr == nil {
				missingErr = err
			}
		}

		for hash, blockIDs := range chunkResult {
			resultMap[hash] = blockIDs
		}
	}

	return resultMap, missingErr
}

// setMinedMultiRetries bounds how many times one SetMinedMulti chunk is tried
// when the database refuses it with a lock error: once and three retries, as
// Create does.
const setMinedMultiRetries = 4

// setMinedMultiChunk processes a single chunk of hashes (up to maxINClauseSize).
// Uses portable IN ($1,$2,...,$N) clauses that work on both PostgreSQL and SQLite.
func (s *Store) setMinedMultiChunk(ctx context.Context, hashes []*chainhash.Hash, minedBlockInfo utxo.MinedBlockInfo) (map[chainhash.Hash][]uint32, error) {
	// Convert hashes to byte arrays
	hashBytes := make([][]byte, len(hashes))
	for i, hash := range hashes {
		hashBytes[i] = hash[:]
	}

	// Start a database transaction (use BeginTx so context cancellation is respected)
	txn, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}

	committed := false
	defer func() {
		if !committed {
			if rollbackErr := txn.Rollback(); rollbackErr != nil {
				s.logger.Warnf("Failed to rollback SetMinedMulti transaction: %v", rollbackErr)
			}
		}
	}()

	// Step 1: Check which transactions exist using IN clause.
	//
	// Postgres: take the row locks here, in ascending id, before anything is
	// written. The block_ids INSERT below only takes FOR KEY SHARE on each row
	// through its foreign key, and setDAH's FOR NO KEY UPDATE does not conflict
	// with that. Without this lock a spend of a parent's last output could run
	// setDAH between the INSERT and the UPDATE below, read the uncommitted
	// block_ids as absent, write nothing, and then make the UPDATE's own
	// stale snapshot still see the output unspent, leaving a mined, fully spent
	// parent with no delete_at_height for good. Taking the lock first makes
	// setDAH and this call serialise on the row in both orders, and the writes
	// below start from a snapshot that includes every committed spend.
	inClause, inArgs := buildINClause(hashBytes, 1)
	qCheckExists := fmt.Sprintf(`SELECT hash FROM transactions WHERE hash IN %s`, inClause)

	if s.engine == "postgres" {
		qCheckExists = fmt.Sprintf(`SELECT hash FROM transactions WHERE hash IN %s ORDER BY id FOR NO KEY UPDATE`, inClause)
	}

	rows, err := txn.QueryContext(ctx, qCheckExists, inArgs...)
	if err != nil {
		return nil, errors.NewStorageError("SQL error checking transaction existence: %v", err)
	}

	existingHashes, err := readExistingHashes(rows)
	if err != nil {
		return nil, err
	}

	// Postcondition (see stores/utxo/Interface.go SetMinedMulti docstring): when
	// !UnsetMined every submitted hash MUST exist in the transactions table.
	// A missing hash means the tx was never persisted (or was pruned) — mirrors
	// the Aerospike KEY_NOT_FOUND handling so all backends fail closed identically.
	// As there, the hashes that exist are still marked and committed, and the error
	// is marked as reporting only missing records. UnsetMined tolerates missing rows
	// (the tx is already gone).
	missingErr := missingRecordsError(hashes, existingHashes, minedBlockInfo.UnsetMined)

	if len(existingHashes) == 0 {
		if err = txn.Commit(); err != nil {
			return nil, errors.NewStorageError("SQL error committing empty transaction: %v", err)
		}
		committed = true
		return make(map[chainhash.Hash][]uint32), missingErr
	}

	// Build IN clause for existing hashes only
	existingHashBytes := make([][]byte, 0, len(existingHashes))
	for h := range existingHashes {
		hCopy := h
		existingHashBytes = append(existingHashBytes, hCopy[:])
	}

	// Step 2: Insert or delete block_ids
	if minedBlockInfo.UnsetMined {
		// DELETE block_ids: block_id is $1, hashes start at $2
		inClause2, inArgs2 := buildINClause(existingHashBytes, 2)
		qRemove := fmt.Sprintf(`
			DELETE FROM block_ids
			WHERE transaction_id IN (
				SELECT id FROM transactions WHERE hash IN %s
			)
			AND block_id = $1
		`, inClause2)
		args := append([]interface{}{minedBlockInfo.BlockID}, inArgs2...)
		if _, err = txn.ExecContext(ctx, qRemove, args...); err != nil {
			return nil, errors.NewStorageError("SQL error removing block_ids: %v", err)
		}
	} else {
		// INSERT block_ids: block_id=$1, block_height=$2, subtree_idx=$3, hashes start at $4
		inClause2, inArgs2 := buildINClause(existingHashBytes, 4)
		qInsert := fmt.Sprintf(`
			INSERT INTO block_ids (transaction_id, block_id, block_height, subtree_idx)
			SELECT t.id, $1, $2, $3
			FROM transactions t
			WHERE t.hash IN %s
			ON CONFLICT DO NOTHING
		`, inClause2)
		args := append([]interface{}{minedBlockInfo.BlockID, minedBlockInfo.BlockHeight, minedBlockInfo.SubtreeIdx}, inArgs2...)
		if _, err = txn.ExecContext(ctx, qInsert, args...); err != nil {
			return nil, errors.NewStorageError("SQL error inserting block_ids: %v", err)
		}
	}

	if setMinedAfterBlockIDs != nil {
		setMinedAfterBlockIDs()
	}

	// Step 3: Update transaction fields (locked, unmined_since, delete_at_height)
	// Mirrors aerospike's setMined->setDeleteAtHeight behavior
	var retention uint32
	if s.settings != nil {
		retention = s.settings.GetUtxoStoreSpentDeleteRetention()
	}
	// Stamp the DAH relative to the height of the block the tx is mined into
	// (minedBlockInfo.BlockHeight), NOT the store's cached chain tip. The cached
	// height is updated asynchronously via blockchain notifications and lags behind the
	// block being validated during catchup/sync; using it stamped the DAH too low
	// and let the pruner delete the record before the retention window elapsed.
	newDAH := int64(minedBlockInfo.BlockHeight) + int64(retention)

	if minedBlockInfo.OnLongestChain {
		if retention > 0 {
			// DAH is $1, hashes start at $2
			// Mirrors aerospike Lua setDeleteAtHeight logic:
			// 1. If preserve_until is set -> don't touch DAH
			// 2. If DAH already exists and is less than new value -> bump it forward
			// 3. If DAH is NULL and all UTXOs are spent -> set DAH for the first time
			// 4. Otherwise -> leave DAH unchanged
			// Before 2, a non-conflicting tx loses its DAH when this block puts an unspent output
			// of it in the UTXO set that its earlier blocks left out (a reorg across Genesis):
			// the stamp was made without that output.
			inClause3, inArgs3 := buildINClause(existingHashBytes, 2)
			flooredDAH := flooredDAHSQL("transactions.id", "$1", retention)
			qUpdate := fmt.Sprintf(`
				UPDATE transactions
				SET conflict_owner = NULL, locked = false
				   ,unmined_since = NULL
				   ,delete_at_height = CASE
				        WHEN preserve_until IS NOT NULL THEN delete_at_height
				        WHEN delete_at_height IS NOT NULL AND NOT conflicting
				             AND EXISTS (
				                 SELECT 1 FROM outputs o
				                 WHERE o.transaction_id = transactions.id AND o.spending_data IS NULL
				                   AND NOT o.unspendable AND `+s.inUTXOSetSQL()+`
				             )
				             THEN NULL
				        WHEN delete_at_height IS NOT NULL AND delete_at_height < %[1]s THEN %[1]s
				        WHEN delete_at_height IS NULL
				             AND NOT EXISTS (
				                 SELECT 1 FROM outputs o
				                 WHERE o.transaction_id = transactions.id AND o.spending_data IS NULL AND `+s.inUTXOSetSQL()+`
				             )
				             THEN %[1]s
				        ELSE delete_at_height
				    END
				WHERE hash IN %[2]s
			`, flooredDAH, inClause3)
			args := append([]interface{}{newDAH}, inArgs3...)
			if _, err = txn.ExecContext(ctx, qUpdate, args...); err != nil {
				return nil, errors.NewStorageError(errSQLUpdatingTransactions, err)
			}
		} else {
			inClause3, inArgs3 := buildINClause(existingHashBytes, 1)
			qUpdate := fmt.Sprintf(`
				UPDATE transactions
				SET conflict_owner = NULL, locked = false, unmined_since = NULL
				WHERE hash IN %s
			`, inClause3)
			if _, err = txn.ExecContext(ctx, qUpdate, inArgs3...); err != nil {
				return nil, errors.NewStorageError(errSQLUpdatingTransactions, err)
			}
		}
	} else {
		// Not on longest chain. Aerospike's setMined always runs setDeleteAtHeight after
		// updating the block list and unmined_since, so the DAH is re-evaluated rather than
		// nulled: a fully spent tx that is still mined on the main chain (unmined_since NULL)
		// keeps/bumps its DAH, anything else loses it. With retention 0 Lua leaves the DAH alone.
		if minedBlockInfo.UnsetMined {
			// UnsetMined path (block invalidation): unlock, then set unmined_since only for
			// those with zero remaining block_ids and no unmined_since yet.
			// Mirrors the aerospike Lua, which stamps unmined_since when #blocks == 0 after
			// removing the block_id. The stamp is backdated (utxo.BackdatedUnminedSince, issue
			// 1768) exactly like MarkTransactionsOnLongestChain(false): the parent's DAH keeps
			// counting from the original spend, so the pruner's parent-preservation scan has to
			// see this tx on its next cycle. An existing unmined_since is kept.
			var unminedTxRetention uint32
			if s.settings != nil {
				unminedTxRetention = s.settings.UtxoStore.UnminedTxRetention
			}

			unminedSince := utxo.BackdatedUnminedSince(s.GetBlockHeight(), unminedTxRetention)

			// Step 1: Unlock all affected transactions
			inClause3, inArgs3 := buildINClause(existingHashBytes, 1)
			qUpdate := fmt.Sprintf(`
				UPDATE transactions
				SET conflict_owner = NULL, locked = false
				WHERE hash IN %s
			`, inClause3)
			if _, err = txn.ExecContext(ctx, qUpdate, inArgs3...); err != nil {
				return nil, errors.NewStorageError(errSQLUpdatingTransactions, err)
			}

			// Step 2: Set unmined_since only for transactions with no remaining block_ids
			inClause3b, inArgs3b := buildINClause(existingHashBytes, 2)
			qUpdateUnmined := fmt.Sprintf(`
				WITH txs_without_blocks AS (
					SELECT t.id
					FROM transactions t
					LEFT JOIN block_ids bi ON bi.transaction_id = t.id
					WHERE t.hash IN %s
					GROUP BY t.id
					HAVING COUNT(bi.transaction_id) = 0
				)
				UPDATE transactions
				SET unmined_since = $1
				WHERE id IN (SELECT id FROM txs_without_blocks)
				AND unmined_since IS NULL
			`, inClause3b)
			args := append([]interface{}{unminedSince}, inArgs3b...)
			if _, err = txn.ExecContext(ctx, qUpdateUnmined, args...); err != nil {
				return nil, errors.NewStorageError("SQL error updating unmined_since: %v", err)
			}
		} else {
			// Normal not-on-longest-chain path: MarkTransactionsOnLongestChain handles unmined_since
			inClause3, inArgs3 := buildINClause(existingHashBytes, 1)
			qUpdate := fmt.Sprintf(`
				UPDATE transactions
				SET conflict_owner = NULL, locked = false
				WHERE hash IN %s
			`, inClause3)
			if _, err = txn.ExecContext(ctx, qUpdate, inArgs3...); err != nil {
				return nil, errors.NewStorageError(errSQLUpdatingTransactions, err)
			}
		}

		if retention > 0 {
			// Follows the order of checks of aerospike Lua setDeleteAtHeight for a tx that is not
			// (newly) on the longest chain (SQL has no pagination records or DAH signals):
			// 1. If preserve_until is set -> don't touch DAH
			// 2. If conflicting -> set the DAH when absent, otherwise leave it unchanged
			// 3. If unmined_since is NULL (mined on the main chain) and all UTXOs are spent ->
			//    set the DAH, or bump it forward if it is lower than the new value
			// 4. Otherwise -> clear DAH
			// The tx has at least one block here, except after UnsetMined removed its last one;
			// that case has just been given an unmined_since above, so it falls into 4.
			inClause3c, inArgs3c := buildINClause(existingHashBytes, 2)
			qDAH := fmt.Sprintf(`
				UPDATE transactions
				SET delete_at_height = CASE
				        WHEN preserve_until IS NOT NULL THEN delete_at_height
				        WHEN conflicting THEN CASE
				             WHEN delete_at_height IS NULL THEN %[3]s
				             WHEN delete_at_height < %[2]s THEN %[2]s
				             ELSE delete_at_height
				        END
				        WHEN unmined_since IS NULL
				             AND NOT EXISTS (
				                 SELECT 1 FROM outputs o
				                 WHERE o.transaction_id = transactions.id AND o.spending_data IS NULL AND `+s.inUTXOSetSQL()+`
				             )
				             THEN CASE
				                 WHEN delete_at_height IS NULL OR delete_at_height < %[3]s THEN %[3]s
				                 ELSE delete_at_height
				             END
				        ELSE NULL
				    END
				WHERE hash IN %[1]s
			`, inClause3c, minedFloorSQL("transactions.id", retention), flooredDAHSQL("transactions.id", "$1", retention))
			args := append([]interface{}{newDAH}, inArgs3c...)
			if _, err = txn.ExecContext(ctx, qDAH, args...); err != nil {
				return nil, errors.NewStorageError(errSQLUpdatingTransactions, err)
			}
		}
	}

	// Step 4: Fetch block_ids for all existing transactions (aggregate in Go, no array_agg)
	inClause4, inArgs4 := buildINClause(existingHashBytes, 1)
	qGetBlockIDs := fmt.Sprintf(`
		SELECT t.hash, b.block_id
		FROM transactions t
		LEFT JOIN block_ids b ON t.id = b.transaction_id
		WHERE t.hash IN %s
		ORDER BY t.hash, b.block_id
	`, inClause4)

	rows, err = txn.QueryContext(ctx, qGetBlockIDs, inArgs4...)
	if err != nil {
		return nil, errors.NewStorageError("SQL error fetching block IDs: %v", err)
	}

	blockIDsMap, err := readBlockIDs(rows)
	if err != nil {
		return nil, err
	}

	if err = txn.Commit(); err != nil {
		return nil, errors.NewStorageError("SQL error committing SetMinedMulti transaction: %v", err)
	}

	committed = true

	return blockIDsMap, missingErr
}

// missingRecordsError is the error of a SetMinedMulti chunk whose hashes include some with no row,
// nil when every hash has one or unsetMined is set. The chunk marks and commits the rest, so the
// error is marked as reporting only missing records (utxo.MarkSetMinedOnlyMissing).
func missingRecordsError(hashes []*chainhash.Hash, existing map[chainhash.Hash]bool, unsetMined bool) error {
	if unsetMined || len(existing) == len(hashes) {
		return nil
	}

	var (
		first   *chainhash.Hash
		missing int
	)

	for _, h := range hashes {
		if !existing[*h] {
			if first == nil {
				first = h
			}

			missing++
		}
	}

	if missing == 0 {
		return nil
	}

	return utxo.MarkSetMinedOnlyMissing(errors.NewTxNotFoundError("transaction not found: %s (%d of %d in the chunk have no record)", first.String(), missing, len(hashes)))
}

func (s *Store) GetSpend(ctx context.Context, spend *utxo.Spend) (_ *utxo.SpendResponse, err error) {
	defer wrapDriverFault(&err)

	q := `
		SELECT
		 o.utxo_hash
		,o.coinbase_spending_height
		,o.spending_data
		,o.frozen OR t.frozen AS frozen
		,o.spendableIn
		,t.conflicting
		,t.locked
		FROM outputs o
		JOIN transactions t ON o.transaction_id = t.id
		WHERE t.hash = $1
		AND o.idx = $2
	`

	var (
		utxoHash               []byte
		coinbaseSpendingHeight uint32
		spendingDataBytes      []byte
		frozen                 bool
		spendableIn            *uint32
		conflicting            bool
		locked                 bool
	)

	err = s.db.QueryRowContext(ctx, q, spend.TxID[:], spend.Vout).Scan(&utxoHash, &coinbaseSpendingHeight, &spendingDataBytes, &frozen, &spendableIn, &conflicting, &locked)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			// Match aerospike behavior: return NOT_FOUND status instead of error
			return &utxo.SpendResponse{
				Status: int(utxo.Status_NOT_FOUND),
			}, nil
		}

		return nil, err
	}

	// Verify the caller-supplied hash matches the stored one. When the caller
	// passes nil (e.g. the bulk /api/v1/utxos endpoint, which intentionally
	// avoids fetching the full transaction to recompute it) we trust the
	// stored hash — the row was located by primary key (txid, vout) and the
	// stored hash is canonical.
	if spend.UTXOHash != nil && !bytes.Equal(utxoHash, spend.UTXOHash[:]) {
		return nil, errors.NewUtxoHashMismatchError("utxo hash mismatch for %s:%d", spend.TxID, spend.Vout)
	}

	var spendingData *spendpkg.SpendingData

	if len(spendingDataBytes) > 0 {
		spendingData, err = spendpkg.NewSpendingDataFromBytes(spendingDataBytes)
		if err != nil {
			return nil, err
		}
	}

	utxoStatus := utxo.CalculateUtxoStatus(spendingData, coinbaseSpendingHeight, s.GetBlockHeight())

	if frozen {
		utxoStatus = utxo.Status_FROZEN
		// this is needed in for instance conflict resolution where we check the spending data
		spendingData = spendpkg.NewSpendingData(&subtree.FrozenBytesTxHash, int(spend.Vout))
	}

	if conflicting {
		utxoStatus = utxo.Status_CONFLICTING
	}

	if locked {
		utxoStatus = utxo.Status_LOCKED
	}

	// spendableIn is set by the alert system to indicate when the UTXO can be spent
	if spendableIn != nil && s.GetBlockHeight() < *spendableIn {
		utxoStatus = utxo.Status_IMMATURE
	}

	return &utxo.SpendResponse{
		Status:       int(utxoStatus),
		SpendingData: spendingData,
		LockTime:     coinbaseSpendingHeight,
	}, nil
}

// BatchDecorate efficiently fetches metadata for multiple transactions using
// bulk IN-clause queries instead of individual per-transaction queries.
// For a batch of N transactions needing inputs and block_ids, this executes
// ~3 queries per chunk (transactions + inputs + block_ids) instead of ~3*N.
func (s *Store) BatchDecorate(ctx context.Context, unresolvedMetaDataSlice []*utxo.UnresolvedMetaData, requestedFields ...fields.FieldName) (err error) {
	defer wrapDriverFault(&err)

	bins := utxo.MetaFieldsWithTx
	if len(requestedFields) > 0 {
		bins = requestedFields
	}

	// Filter out nil entries and collect non-nil ones
	items := make([]*utxo.UnresolvedMetaData, 0, len(unresolvedMetaDataSlice))
	for _, item := range unresolvedMetaDataSlice {
		if item != nil {
			items = append(items, item)
		}
	}

	if len(items) == 0 {
		return nil
	}

	// Process in chunks of maxINClauseSize
	for i := 0; i < len(items); i += maxINClauseSize {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		end := i + maxINClauseSize
		if end > len(items) {
			end = len(items)
		}

		if err := s.batchDecorateChunk(ctx, items[i:end], bins); err != nil {
			return err
		}
	}

	return nil
}

// batchDecorateTxRow holds intermediate results for a single transaction during bulk fetch.
type batchDecorateTxRow struct {
	id       int
	data     *meta.Data
	version  uint32
	lockTime uint32
	hash     chainhash.Hash
}

// newTxInpointsFromInputs is subtree.NewTxInpointsFromInputs, shared by both
// read paths; a variable so tests can make it fail.
var newTxInpointsFromInputs = subtree.NewTxInpointsFromInputs

// batchDecorateChunk fetches metadata for a chunk of transactions using bulk queries.
// It runs one query per table (transactions, inputs, block_ids, outputs) rather than
// one query per transaction per table.
func (s *Store) batchDecorateChunk(ctx context.Context, items []*utxo.UnresolvedMetaData, bins []fields.FieldName) error {

	// Build hash list and hash→item index for result mapping
	hashes := make([][]byte, len(items))
	hashToItems := make(map[chainhash.Hash][]*utxo.UnresolvedMetaData, len(items))
	for i, item := range items {
		hashes[i] = item.Hash[:]
		hashToItems[item.Hash] = append(hashToItems[item.Hash], item)
	}

	// Query 1: Bulk fetch from transactions table
	inClause, inArgs := buildINClause(hashes, 1)

	// The lane columns are selected last, and only when the caller names them.
	wantLanePosition := contains(bins, fields.LanePosition)
	wantParentLanePositions := contains(bins, fields.ParentLanePositions)
	laneColumns := ""

	if wantLanePosition {
		laneColumns += ", lane_position"
	}

	if wantParentLanePositions {
		laneColumns += ", parent_lane_positions"
	}

	q := `SELECT hash, id, version, lock_time, fee, size_in_bytes, coinbase, frozen, conflicting, locked, unmined_since, inserted_at` + laneColumns + ` FROM transactions WHERE hash IN ` + inClause

	rows, err := s.db.QueryContext(ctx, q, inArgs...)
	if err != nil {
		return err
	}

	// Map internal DB id → txRow for subsequent queries
	idToTx := make(map[int]*batchDecorateTxRow, len(items))
	// Map hash → txRow for result assembly
	hashToTx := make(map[chainhash.Hash]*batchDecorateTxRow, len(items))

	for rows.Next() {
		var (
			hashBytes    []byte
			unminedSince sql.NullInt64
			insertedAt   any
		)

		row := &batchDecorateTxRow{data: &meta.Data{}}
		dest := []any{&hashBytes, &row.id, &row.version, &row.lockTime, &row.data.Fee, &row.data.SizeInBytes, &row.data.IsCoinbase, &row.data.Frozen, &row.data.Conflicting, &row.data.Locked, &unminedSince, &insertedAt}

		var lanePosition *sql.NullInt64
		if wantLanePosition {
			lanePosition = new(sql.NullInt64)
			dest = append(dest, lanePosition)
		}

		var parentLanePositions *[]byte
		if wantParentLanePositions {
			parentLanePositions = new([]byte)
			dest = append(dest, parentLanePositions)
		}

		if err := rows.Scan(dest...); err != nil {
			rows.Close()
			return err
		}

		if lanePosition != nil && lanePosition.Valid {
			row.data.LanePosition = lane.FromSigned(lanePosition.Int64)
		}

		if parentLanePositions != nil {
			row.data.ParentLanePositions = meta.ParentLanePositionsFromBytes(*parentLanePositions)
		}

		copy(row.hash[:], hashBytes)

		if unminedSince.Valid {
			const maxUint32 = 0xFFFFFFFF
			if unminedSince.Int64 >= 0 && unminedSince.Int64 <= maxUint32 {
				row.data.UnminedSince = uint32(unminedSince.Int64)
			}
		}

		row.data.CreatedAt = parseInsertedAtMillis(insertedAt)

		idToTx[row.id] = row
		hashToTx[row.hash] = row
	}

	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}

	rows.Close()

	// Mark not-found transactions
	for _, item := range items {
		if _, found := hashToTx[item.Hash]; !found {
			item.Err = errors.NewTxNotFoundError("transaction %s not found", &item.Hash)
		}
	}

	if len(idToTx) == 0 {
		return nil
	}

	// Build ID list for subsequent queries
	ids := make([]int, 0, len(idToTx))
	for id := range idToTx {
		ids = append(ids, id)
	}

	// fields.Utxos is not part of either gate. This path does not populate
	// SpendingDatas at all, and Get routes a fields.Utxos request away from the
	// batcher for that reason, so reading inputs and outputs for it fetched rows
	// that were then discarded.
	inputsScope := inputsScopeFor(bins)
	needOutputs := needsOutputsQuery(bins)
	needBlockIDs := needsBlockIDsQuery(bins)

	// Query 2: Bulk fetch inputs
	if inputsScope != inputsQueryNone {
		if err := s.batchDecorateInputs(ctx, ids, idToTx, inputsScope); err != nil {
			return err
		}
	}

	// Query 3: Bulk fetch outputs
	if needOutputs {
		if err := s.batchDecorateOutputs(ctx, ids, idToTx); err != nil {
			return err
		}
	}

	// Query 4: Bulk fetch block_ids
	if needBlockIDs {
		if err := s.batchDecorateBlockIDs(ctx, ids, idToTx); err != nil {
			return err
		}
	}

	// Assemble results into UnresolvedMetaData items
	for hash, matchedItems := range hashToItems {
		row, found := hashToTx[hash]
		if !found {
			continue // already marked as error above
		}

		// Build tx for the projections that are meant to land in Data.Tx.
		// fields.Outputs is one of them: the outputs query already ran for it and
		// the validator's re-extension path reads nothing but Outputs[vout]
		// (GHSA-v76m-6vc7-g7c7), but the rows were built and then dropped, so
		// Data.Tx came back nil.
		//
		// Deliberately NOT keyed on needInputs/needOutputs: needInputs is also
		// true for fields.Inputs, which has always returned a nil Data.Tx, and
		// callers distinguish "no transaction" by that nil.
		//
		// This matches getUnbatched: Data.Tx is attached for fields.Tx and
		// fields.Outputs only, and carries inputs only when they were read in
		// full. fields.TxInpoints used to attach a Tx here too, built from
		// outpoint-scope inputs with no unlocking script, sequence number or
		// previous output. meta.Data.TxIsSerializable accepts that shape, and
		// whether a caller got it depended on utxostore_getBatcherSize.
		var tx *bt.Tx
		if contains(bins, fields.Tx) || contains(bins, fields.Outputs) {
			tx = &bt.Tx{
				Version:  row.version,
				LockTime: row.lockTime,
			}
			if inputsScope == inputsQueryFull && row.data.Tx != nil {
				tx.Inputs = row.data.Tx.Inputs
			}
			if needOutputs && row.data.Tx != nil {
				tx.Outputs = row.data.Tx.Outputs
			}
		}

		if contains(bins, fields.TxInpoints) && row.data.Tx != nil && len(row.data.Tx.Inputs) > 0 {
			txInpoints, err := newTxInpointsFromInputs(row.data.Tx.Inputs)
			if err != nil {
				// Fail the items the way getUnbatched fails the call, rather
				// than returning empty TxInpoints with no error.
				for _, item := range matchedItems {
					item.Err = errors.NewProcessingError("failed to create tx inpoints from inputs", err)
				}

				continue
			}

			row.data.TxInpoints = txInpoints
		}

		// Replaces the scratch Tx that batchDecorateInputs and
		// batchDecorateOutputs accumulated rows into; nil unless attached above.
		row.data.Tx = tx

		for _, item := range matchedItems {
			item.Data = row.data
		}
	}

	return nil
}

// batchDecorateInputs bulk-fetches inputs for multiple transactions.
func (s *Store) batchDecorateInputs(ctx context.Context, ids []int, idToTx map[int]*batchDecorateTxRow, scope inputsQueryScope) error {
	idPlaceholders := make([]string, len(ids))
	idArgs := make([]interface{}, len(ids))
	for i, id := range ids {
		idPlaceholders[i] = fmt.Sprintf("$%d", i+1)
		idArgs[i] = id
	}
	inClause := "(" + strings.Join(idPlaceholders, ",") + ")"

	// transaction_id leads the projection so a batch can be split back out per
	// transaction; the rest of the column list is the scope's, so an outpoint-only
	// caller does not pay for the unlocking script of every input in the batch.
	cols := "transaction_id, previous_transaction_hash, previous_tx_idx"
	if scope == inputsQueryFull {
		cols += ", previous_tx_satoshis, previous_tx_script, unlocking_script, sequence_number"
	}

	q := `SELECT ` + cols + ` FROM inputs WHERE transaction_id IN ` + inClause + ` ORDER BY transaction_id, idx`

	rows, err := s.db.QueryContext(ctx, q, idArgs...)
	if err != nil {
		return err
	}
	defer rows.Close()

	var (
		txID    int
		scanRow inputScanRow
	)

	scanTargets := scanRow.scanTargets(scope, &txID)

	for rows.Next() {
		if err := rows.Scan(scanTargets...); err != nil {
			return err
		}

		row := idToTx[txID]
		if row == nil {
			continue
		}

		input, err := scanRow.toInput(scope)
		if err != nil {
			return err
		}

		// Store inputs in data.Tx temporarily
		if row.data.Tx == nil {
			row.data.Tx = &bt.Tx{Version: row.version, LockTime: row.lockTime}
		}
		row.data.Tx.Inputs = append(row.data.Tx.Inputs, input)
	}

	// A truncated read would drop inputs silently, which shows up downstream as a
	// transaction with fewer parents than it really has.
	return rows.Err()
}

// batchDecorateOutputs bulk-fetches outputs for multiple transactions.
func (s *Store) batchDecorateOutputs(ctx context.Context, ids []int, idToTx map[int]*batchDecorateTxRow) error {
	idPlaceholders := make([]string, len(ids))
	idArgs := make([]interface{}, len(ids))
	for i, id := range ids {
		idPlaceholders[i] = fmt.Sprintf("$%d", i+1)
		idArgs[i] = id
	}
	inClause := "(" + strings.Join(idPlaceholders, ",") + ")"

	// idx is selected and honoured so Outputs is indexed by vout, for the reasons
	// set out on the single-transaction outputs read in Get.
	q := `SELECT transaction_id, idx, locking_script, satoshis FROM outputs WHERE transaction_id IN ` + inClause + ` ORDER BY transaction_id, idx`

	rows, err := s.db.QueryContext(ctx, q, idArgs...)
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var (
			txID      int
			outputIdx int
		)

		output := &bt.Output{}
		if err := rows.Scan(&txID, &outputIdx, &output.LockingScript, &output.Satoshis); err != nil {
			return err
		}

		row := idToTx[txID]
		if row == nil {
			continue
		}

		if outputIdx < 0 {
			return errors.NewProcessingError("negative output index %d for transaction_id %d", outputIdx, txID)
		}

		// Store outputs in data.Tx temporarily
		if row.data.Tx == nil {
			row.data.Tx = &bt.Tx{Version: row.version, LockTime: row.lockTime}
		}

		// ORDER BY transaction_id, idx, so growth is monotonic per transaction.
		for len(row.data.Tx.Outputs) <= outputIdx {
			row.data.Tx.Outputs = append(row.data.Tx.Outputs, nil)
		}

		row.data.Tx.Outputs[outputIdx] = output
	}

	// A truncated read would silently drop outputs off the end of the slice.
	return rows.Err()
}

// batchDecorateBlockIDs bulk-fetches block_ids for multiple transactions.
func (s *Store) batchDecorateBlockIDs(ctx context.Context, ids []int, idToTx map[int]*batchDecorateTxRow) error {
	idPlaceholders := make([]string, len(ids))
	idArgs := make([]interface{}, len(ids))
	for i, id := range ids {
		idPlaceholders[i] = fmt.Sprintf("$%d", i+1)
		idArgs[i] = id
	}
	inClause := "(" + strings.Join(idPlaceholders, ",") + ")"

	q := `SELECT transaction_id, block_id, block_height, subtree_idx FROM block_ids WHERE transaction_id IN ` + inClause + ` ORDER BY transaction_id, block_id`

	rows, err := s.db.QueryContext(ctx, q, idArgs...)
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var (
			txID        int
			blockID     uint32
			blockHeight uint32
			subtreeIdx  int
		)
		if err := rows.Scan(&txID, &blockID, &blockHeight, &subtreeIdx); err != nil {
			return err
		}

		row := idToTx[txID]
		if row == nil {
			continue
		}

		row.data.BlockIDs = append(row.data.BlockIDs, blockID)
		row.data.BlockHeights = append(row.data.BlockHeights, blockHeight)
		row.data.SubtreeIdxs = append(row.data.SubtreeIdxs, subtreeIdx)
	}

	return rows.Err()
}

// PreviousOutputsDecorate fetches output information for transaction inputs.
// Uses bulk IN query instead of per-input sequential queries.
// Uses 60s timeout instead of DBTimeout (5s) because during legacy sync the DB is
// under heavy contention from concurrent creates/spends and queries can be slow.
func (s *Store) PreviousOutputsDecorate(ctx context.Context, tx *bt.Tx) (err error) {
	defer wrapDriverFault(&err)

	// Collect inputs that need decoration, grouped by parent tx hash
	type inputRef struct {
		inputIdx int
		outIdx   uint32
	}
	needsByParent := make(map[chainhash.Hash][]inputRef)

	for i, input := range tx.Inputs {
		if input == nil || input.PreviousTxScript != nil {
			continue
		}
		parentHash := *input.PreviousTxIDChainHash()
		needsByParent[parentHash] = append(needsByParent[parentHash], inputRef{
			inputIdx: i,
			outIdx:   input.PreviousTxOutIndex,
		})
	}

	if len(needsByParent) == 0 {
		return nil
	}

	// Collect unique composite (parent_hash, idx) pairs needed for decoration.
	// A valid tx won't reference the same outpoint twice, but dedup defensively
	// so we don't waste bind params / chunks on malformed input; also matches
	// BatchPreviousOutputsDecorate's shape.
	//
	// Preallocate to an upper bound on pairs (sum of all refs across parents).
	// Post-dedup the slice may be smaller, but this keeps append() from growing
	// the backing array for whole-block-sized input sets.
	pairCap := 0
	for _, refs := range needsByParent {
		pairCap += len(refs)
	}
	pairs := make([]outpointPair, 0, pairCap)
	for parentHash, refs := range needsByParent {
		// Hoist the hash copy outside the inner loop so each parent's array
		// escapes once, not once per unique referenced output.
		hCopy := parentHash
		hashSlice := hCopy[:]
		seenIdx := make(map[uint32]struct{}, len(refs))
		for _, ref := range refs {
			if _, seen := seenIdx[ref.outIdx]; seen {
				continue
			}
			seenIdx[ref.outIdx] = struct{}{}
			pairs = append(pairs, outpointPair{hash: hashSlice, idx: ref.outIdx})
		}
	}

	type outputKey struct {
		hash chainhash.Hash
		idx  uint32
	}
	type outputInfo struct {
		lockingScript []byte
		satoshis      uint64
	}
	results := make(map[outputKey]*outputInfo, len(pairs))

	// Chunk in maxINClauseSize-sized batches; 400 pairs = 800 params, safely
	// under SQLite's default 999 variable limit (and well under Postgres' 65535).
	for chunkStart := 0; chunkStart < len(pairs); chunkStart += maxINClauseSize {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		chunkEnd := chunkStart + maxINClauseSize
		if chunkEnd > len(pairs) {
			chunkEnd = len(pairs)
		}
		chunk := pairs[chunkStart:chunkEnd]

		valuesClause, args := buildCompositeValuesPairs(chunk, 1, s.engine)
		// CTE form is identical on Postgres (12+ inlines non-recursive
		// single-use CTEs) and the only form SQLite accepts as a typed join
		// source with column aliases — `FROM (VALUES ...) AS v(h, i)` is a
		// Postgres-only extension.
		q := `WITH v(h, i) AS (` + valuesClause + `)
			SELECT t.hash, o.idx, o.locking_script, o.satoshis
			FROM v
			JOIN transactions t ON t.hash = v.h
			JOIN outputs o ON o.transaction_id = t.id AND o.idx = v.i`

		rows, err := s.db.QueryContext(ctx, q, args...)
		if err != nil {
			return err
		}

		for rows.Next() {
			var hashBytes []byte
			var idx uint32
			var lockingScript []byte
			var satoshis uint64
			if err := rows.Scan(&hashBytes, &idx, &lockingScript, &satoshis); err != nil {
				rows.Close()
				return err
			}
			var h chainhash.Hash
			copy(h[:], hashBytes)
			results[outputKey{hash: h, idx: idx}] = &outputInfo{
				lockingScript: lockingScript,
				satoshis:      satoshis,
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
	}

	// Map results back to inputs and track missing
	var missingInputs []int
	for parentHash, refs := range needsByParent {
		for _, ref := range refs {
			key := outputKey{hash: parentHash, idx: ref.outIdx}
			if info, ok := results[key]; ok {
				tx.Inputs[ref.inputIdx].PreviousTxScript = bscript.NewFromBytes(info.lockingScript)
				tx.Inputs[ref.inputIdx].PreviousTxSatoshis = info.satoshis
			} else {
				missingInputs = append(missingInputs, ref.inputIdx)
			}
		}
	}

	if len(missingInputs) > 0 {
		// Diagnostic: log each missing parent and check if the tx row exists
		for _, idx := range missingInputs {
			input := tx.Inputs[idx]
			parentHash := input.PreviousTxIDChainHash()
			var txExists bool
			_ = s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM transactions WHERE hash = $1)`, parentHash[:]).Scan(&txExists)
			s.logger.Warnf("[PreviousOutputsDecorate] missing parent output: child=%x input[%d] parent=%x vout=%d parentTxExists=%v",
				tx.TxIDChainHash()[:], idx, parentHash[:], input.PreviousTxOutIndex, txExists)
		}
		// TX_NOT_FOUND, as the aerospike store reports the same miss. Callers key
		// on it: sendrawtransaction answers it as "Missing inputs", and legacy
		// sync's per-transaction fallback takes the same branch for it as it did
		// for the PROCESSING this used to be.
		return errors.NewTxNotFoundError("failed to decorate previous outputs for tx %s: parent output not found", tx.TxIDChainHash())
	}

	return nil
}

// BatchPreviousOutputsDecorate fetches previous output information for inputs across
// multiple transactions in bulk. This is more efficient than calling PreviousOutputsDecorate
// per-transaction because it uses a single IN-clause query per chunk instead of
// individual lookups per input.
func (s *Store) BatchPreviousOutputsDecorate(ctx context.Context, txs []*bt.Tx) (err error) {
	defer wrapDriverFault(&err)

	if len(txs) == 0 {
		return nil
	}

	// Collect all (parentTxHash, outputIdx) pairs that need decoration
	type inputRef struct {
		txIdx    int
		inputIdx int
		outIdx   uint32
	}
	// Map from parent tx hash -> list of input references that need that parent's outputs
	needsByParent := make(map[chainhash.Hash][]inputRef)

	for txIdx, tx := range txs {
		if tx == nil {
			continue
		}
		for inputIdx, input := range tx.Inputs {
			if input == nil || input.PreviousTxScript != nil {
				continue // already decorated or nil
			}
			parentHash := *input.PreviousTxIDChainHash()
			needsByParent[parentHash] = append(needsByParent[parentHash], inputRef{
				txIdx:    txIdx,
				inputIdx: inputIdx,
				outIdx:   input.PreviousTxOutIndex,
			})
		}
	}

	if len(needsByParent) == 0 {
		return nil
	}

	// Build the exact list of (parent-hash, output-index) pairs we need to fetch
	// and an index mapping each pair to the input slots it must populate. Using a
	// composite (t.hash, o.idx) IN predicate — instead of the older parent-hash IN
	// predicate — avoids scanning every output of every referenced parent, which
	// matters on data-carrier-heavy blocks where parents may have many MB of
	// script bytes in unreferenced outputs.
	//
	// Preallocate to an upper bound on pairs (sum of all refs across parents).
	// Post-dedup the slice may be smaller, but this keeps append() from growing
	// the backing array for whole-block calls where refs can be in the tens of thousands.
	estPairs := 0
	for _, refs := range needsByParent {
		estPairs += len(refs)
	}
	pairs := make([]outpointPair, 0, estPairs)
	// pairToRefs[i] holds every input slot that needs to be populated from
	// pairs[i]. One pair can satisfy multiple inputs (same outpoint referenced
	// by more than one tx in the block), so the slice-of-slices is required.
	// Keeping this per-pair means each chunk worker writes only into the input
	// slots its own pairs cover, so parallel workers never touch the same slot
	// and no synchronisation is needed between them.
	pairToRefs := make([][]inputRef, 0, estPairs)
	for h, refs := range needsByParent {
		hCopy := h
		hashSlice := hCopy[:]
		// Group refs by output index so we can attach each pair to every ref
		// that needs it (a parent output referenced by N inputs fetches once
		// and dispatches to all N slots).
		byIdx := make(map[uint32][]inputRef, len(refs))
		for _, ref := range refs {
			byIdx[ref.outIdx] = append(byIdx[ref.outIdx], ref)
		}
		for idx, idxRefs := range byIdx {
			pairs = append(pairs, outpointPair{hash: hashSlice, idx: idx})
			pairToRefs = append(pairToRefs, idxRefs)
		}
	}

	// Chunk the pair list, picking a size that fits comfortably under the
	// dialect's bind-parameter limit:
	//   - SQLite caps parameters at 999, and each pair uses 2 placeholders, so
	//     400 pairs = 800 params keeps headroom.
	//   - Postgres caps at 65535; fewer, larger queries win because the planner
	//     fuses the IN list and we save round-trips. 4000 pairs = 8000 params.
	chunkSize := maxINClauseSize
	if s.engine == string(util.Postgres) {
		chunkSize = postgresBatchDecorateChunkSize
	}
	if batchDecorateChunkSizeOverride > 0 {
		chunkSize = batchDecorateChunkSizeOverride
	}

	// Parallelise chunk queries when configured: each chunk fetches a disjoint
	// set of pairs, and the per-pair input slots in `pairToRefs` are disjoint
	// across chunks by construction, so workers write directly into
	// tx.Inputs[] without any shared state. `missingInputs` is the only
	// cross-worker counter and uses atomic.Int64.
	concurrency := s.settings.UtxoStore.BatchPreviousOutputsDecorateConcurrency
	if concurrency < 1 {
		concurrency = 1
	}

	var missingInputs atomic.Int64
	g, gCtx := errgroup.WithContext(ctx)
	util.SafeSetLimit(s.logger, g, concurrency)

	for chunkStart := 0; chunkStart < len(pairs); chunkStart += chunkSize {
		chunkEnd := chunkStart + chunkSize
		if chunkEnd > len(pairs) {
			chunkEnd = len(pairs)
		}
		chunkPairs := pairs[chunkStart:chunkEnd]
		chunkRefs := pairToRefs[chunkStart:chunkEnd]

		g.Go(func() error {
			select {
			case <-gCtx.Done():
				return gCtx.Err()
			default:
			}

			valuesClause, args := buildCompositeValuesPairs(chunkPairs, 1, s.engine)
			// CTE form — same plan as a lateral-VALUES join on Postgres but
			// also works on SQLite, whose parser rejects `FROM (VALUES ...)
			// AS v(h, i)` with column aliases.
			q := `WITH v(h, i) AS (` + valuesClause + `)
				SELECT t.hash, o.idx, o.locking_script, o.satoshis
				FROM v
				JOIN transactions t ON t.hash = v.h
				JOIN outputs o ON o.transaction_id = t.id AND o.idx = v.i`

			rows, err := s.db.QueryContext(gCtx, q, args...)
			if err != nil {
				return err
			}
			defer rows.Close()

			// Build a lookup from (hash, idx) to the index within this chunk so
			// we can map each returned row back to its pairToRefs entry.
			type chunkKey struct {
				hash chainhash.Hash
				idx  uint32
			}
			chunkIndex := make(map[chunkKey]int, len(chunkPairs))
			for i, p := range chunkPairs {
				var h chainhash.Hash
				copy(h[:], p.hash)
				chunkIndex[chunkKey{hash: h, idx: p.idx}] = i
			}

			found := make([]bool, len(chunkPairs))
			for rows.Next() {
				var hashBytes []byte
				var idx uint32
				var lockingScript []byte
				var satoshis uint64
				if err := rows.Scan(&hashBytes, &idx, &lockingScript, &satoshis); err != nil {
					return err
				}
				var h chainhash.Hash
				copy(h[:], hashBytes)
				i, ok := chunkIndex[chunkKey{hash: h, idx: idx}]
				if !ok {
					// Postgres can return rows we didn't ask for only if the
					// query is wrong; defend anyway.
					continue
				}
				found[i] = true
				for _, ref := range chunkRefs[i] {
					txs[ref.txIdx].Inputs[ref.inputIdx].PreviousTxScript = bscript.NewFromBytes(lockingScript)
					txs[ref.txIdx].Inputs[ref.inputIdx].PreviousTxSatoshis = satoshis
				}
			}
			if err := rows.Err(); err != nil {
				return err
			}

			// Count any pairs the DB didn't return a row for; each maps to one
			// or more input slots still missing after this chunk.
			var localMissing int64
			for i, ok := range found {
				if !ok {
					localMissing += int64(len(chunkRefs[i]))
				}
			}
			if localMissing > 0 {
				missingInputs.Add(localMissing)
			}
			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return err
	}

	if m := missingInputs.Load(); m > 0 {
		// ErrTxNotFound, not a generic processing error: a genuine query/connectivity fault
		// above already returned via g.Wait() and never reaches here, so every path that lands
		// on this line is "the store has no row for one of these outpoints" — the same class
		// aerospike's own per-outpoint miss uses (aerospike/get.go sendOutpointBatch). Callers
		// (quick validation's decorate in blockvalidation) tell a real backend fault, which
		// stays fail-closed, apart from a plain not-found, by this class rather than by
		// string-matching the message.
		return errors.NewTxNotFoundError("failed to decorate previous outputs: %d inputs could not be resolved", m)
	}

	return nil
}

func (s *Store) GetCounterConflicting(ctx context.Context, hash chainhash.Hash) (_ []chainhash.Hash, err error) {
	defer wrapDriverFault(&err)

	ctx, _, deferFn := tracing.Tracer("utxo").Start(ctx, "GetCounterConflicting",
		tracing.WithHistogram(prometheusSQLUtxoGetCounterConflicting),
	)

	defer deferFn()

	// unbounded: this is the conflict-demotion path (ProcessConflicting), which
	// must always walk the full descendant set to completion — a budget failure
	// here would wedge block assembly on the block forever (issue 1391)
	return utxo.GetCounterConflictingTxHashes(ctx, s, hash, 0)
}

// GetConflictingChildren returns a list of conflicting transactions for a given transaction hash.
func (s *Store) GetConflictingChildren(ctx context.Context, hash chainhash.Hash) (_ []chainhash.Hash, err error) {
	defer wrapDriverFault(&err)

	ctx, _, deferFn := tracing.Tracer("utxo").Start(ctx, "GetConflicting",
		tracing.WithHistogram(prometheusSQLUtxoGetConflicting),
	)

	defer deferFn()

	return utxo.GetConflictingChildren(ctx, s, hash, s.settings.UtxoStore.ConflictingChildrenMaxNodes)
}

// SetConflicting marks a list of transactions as conflicting.
// It returns a list of spends that are affected by the conflicting status.
func (s *Store) SetConflicting(ctx context.Context, txHashes []chainhash.Hash, setValue bool) (_ []*utxo.Spend, _ []chainhash.Hash, err error) {
	defer wrapDriverFault(&err)

	var deleteAtHeight sql.NullInt64

	if s.settings.GetUtxoStoreSpentDeleteRetention() > 0 && setValue {
		// +1 because blockHeight lags during block processing (mirrors aerospike set_mined.go:162)
		if err := deleteAtHeight.Scan(int64(s.GetBlockHeight() + 1 + s.settings.GetUtxoStoreSpentDeleteRetention())); err != nil {
			return nil, nil, err
		}
	}

	// When setting conflicting=true: set DAH only if not already set (mirrors aerospike line 944-951),
	// AND only when the row is not preserved. The preserve_until guard mirrors the Lua
	// setDeleteAtHeight, which returns early when preserveUntil is set (teranode.lua:973) — without it
	// a preserved parent marked conflicting would be stamped for deletion while still inside its
	// preservation window, and the pruner deletes purely on the stamp. The conflicting flag itself is
	// always applied; only the DAH is gated. ProcessExpiredPreservations later stamps the DAH once the
	// preservation expires.
	// When clearing conflicting: clear DAH (conditions for deletion no longer met).
	var qUpdate string
	if setValue {
		if retention := s.settings.GetUtxoStoreSpentDeleteRetention(); retention > 0 {
			// the stamp is never below the row's highest block height + retention, and a
			// stamp written earlier from a lagging tip is raised once the record is mined
			qUpdate = fmt.Sprintf(`
				UPDATE transactions SET
				 conflicting = $2
				,delete_at_height = CASE
				     WHEN preserve_until IS NOT NULL THEN delete_at_height
				     WHEN delete_at_height IS NULL THEN %[1]s
				     WHEN delete_at_height < %[2]s THEN %[2]s
				     ELSE delete_at_height
				 END
				WHERE hash = $1
				RETURNING id
			`, flooredDAHSQL("transactions.id", "$3", retention), minedFloorSQL("transactions.id", retention))
		} else {
			qUpdate = `
				UPDATE transactions SET
				 conflicting = $2
				,delete_at_height = CASE
				     WHEN preserve_until IS NOT NULL THEN delete_at_height
				     ELSE COALESCE(delete_at_height, $3)
				 END
				WHERE hash = $1
				RETURNING id
			`
		}
	} else {
		qUpdate = `
			UPDATE transactions SET
			 conflicting = $2
			,delete_at_height = $3
			WHERE hash = $1
			RETURNING id
		`
	}

	affectedParentSpends := make([]*utxo.Spend, 0, len(txHashes))
	spendingTxHashes := make([]chainhash.Hash, 0, len(txHashes))

	var utxoHash *chainhash.Hash

	// Read pass — resolve every conflicting tx's metadata and current spend state
	// BEFORE opening the write transaction below.
	//
	// s.Get and s.GetSpend both query the connection pool directly; they do not
	// run on the txn opened further down. Calling them from inside that txn's
	// loop (as this used to do) self-deadlocks on SQLite: the txn holds SQLite's
	// single writer lock, s.Get/s.GetSpend block waiting for a connection that is
	// waiting on that same lock, and the txn — stuck inside this same call
	// stack — never reaches Commit() to release it. Latent only because the sole
	// shared-suite caller of SetConflicting(..., true) runs against
	// Aerospike/Postgres, not SQLite. Doing every read up front, before Begin(),
	// removes the cross-connection wait entirely rather than papering over it
	// with a timeout or a second connection.
	// Retain only what the write pass consumes — each tx's parent txids — rather
	// than the full transaction bodies s.Get returns. MarkConflictingRecursively
	// calls SetConflicting with a whole BFS level, so keeping every body alive
	// until the write loop finished would materialise that level's transactions
	// simultaneously on a path that already handles unbounded cascades.
	//
	// Note on staleness: hoisting the reads widens an existing scan-to-commit
	// window rather than introducing one. affectedParentSpends is built purely
	// from each tx's own inputs and cannot go stale, but spendingTxHashes — the
	// cascade set read from each tx's outputs below — is now resolved further
	// ahead of the commit for a multi-hash call. A child that commits its spend
	// in between is absent from that set, and MarkConflictingRecursively drives
	// its BFS off it, so the miss propagates to the whole descendant walk. That
	// is the race tracked in #1228; this only makes its window wider.
	parentHashes := make([][]chainhash.Hash, len(txHashes))

	for idx, conflictingTxHash := range txHashes {
		// get the extended tx
		txMeta, err := s.Get(ctx, &conflictingTxHash, fields.Tx, fields.Utxos)
		if err != nil {
			return nil, nil, err
		}

		if txMeta == nil || txMeta.Tx == nil {
			return nil, nil, errors.NewProcessingError("[SetConflicting][%s] record carries no transaction body, so its inputs and outputs cannot be resolved", conflictingTxHash.String())
		}

		parentHashes[idx] = parentHashesOf(txMeta.Tx)

		for i, input := range txMeta.Tx.Inputs {
			utxoHash, err = util.UTXOHashFromInput(input)
			if err != nil {
				return nil, nil, err
			}

			spend := &utxo.Spend{
				TxID:         input.PreviousTxIDChainHash(),
				Vout:         input.PreviousTxOutIndex,
				UTXOHash:     utxoHash,
				SpendingData: spendpkg.NewSpendingData(&conflictingTxHash, i),
			}

			affectedParentSpends = append(affectedParentSpends, spend)
		}

		// Read the actual spend edges, independent of the parent's flags.
		// GetSpend reports CONFLICTING while clearing a conflict, hiding the
		// SPENT status and preventing UnmarkConflictingRecursively from reaching
		// descendants. The full metadata already contains the stored edges.
		for _, spendingData := range txMeta.SpendingDatas {
			if spendingData != nil && spendingData.TxID != nil && !spendingData.TxID.IsEqual(&subtree.FrozenBytesTxHash) {
				spendingTxHashes = append(spendingTxHashes, *spendingData.TxID)
			}
		}
	}

	// Write pass — only the UPDATE and its dependent conflicting_children insert
	// run inside the transaction; both are pure writes plus the id RETURNING from
	// the UPDATE that updateParentConflictingChildren needs.
	var transactionID int

	txn, err := s.db.Begin()
	if err != nil {
		return nil, nil, err
	}

	defer func() {
		_ = txn.Rollback()
	}()

	for idx, conflictingTxHash := range txHashes {
		if err = txn.QueryRowContext(ctx, qUpdate, conflictingTxHash[:], setValue, deleteAtHeight).Scan(&transactionID); err != nil {
			return nil, nil, errors.NewStorageError("failed to set conflicting flag for %s", conflictingTxHash, err)
		}

		if err = s.updateParentConflictingChildren(ctx, transactionID, parentHashes[idx], txn); err != nil {
			return nil, nil, err
		}
	}

	if err = txn.Commit(); err != nil {
		return nil, nil, errors.NewStorageError("failed to commit conflicting transaction", err)
	}

	return affectedParentSpends, spendingTxHashes, nil
}

// setLockedPipelined pipelines all lock UPDATE statements in a single network flush (postgres only).
func (s *Store) setLockedPipelined(ctx context.Context, txHashes []chainhash.Hash) error {
	sqlConn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer sqlConn.Close()

	return sqlConn.Raw(func(driverConn interface{}) error {
		pgxConn := driverConn.(*stdlib.Conn).Conn()

		batch := &pgx.Batch{}
		q := `UPDATE transactions SET conflict_owner = NULL, locked = true, delete_at_height = NULL WHERE hash = $1`
		for i := range txHashes {
			batch.Queue(q, txHashes[i][:])
		}

		br := pgxConn.SendBatch(ctx, batch)
		if batchErr := br.Close(); batchErr != nil {
			return errors.NewStorageError("failed to pipeline set locked", batchErr)
		}
		return nil
	})
}

// LockUnmined is not supported and locks nothing.
func (s *Store) LockUnmined(_ context.Context, _ []chainhash.Hash) ([]chainhash.Hash, []chainhash.Hash, error) {
	return nil, nil, errors.NewProcessingError("[LockUnmined] the sql utxo store does not lock conditionally on the mined state")
}

func (s *Store) SetLocked(ctx context.Context, txHashes []chainhash.Hash, setValue bool) (err error) {
	defer wrapDriverFault(&err)

	// When locking (setValue=true), clear delete_at_height.
	// Mirrors aerospike setLocked: locked tx should not be pruned.
	// When unlocking (setValue=false), recalculate DAH based on current state.
	// Mirrors aerospike setLocked which restores DAH when conditions are met.

	if setValue {
		// Postgres: pipeline all lock UPDATEs in a single network flush
		if s.engine == "postgres" {
			return s.setLockedPipelined(ctx, txHashes)
		}
		// SQLite: sequential updates
		q := `
			UPDATE transactions
			SET conflict_owner = NULL, locked = true, delete_at_height = NULL
			WHERE hash = $1
		`
		for _, txHash := range txHashes {
			if _, err := s.db.ExecContext(ctx, q, txHash[:]); err != nil {
				return errors.NewStorageError("failed to set locked flag for %s", txHash, err)
			}
		}
		return nil
	}

	// Postgres: single-hash unlock → use batcher.
	if s.unlockBatcher != nil && len(txHashes) == 1 {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		done := make(chan error, 1)
		s.unlockBatcher.PutCtx(ctx, &batchUnlockItem{hash: txHashes[0], done: done})
		select {
		case err := <-done:
			return err
		case <-ctx.Done():
			s.logger.Warnf("[setLockedBatched] context cancelled while waiting for batcher result — unlock may or may not be applied")
			return ctx.Err()
		}
	}

	// Postgres: bulk unlock + DAH in chunked UPDATE statements
	if s.engine == "postgres" {
		return s.setUnlockedBulk(ctx, txHashes)
	}

	// SQLite: sequential unlock + DAH
	txn, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() {
		_ = txn.Rollback()
	}()

	q := `
		UPDATE transactions
		SET conflict_owner = NULL, locked = false
		WHERE hash = $1
		RETURNING id
	`

	for _, txHash := range txHashes {
		var transactionID int
		err := txn.QueryRowContext(ctx, q, txHash[:]).Scan(&transactionID)
		if err != nil {
			return errors.NewStorageError("failed to clear locked flag for %s", txHash, err)
		}

		// Recalculate DAH now that the tx is unlocked
		if err = s.setDAH(ctx, txn, transactionID); err != nil {
			return err
		}
	}

	if err = txn.Commit(); err != nil {
		return errors.NewStorageError("failed to commit unlock transaction", err)
	}

	return nil
}

// setUnlockedBulk performs a bulk unlock + DAH recalculation for Postgres.
// Replaces 3N sequential queries (unlock + setDAH SELECT + setDAH UPDATE per tx)
// with 1 UPDATE per chunk of maxINClauseSize hashes.
func (s *Store) setUnlockedBulk(ctx context.Context, txHashes []chainhash.Hash) error {
	retention := s.settings.GetUtxoStoreSpentDeleteRetention()

	for i := 0; i < len(txHashes); i += maxINClauseSize {
		end := i + maxINClauseSize
		if end > len(txHashes) {
			end = len(txHashes)
		}
		chunk := txHashes[i:end]

		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		hashBytes := make([][]byte, len(chunk))
		for j := range chunk {
			hashBytes[j] = chunk[j][:]
		}

		if retention == 0 {
			// No DAH needed — simple bulk unlock
			inClause, args := buildINClause(hashBytes, 1)
			q := fmt.Sprintf(`UPDATE transactions SET conflict_owner = NULL, locked = false WHERE hash IN %s`, inClause)
			if _, err := s.db.ExecContext(ctx, q, args...); err != nil {
				return errors.NewStorageError("failed to bulk unlock transactions", err)
			}
		} else {
			// Bulk unlock + DAH recalculation in a single UPDATE.
			// The CTE computes per-row state (unspent count, conflicting, etc.)
			// and the UPDATE applies the DAH logic from setDAH in one pass.
			newDAH := int64(s.GetBlockHeight() + 1 + retention)

			// $1 = newDAH, hashes start at $2
			inClause, hashArgs := buildINClause(hashBytes, 2)
			args := make([]interface{}, 0, 1+len(hashArgs))
			args = append(args, newDAH)
			args = append(args, hashArgs...)

			q := fmt.Sprintf(`
				WITH tx_state AS (
					SELECT t.id,
					       t.conflicting,
					       t.preserve_until IS NOT NULL AS has_preserve,
					       t.unmined_since IS NULL AS on_longest_chain,
					       t.delete_at_height,
					       (SELECT count(*) FROM outputs o
					        WHERE o.transaction_id = t.id AND o.spending_data IS NULL AND `+s.inUTXOSetSQL()+`) AS unspent,
					       EXISTS(SELECT 1 FROM block_ids bi
					        WHERE bi.transaction_id = t.id) AS has_blocks
					FROM transactions t
					WHERE t.hash IN %s
				)
				UPDATE transactions t
				SET conflict_owner = NULL, locked = false,
				    delete_at_height = CASE
				        WHEN s.has_preserve THEN t.delete_at_height
				        WHEN s.conflicting AND t.delete_at_height IS NULL THEN %[2]s
				        WHEN s.conflicting AND t.delete_at_height < %[3]s THEN %[3]s
				        WHEN s.conflicting THEN t.delete_at_height
				        WHEN s.unspent = 0 AND s.has_blocks AND s.on_longest_chain
				             AND (t.delete_at_height IS NULL OR t.delete_at_height < %[2]s) THEN %[2]s
				        WHEN s.unspent = 0 AND s.has_blocks AND s.on_longest_chain THEN t.delete_at_height
				        WHEN t.delete_at_height IS NOT NULL THEN NULL
				        ELSE t.delete_at_height
				    END
				FROM tx_state s
				WHERE t.id = s.id
			`, inClause, flooredDAHSQL("t.id", "$1", retention), minedFloorSQL("t.id", retention))

			if _, err := s.db.ExecContext(ctx, q, args...); err != nil {
				return errors.NewStorageError("failed to bulk unlock+DAH transactions", err)
			}
		}
	}

	return nil
}

// MarkTransactionsOnLongestChain updates unmined_since for transactions based on their chain status.
// Marking on the longest chain also re-evaluates the delete_at_height (see the query below).
//
// This function is critical for maintaining data integrity during blockchain reorganizations.
// It ensures transactions have the correct unmined_since value based on whether they are on
// the longest (main) chain or on a side chain.
//
// Behavior:
//   - onLongestChain=true: Clears unmined_since (transaction is mined on main chain)
//   - onLongestChain=false: Keeps an existing unmined_since; a NULL value is stamped with
//     utxo.BackdatedUnminedSince (see the Aerospike implementation for why)
//
// CRITICAL - Resilient Error Handling (Must Not Fail Fast):
// This function attempts to update ALL transactions even if some fail. This is essential during
// large reorgs where millions of transactions need updating.
//
// Error handling strategy:
//   - Processes ALL transactions (does not stop on first error)
//   - Collects up to 10 errors for logging/debugging (prevents log spam)
//   - Logs summary: attempted, succeeded, failed counts
//   - Returns aggregated errors after attempting all transactions
//   - onLongestChain=true: transactions the store does not hold are logged and skipped
//   - onLongestChain=false: a transaction the store does not hold is FATAL
//
// Why resilient processing is critical:
//   - Large reorgs can affect millions of transactions
//   - Transient network errors shouldn't prevent updating other transactions
//   - Maximizes data integrity by updating as many as possible
//
// Missing transactions, see the Aerospike implementation: a winning tx of a reorg
// can be pruned legitimately and has nothing to clear; a tx moved off the longest
// chain without a record would go back into block assembly.
//
// Timing guarantee:
// This function is called synchronously from reset/reorg operations. By the time cleanup
// operations run (via setBestBlockHeader), all MarkTransactionsOnLongestChain calls have
// completed, ensuring cleanup only sees consistent transaction state.
//
// Called from:
//   - BlockAssembler.reset() - marks moveBack transactions during large reorgs
//   - SubtreeProcessor.reorgBlocks() - marks transactions during small/medium reorgs
//   - loadUnminedTransactions() - fixes data inconsistencies
//
// Parameters:
//   - ctx: Context for cancellation
//   - txHashes: Transactions to update (can be millions during large reorgs)
//   - onLongestChain: true = clear unmined_since (mined), false = set unmined_since (unmined)
//
// Returns:
//   - error: Aggregated errors (up to 10) if any failures occurred
//
// existingHashes runs the existence query of MarkTransactionsOnLongestChain and
// returns the hashes it found.
func (s *Store) existingHashes(ctx context.Context, q string, args []interface{}) (map[string]bool, error) {
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}

	defer rows.Close()

	found := make(map[string]bool)

	for rows.Next() {
		var hb []byte
		if err = rows.Scan(&hb); err != nil {
			return nil, err
		}

		found[string(hb)] = true
	}

	return found, rows.Err()
}

func (s *Store) MarkTransactionsOnLongestChain(ctx context.Context, txHashes []chainhash.Hash, onLongestChain bool) (err error) {
	defer wrapDriverFault(&err)

	if len(txHashes) == 0 {
		return nil
	}

	attempted := len(txHashes)
	totalUpdated := 0
	allErrors := make([]error, 0, 10)
	errorCount := 0
	missingCount := 0

	var firstMissing []chainhash.Hash

	// Convert all hashes to byte arrays up front
	allHashBytes := make([][]byte, len(txHashes))
	for i := range txHashes {
		allHashBytes[i] = txHashes[i][:]
	}

	currentBlockHeight := s.GetBlockHeight()

	// Process in chunks to stay within SQLite's parameter limit
	for i := 0; i < len(allHashBytes); i += maxINClauseSize {
		end := i + maxINClauseSize
		if end > len(allHashBytes) {
			end = len(allHashBytes)
		}
		chunk := allHashBytes[i:end]

		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		var q string
		var args []interface{}

		if onLongestChain {
			// A record without unmined_since is on the longest chain already: setMined cleared it for its
			// block, and the mark would only restamp its delete height, if it has one (none while an output
			// is unspent). It is left alone; a reorg's
			// winners are mostly such records. The shortfall check below tells them from missing ones.
			//
			// hashes start at $1
			var retention uint32
			if s.settings != nil {
				retention = s.settings.GetUtxoStoreSpentDeleteRetention()
			}

			if retention > 0 {
				// The pruner clears the DAH of unmined records, and txs validated while their block was
				// on a fork get none from setMined, so a tx brought onto the longest chain here must get
				// its DAH again. This is the common case in reorgBlocks (the txs of the blocks moved
				// forward), not only the BlockAssembler repair path.
				//
				// There is no mined block in this call, so the DAH is stamped from
				// max(the store's current height + 1, the tx's highest block height) + retention. The
				// +1 is the same lag allowance setDAH makes (the store height trails the block being
				// validated), so a tx re-stamped here is pruned no sooner than a spend would have
				// allowed. The block heights are what setMined would have stamped from, so the DAH is
				// the setMined value or later.
				//
				// Same rules as Lua setDeleteAtHeight and the Aerospike path: a preserved tx is left
				// alone; a conflicting tx gets a DAH if it has none, raised to the mined floor if lower; any other
				// tx gets the DAH (set if none, raised if lower, never lowered) when it is in a block and
				// has no unspent output, and a stale DAH is cleared when it is not.
				// Current height is $1, retention $2, hashes start at $3.
				inClause, inArgs := buildINClause(chunk, 3)
				newDAH := flooredDAHSQL("transactions.id", "CAST($1 AS BIGINT) + CAST($2 AS BIGINT)", retention)
				minedFloor := minedFloorSQL("transactions.id", retention)
				eligible := `(EXISTS (SELECT 1 FROM block_ids b WHERE b.transaction_id = transactions.id)
				              AND NOT EXISTS (SELECT 1 FROM outputs o WHERE o.transaction_id = transactions.id AND o.spending_data IS NULL AND ` + s.inUTXOSetSQL() + `))`
				q = fmt.Sprintf(`
					UPDATE transactions
					SET unmined_since = NULL
					   ,delete_at_height = CASE
					        WHEN preserve_until IS NOT NULL THEN delete_at_height
					        WHEN conflicting THEN CASE
					            WHEN delete_at_height IS NULL THEN %[1]s
					            WHEN delete_at_height < %[4]s THEN %[4]s
					            ELSE delete_at_height
					        END
					        WHEN %[3]s THEN
					            CASE WHEN delete_at_height IS NULL OR delete_at_height < %[1]s THEN %[1]s ELSE delete_at_height END
					        ELSE NULL
					    END
					WHERE hash IN %[2]s AND unmined_since IS NOT NULL
				`, newDAH, inClause, eligible, minedFloor)
				args = append([]interface{}{int64(currentBlockHeight) + 1, int64(retention)}, inArgs...)
			} else {
				// hashes start at $1
				inClause, inArgs := buildINClause(chunk, 1)
				q = fmt.Sprintf(`UPDATE transactions SET unmined_since = NULL WHERE hash IN %s AND unmined_since IS NOT NULL`, inClause)
				args = inArgs
			}
		} else {
			// unminedSince is $1, hashes start at $2. COALESCE keeps an existing unmined_since;
			// only a NULL value (mined -> unmined) is stamped, and it is backdated so the
			// pruner's parent-preservation scan picks the transaction up on its next cycle
			// (issue 1768; see utxo.BackdatedUnminedSince).
			unminedSince := utxo.BackdatedUnminedSince(currentBlockHeight, s.settings.UtxoStore.UnminedTxRetention)

			inClause, inArgs := buildINClause(chunk, 2)
			q = fmt.Sprintf(`UPDATE transactions SET unmined_since = COALESCE(unmined_since, $1) WHERE hash IN %s`, inClause)
			args = append([]interface{}{unminedSince}, inArgs...)
		}

		result, err := s.db.ExecContext(ctx, q, args...)
		if err != nil {
			errorCount += len(chunk)
			if len(allErrors) < 10 {
				s.logger.Errorf("[MarkTransactionsOnLongestChain] chunk %d-%d error: %v", i, end-1, err)
				allErrors = append(allErrors, errors.NewStorageError("failed to mark chunk %d-%d: %v", i, end-1, err))
			}
			continue
		}

		rowsAffected, _ := result.RowsAffected()
		totalUpdated += int(rowsAffected)

		// If fewer rows updated than expected, find which ones are missing (a
		// hash given twice also updates one row)
		if int(rowsAffected) < len(chunk) {
			// Query to find which hashes actually exist to identify the missing ones
			qCheck := fmt.Sprintf(`SELECT hash FROM transactions WHERE hash IN %s`, func() string {
				cl, _ := buildINClause(chunk, 1)
				return cl
			}())
			_, checkArgs := buildINClause(chunk, 1)
			foundHashes, qErr := s.existingHashes(ctx, qCheck, checkArgs)
			if qErr != nil {
				// the shortfall cannot be told apart: count it as failed
				errorCount += len(chunk) - int(rowsAffected)
				s.logger.Errorf("[MarkTransactionsOnLongestChain] could not identify missing txs in chunk %d-%d: %v", i, end-1, qErr)
			} else {
				for _, hb := range chunk {
					if !foundHashes[string(hb)] {
						missingCount++

						if len(firstMissing) < 10 {
							var h chainhash.Hash
							copy(h[:], hb)
							firstMissing = append(firstMissing, h)
						}
					}
				}
			}
		}
	}

	// Log summary
	s.logger.Infof("[MarkTransactionsOnLongestChain] completed: attempted=%d, updated=%d, failed=%d, missing=%d, onLongestChain=%t",
		attempted, totalUpdated, errorCount, missingCount, onLongestChain)

	if missingCount > 0 {
		if !onLongestChain {
			s.logger.Fatalf("CRITICAL: %d MISSING transactions during MarkTransactionsOnLongestChain(false) - data integrity compromised, first: %v",
				missingCount, firstMissing)
		} else {
			s.logger.Errorf("[MarkTransactionsOnLongestChain] skipped %d transactions the store does not hold, first: %v",
				missingCount, firstMissing)
		}
	}

	if len(allErrors) > 0 {
		if errorCount > 10 {
			s.logger.Errorf("[MarkTransactionsOnLongestChain] only returned first 10 of %d errors", errorCount)
		}
		return errors.Join(allErrors...)
	}

	return nil
}

// DBExecutor interface for database operations needed by schema creation
type DBExecutor interface {
	Exec(query string, args ...interface{}) (sql.Result, error)
	Close() error
}

// Advisory lock ID for UTXO schema creation serialization across pods.
const utxoSchemaLockID int64 = 7_265_726_117 // "tera" + "ux" in ASCII-ish

// createPostgresSchema creates the schema holding the index build lock and the
// schema lock, both on one connection that also runs the schema statements, so
// startup needs a single connection from the pool. The database is closed if it
// fails.
func createPostgresSchema(ctx context.Context, logger ulogger.Logger, db *usql.DB) error {
	if err := createPostgresSchemaOnOneConn(ctx, logger, db); err != nil {
		_ = db.Close()
		return err
	}

	return nil
}

func createPostgresSchemaOnOneConn(ctx context.Context, logger ulogger.Logger, db *usql.DB) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return errors.NewStorageError("could not get a connection for schema creation", err)
	}

	defer func() {
		_ = conn.Close()
	}()

	release, err := holdConflictingIndexBuildLock(ctx, logger, conn)
	if err != nil {
		return err
	}

	defer release()

	// Serializes with processes running a release that does not take the
	// build lock.
	if _, err = conn.ExecContext(ctx, `SELECT pg_advisory_lock($1)`, utxoSchemaLockID); err != nil {
		return errors.NewStorageError("could not take the schema lock", err)
	}

	defer func() {
		unlockCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		_, _ = conn.ExecContext(unlockCtx, `SELECT pg_advisory_unlock($1)`, utxoSchemaLockID)
	}()

	return createPostgresSchemaImpl(connExecutor{ctx: ctx, conn: conn}, logger)
}

// connExecutor runs the schema statements on the connection that holds the
// schema locks. Close does nothing: closing the connection would hand it back to
// the pool still holding the locks; createPostgresSchema closes the database on
// failure instead.
type connExecutor struct {
	ctx  context.Context
	conn *sql.Conn
}

func (c connExecutor) Exec(query string, args ...interface{}) (sql.Result, error) {
	return c.conn.ExecContext(c.ctx, query, args...)
}

func (c connExecutor) Close() error { return nil }

// sqlLaneColumn is one nullable lane column of the SQL UTXO store.
type sqlLaneColumn struct{ table, column, postgresType, sqliteType string }

// sqlLaneColumns are the store's lane columns, added to a database created before them at every
// open, at every lane migration step, as lane_position on transactions always has been. Each is
// nullable with no default, so Postgres only changes its catalog and does not rewrite the table,
// and every row already stored reads NULL, meaning no position.
//
//   - transactions.lane_position is the record's own lane position.
//   - transactions.parent_lane_positions is the child's copy of its parents' positions, eight
//     bytes per distinct parent in TxInpoints parent order (util/lane).
//   - outputs.spending_lane_position is the spender's lane position, written beside
//     spending_data by the spend that writes it.
//
// Nothing in this build writes the last two; the step that makes them mandatory does.
var sqlLaneColumns = []sqlLaneColumn{
	{"transactions", "lane_position", "BIGINT", "BIGINT"},
	{"transactions", "parent_lane_positions", "BYTEA", "BLOB"},
	{"outputs", "spending_lane_position", "BIGINT", "BIGINT"},
}

// spendingHeightColumn is outputs.spending_height, the block height of the spend
// recorded in spending_data, which the replay check reads.
var spendingHeightColumn = sqlLaneColumn{"outputs", "spending_height", "INTEGER", "INTEGER"}

// unspendableColumn is outputs.unspendable, which says in which eras ShouldStoreOutputAsUTXO
// leaves an output out of the UTXO set (see outputUnspendable). A row written before the
// column existed reads NULL and is counted as a UTXO, as every row was before.
var unspendableColumn = sqlLaneColumn{"outputs", "unspendable", "BOOLEAN", "BOOLEAN"}

// conflictOwnerColumn is transactions.conflict_owner and conflictRecoveryColumn is
// conflict_intents.recovery. They are added like the lane columns, so an open on a current schema
// takes no lock on either table.
var (
	conflictOwnerColumn    = sqlLaneColumn{"transactions", "conflict_owner", "BYTEA", "BLOB"}
	conflictRecoveryColumn = sqlLaneColumn{"conflict_intents", "recovery", "BYTEA", "BLOB"}
)

// addLaneColumnSQL adds one lane column when it is missing. The catalog check skips the lock on a
// current schema; IF NOT EXISTS makes a second process that passed the check at the same moment a
// no-op instead of a duplicate-column error. lock_timeout bounds the wait for the
// table lock: ADD COLUMN needs ACCESS EXCLUSIVE, and while it waits behind an open transaction on
// the table (a pruner batch on a pod still running the old build, say) every later read and write
// on the table queues behind it.
func addLaneColumnSQL(c sqlLaneColumn) string {
	return `
		DO $$
		BEGIN
			IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = '` + c.table + `'::regclass AND attname = '` + c.column + `' AND NOT attisdropped) THEN
				PERFORM set_config('lock_timeout', '200ms', true);
				ALTER TABLE ` + c.table + ` ADD COLUMN IF NOT EXISTS ` + c.column + ` ` + c.postgresType + `;
			END IF;
		END $$;
	`
}

// laneColumnMigrationLimit is how long an open keeps retrying a refused table lock: once across
// the lane columns and spending_height together, once across the two conflict columns, and once
// for each missing index. It bounds the retries of the lock request, not the time an index build
// takes once its lock is granted. It only matters when a column or index is missing, beside a
// process that keeps a transaction open on its table for all of this time.
var laneColumnMigrationLimit = 5 * time.Minute

// addLanePositionColumn adds every lane column, under one deadline limit from now. For each, when
// the table lock is not granted within the lock_timeout it backs off and tries again until the
// deadline has passed. Each attempt is its own statement, so between attempts nothing holds or
// waits for a lock on the table. The attempts take ACCESS EXCLUSIVE on transactions and, for
// spending_lane_position, on outputs, each only for its 200ms lock_timeout when not granted.
func addLanePositionColumn(db DBExecutor, limit time.Duration) error {
	deadline := time.Now().Add(limit)

	for _, c := range sqlLaneColumns {
		if err := addLaneColumn(db, c, deadline); err != nil {
			return errors.NewStorageError("could not add %s column to %s table", c.column, c.table, err)
		}
	}

	return nil
}

func addLaneColumn(db DBExecutor, c sqlLaneColumn, deadline time.Time) error {
	return execWithLockRetry(db, addLaneColumnSQL(c), deadline)
}

func execWithLockRetry(db DBExecutor, stmt string, deadline time.Time) error {
	ctx := context.Background()

	switch e := db.(type) {
	case connExecutor:
		ctx = e.ctx
	case dbExecutor:
		ctx = e.ctx
	}

	backoff := 50 * time.Millisecond

	for {
		_, err := db.Exec(stmt)
		if err == nil || !isLockNotAvailable(err) || time.Now().After(deadline) {
			return err
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}

		backoff = min(2*backoff, 2*time.Second)
	}
}

// createPostgresIndex skips an existing index without taking a lock on its table. A missing
// index retries its lock request for up to laneColumnMigrationLimit, each attempt under a 200ms
// lock_timeout, so later writers on the table queue behind an attempt for at most that long. Once
// the lock is granted they wait for the whole build.
func createPostgresIndex(db DBExecutor, name, statement string) error {
	deadline := time.Now().Add(laneColumnMigrationLimit)

	return execWithLockRetry(db, `
		DO $$
		BEGIN
			IF to_regclass('`+name+`') IS NULL THEN
				PERFORM set_config('lock_timeout', '200ms', true);
				`+statement+`
			END IF;
		END $$;
	`, deadline)
}

// addSqliteLaneColumns is addLanePositionColumn for SQLite, which has no lock to wait for.
func addSqliteLaneColumns(ctx context.Context, db *usql.DB) error {
	for _, c := range sqlLaneColumns {
		var n int
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM pragma_table_info('`+c.table+`') WHERE name = $1`, c.column).Scan(&n); err != nil {
			return errors.NewStorageError("could not check %s table for %s column", c.table, c.column, err)
		}

		if n > 0 {
			continue
		}

		if _, err := db.ExecContext(ctx, `ALTER TABLE `+c.table+` ADD COLUMN `+c.column+` `+c.sqliteType); err != nil {
			return errors.NewStorageError("could not add %s column to %s table", c.column, c.table, err)
		}
	}

	return nil
}

// PrepareLaneSchema installs the store's lane columns. Every open already does; this is the
// explicit form an operator runs at off before the historical conversion. Restart every process
// of the node afterwards.
func (s *Store) PrepareLaneSchema(ctx context.Context) (err error) {
	defer wrapDriverFault(&err)

	if s.engine != string(util.Postgres) {
		return addSqliteLaneColumns(ctx, s.db)
	}

	return addLanePositionColumn(dbExecutor{ctx: ctx, db: s.db}, laneColumnMigrationLimit)
}

// dbExecutor runs statements on the pool with a context.
type dbExecutor struct {
	ctx context.Context
	db  *usql.DB
}

func (d dbExecutor) Exec(query string, args ...interface{}) (sql.Result, error) {
	return d.db.ExecContext(d.ctx, query, args...)
}

func (d dbExecutor) Close() error { return nil }

// isLockNotAvailable reports a Postgres lock_timeout (55P03) from either driver.
func isLockNotAvailable(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == usql.PgErrLockNotAvailable
	}

	var pqErr *pq.Error
	if errors.As(err, &pqErr) {
		return pqErr.Code == usql.PgErrLockNotAvailable
	}

	return false
}

// createPostgresSchemaImpl contains the actual implementation, now testable
func createPostgresSchemaImpl(db DBExecutor, logger ulogger.Logger) error {
	if _, err := db.Exec(`
      CREATE TABLE IF NOT EXISTS transactions (
         id               BIGSERIAL PRIMARY KEY
        ,hash             BYTEA NOT NULL
        ,version          BIGINT NOT NULL
        ,lock_time        BIGINT NOT NULL
        ,fee              BIGINT NOT NULL
		,size_in_bytes    BIGINT NOT NULL
		,coinbase         BOOLEAN DEFAULT FALSE NOT NULL
		,frozen           BOOLEAN DEFAULT FALSE NOT NULL
        ,conflicting      BOOLEAN DEFAULT FALSE NOT NULL
        ,locked           BOOLEAN DEFAULT FALSE NOT NULL
        ,delete_at_height BIGINT
        ,unmined_since    BIGINT
        ,preserve_until   BIGINT
        ,lane_position    BIGINT
        ,inserted_at      TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
	  );
	`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create transactions table - [%+v]", err)
	}

	if err := createPostgresIndex(db, "ux_transactions_hash", `CREATE UNIQUE INDEX IF NOT EXISTS ux_transactions_hash ON transactions (hash);`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create ux_transactions_hash index - [%+v]", err)
	}

	if err := createPostgresIndex(db, "px_unmined_since_transactions", `CREATE INDEX IF NOT EXISTS px_unmined_since_transactions ON transactions (unmined_since) WHERE unmined_since IS NOT NULL;`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create px_unmined_since_transactions index - [%+v]", err)
	}

	if err := createPostgresIndex(db, "ux_transactions_delete_at_height", `CREATE INDEX IF NOT EXISTS ux_transactions_delete_at_height ON transactions (delete_at_height) WHERE delete_at_height IS NOT NULL;`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create ux_transactions_delete_at_height index - [%+v]", err)
	}

	// The previous transaction hash may exist in this table
	if _, err := db.Exec(`
      CREATE TABLE IF NOT EXISTS inputs (
          transaction_id            BIGINT NOT NULL REFERENCES transactions(id) ON DELETE CASCADE
         ,idx                       BIGINT NOT NULL
         ,previous_transaction_hash BYTEA NOT NULL
         ,previous_tx_idx           BIGINT NOT NULL
         ,previous_tx_satoshis      BIGINT NOT NULL
         ,previous_tx_script        BYTEA
         ,unlocking_script          BYTEA NOT NULL
         ,sequence_number           BIGINT NOT NULL
      ,PRIMARY KEY (transaction_id, idx)
	  );
	`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create inputs table - [%+v]", err)
	}

	// Ensure inputs FK has ON DELETE CASCADE — only drop+recreate if it exists without CASCADE
	if _, err := db.Exec(`
		DO $$
		BEGIN
			IF EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'inputs_transaction_id_fkey' AND contype = 'f' AND confdeltype != 'c') THEN
				ALTER TABLE inputs DROP CONSTRAINT inputs_transaction_id_fkey;
			END IF;
			IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'inputs_transaction_id_fkey' AND contype = 'f') THEN
				ALTER TABLE inputs ADD CONSTRAINT inputs_transaction_id_fkey FOREIGN KEY (transaction_id) REFERENCES transactions(id) ON DELETE CASCADE;
			END IF;
		END $$;
	`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not ensure CASCADE foreign key on inputs table - [%+v]", err)
	}

	// All fields are NOT NULL except for the spending_data which is NULL for unspent outputs.
	// The utxo_hash is a hash of the transaction_id, idx, locking_script and satoshis and is used as a checksum of a utxo.
	// The spending_data is the transaction_id of the transaction that spends this utxo
	if _, err := db.Exec(`
      CREATE TABLE IF NOT EXISTS outputs (
         transaction_id           BIGINT NOT NULL REFERENCES transactions(id) ON DELETE CASCADE
        ,idx                      BIGINT NOT NULL
        ,locking_script           BYTEA NOT NULL
        ,satoshis                 BIGINT NOT NULL
        ,coinbase_spending_height BIGINT NOT NULL
        ,utxo_hash 			      BYTEA NOT NULL
        ,spending_data            BYTEA
        ,frozen                   BOOLEAN DEFAULT FALSE
        ,spendableIn              INT
        ,spending_height          INTEGER
        ,unspendable              BOOLEAN
        ,PRIMARY KEY (transaction_id, idx)
	  );
	`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create outputs table - [%+v]", err)
	}

	// Ensure outputs FK has ON DELETE CASCADE — only drop+recreate if it exists without CASCADE
	if _, err := db.Exec(`
		DO $$
		BEGIN
			IF EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'outputs_transaction_id_fkey' AND contype = 'f' AND confdeltype != 'c') THEN
				ALTER TABLE outputs DROP CONSTRAINT outputs_transaction_id_fkey;
			END IF;
			IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'outputs_transaction_id_fkey' AND contype = 'f') THEN
				ALTER TABLE outputs ADD CONSTRAINT outputs_transaction_id_fkey FOREIGN KEY (transaction_id) REFERENCES transactions(id) ON DELETE CASCADE;
			END IF;
		END $$;
	`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not ensure CASCADE foreign key on outputs table - [%+v]", err)
	}

	if _, err := db.Exec(`
      CREATE TABLE IF NOT EXISTS block_ids (
          transaction_id BIGINT NOT NULL REFERENCES transactions(id) ON DELETE CASCADE
         ,block_id       BIGINT NOT NULL
         ,block_height   BIGINT NOT NULL
         ,subtree_idx  BIGINT NOT NULL
         ,PRIMARY KEY (transaction_id, block_id)
	  );
	`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create block_ids table - [%+v]", err)
	}

	// Add new columns to block_ids table if they don't exist
	if _, err := db.Exec(`
		DO $$
		BEGIN
			IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = 'block_ids'::regclass AND attname = 'block_height' AND NOT attisdropped) THEN
				ALTER TABLE block_ids ADD COLUMN block_height BIGINT NOT NULL;
			END IF;

			IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = 'block_ids'::regclass AND attname = 'subtree_idx' AND NOT attisdropped) THEN
				ALTER TABLE block_ids ADD COLUMN subtree_idx BIGINT NOT NULL;
			END IF;
		END $$;
	`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not add new columns to block_ids table - [%+v]", err)
	}

	// Add unmined_since column to transactions table if it doesn't exist
	if _, err := db.Exec(`
		DO $$
		BEGIN
			IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = 'transactions'::regclass AND attname = 'unmined_since' AND NOT attisdropped) THEN
				ALTER TABLE transactions ADD COLUMN unmined_since BIGINT;
			END IF;
		END $$;
	`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not add unmined_since column to transactions table - [%+v]", err)
	}

	// Add preserve_until column to transactions table if it doesn't exist
	if _, err := db.Exec(`
		DO $$
		BEGIN
			IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = 'transactions'::regclass AND attname = 'preserve_until' AND NOT attisdropped) THEN
				ALTER TABLE transactions ADD COLUMN preserve_until BIGINT;
			END IF;
		END $$;
	`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not add preserve_until column to transactions table - [%+v]", err)
	}

	// One deadline bounds the lane columns and spending_height together.
	migrationDeadline := time.Now().Add(laneColumnMigrationLimit)

	if err := addLanePositionColumn(db, time.Until(migrationDeadline)); err != nil {
		_ = db.Close()
		return err
	}

	// The block height of the spend recorded in spending_data. NULL for an output
	// unspent or spent by a build that did not record it. It is not a lane column,
	// but it is added the same way: nullable, no default, a bounded lock wait.
	if err := addLaneColumn(db, spendingHeightColumn, migrationDeadline); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not add spending_height column to outputs table - [%+v]", err)
	}

	// Added the same way, under the same deadline.
	if err := addLaneColumn(db, unspendableColumn, migrationDeadline); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not add unspendable column to outputs table - [%+v]", err)
	}

	// ProcessExpiredPreservations finds the expired preservations on every pruner cycle. Without
	// this index that is a scan of the whole transactions table. It is created after the
	// preserve_until column is added above, for a database created before the column existed.
	if err := createPostgresIndex(db, "px_transactions_preserve_until", `CREATE INDEX IF NOT EXISTS px_transactions_preserve_until ON transactions (preserve_until) WHERE preserve_until IS NOT NULL;`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create px_transactions_preserve_until index - [%+v]", err)
	}

	// Ensure block_ids FK has ON DELETE CASCADE — only drop+recreate if it exists without CASCADE
	if _, err := db.Exec(`
		DO $$
		BEGIN
			IF EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'block_ids_transaction_id_fkey' AND contype = 'f' AND confdeltype != 'c') THEN
				ALTER TABLE block_ids DROP CONSTRAINT block_ids_transaction_id_fkey;
			END IF;
			IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'block_ids_transaction_id_fkey' AND contype = 'f') THEN
				ALTER TABLE block_ids ADD CONSTRAINT block_ids_transaction_id_fkey FOREIGN KEY (transaction_id) REFERENCES transactions(id) ON DELETE CASCADE;
			END IF;
		END $$;
	`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not ensure CASCADE foreign key on block_ids table - [%+v]", err)
	}

	if _, err := db.Exec(`
      CREATE TABLE IF NOT EXISTS conflicting_children (
         transaction_id        BIGINT NOT NULL REFERENCES transactions(id) ON DELETE CASCADE
        ,child_transaction_id  BIGINT NOT NULL
        ,PRIMARY KEY (transaction_id, child_transaction_id)
	  );
	`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create conflicting_children table - [%+v]", err)
	}

	// Partial index over unspent outputs, keyed by parent transaction_id.
	// Used by the spend-path bulk UPDATE's unspent_before CTE stage, which
	// counts how many outputs of each touched parent are still unspent to
	// decide whether this batch has drained the parent's last unspent output
	// (so DAH can be set). Without this index Postgres falls back to the
	// composite PK's leading column only — scanning every output of every
	// touched parent and filtering spending_data IS NULL after the read.
	// For data-carrier / large-fan-out parents that's thousands of rows per
	// parent per batch and was surfacing as multi-second IO:DataFileRead
	// waits inside sendSpendBatch on mainnet. With this partial index the
	// count reads just the unspent rows, which on a healthy chain is a small
	// minority of the outputs table, and their heap rows for the unspendable
	// flag.
	if err := createPostgresIndex(db, "px_outputs_unspent_by_parent", `CREATE INDEX IF NOT EXISTS px_outputs_unspent_by_parent ON outputs (transaction_id) WHERE spending_data IS NULL;`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create px_outputs_unspent_by_parent index - [%+v]", err)
	}

	// conflict_intents is the conflict-resolution write-ahead log (#861). One row
	// per in-flight ProcessConflicting / ReverseProcessConflicting operation,
	// inserted before the operation's first state mutation and deleted once its
	// terminal step commits. Rows that survive a restart drive replay. This table
	// is intentionally NOT tied to transactions(id) — intents reference tx hashes,
	// not row ids, and must outlive any individual transaction record.
	if _, err := db.Exec(`
      CREATE TABLE IF NOT EXISTS conflict_intents (
         intent_id     BYTEA PRIMARY KEY
        ,kind          TEXT NOT NULL
        ,block_height  BIGINT NOT NULL
        ,block_hash    BYTEA NOT NULL
        ,tx_hashes     BYTEA NOT NULL
        ,started_at    BIGINT NOT NULL
	  );
	`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create conflict_intents table - [%+v]", err)
	}

	// The conflict columns get their own deadline: the index build above can take longer than the
	// whole limit once its lock is granted.
	conflictColumnDeadline := time.Now().Add(laneColumnMigrationLimit)

	if err := addLaneColumn(db, conflictOwnerColumn, conflictColumnDeadline); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not add conflict_owner column to transactions table", err)
	}

	if err := addLaneColumn(db, conflictRecoveryColumn, conflictColumnDeadline); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not add recovery column to conflict_intents table", err)
	}

	// px_transactions_conflicting is not created here: New builds it in the
	// background with CREATE INDEX CONCURRENTLY, outside the schema lock (see
	// conflicting_index.go).

	return nil
}

func createSqliteSchema(db *usql.DB) error {
	if _, err := db.Exec(`
      CREATE TABLE IF NOT EXISTS transactions (
         id               INTEGER PRIMARY KEY AUTOINCREMENT
        ,hash             BLOB NOT NULL
        ,version          BIGINT NOT NULL
        ,lock_time        BIGINT NOT NULL
        ,fee              BIGINT NOT NULL
        ,size_in_bytes    BIGINT NOT NULL
		,coinbase         BOOLEAN DEFAULT FALSE NOT NULL
		,frozen           BOOLEAN DEFAULT FALSE NOT NULL
        ,conflicting      BOOLEAN DEFAULT FALSE NOT NULL
        ,locked           BOOLEAN DEFAULT FALSE NOT NULL
        ,delete_at_height BIGINT
        ,unmined_since    BIGINT
        ,preserve_until   BIGINT
        ,lane_position    BIGINT
        ,inserted_at      TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
	  );
	`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create transactions table - [%+v]", err)
	}

	if _, err := db.Exec(`CREATE UNIQUE INDEX IF NOT EXISTS ux_transactions_hash ON transactions (hash);`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create ux_transactions_hash idx - [%+v]", err)
	}

	if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS px_unmined_since_transactions ON transactions (unmined_since) WHERE unmined_since IS NOT NULL;`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create px_unmined_since_transactions idx - [%+v]", err)
	}

	// The previous transaction hash may exist in this table
	if _, err := db.Exec(`
      CREATE TABLE IF NOT EXISTS inputs (
         transaction_id            INTEGER NOT NULL REFERENCES transactions(id) ON DELETE CASCADE
        ,idx                       BIGINT NOT NULL
        ,previous_transaction_hash BLOB NOT NULL
        ,previous_tx_idx           BIGINT NOT NULL
        ,previous_tx_satoshis      BIGINT NOT NULL
        ,previous_tx_script        BLOB
        ,unlocking_script          BLOB NOT NULL
        ,sequence_number           BIGINT NOT NULL
      ,PRIMARY KEY (transaction_id, idx)
	  );
	`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create inputs table - [%+v]", err)
	}

	// All fields are NOT NULL except for the spending_data which is NULL for unspent outputs.
	// The utxo_hash is a hash of the transaction_id, idx, locking_script and satoshis and is used as a checksum of a utxo.
	// The spending_data is the transaction_id of the transaction and vin that spends this utxo
	if _, err := db.Exec(`
      CREATE TABLE IF NOT EXISTS outputs (
         transaction_id           INTEGER NOT NULL REFERENCES transactions(id) ON DELETE CASCADE
        ,idx                      BIGINT NOT NULL
        ,locking_script           BLOB NOT NULL
        ,satoshis                 BIGINT NOT NULL
        ,coinbase_spending_height BIGINT NOT NULL
        ,utxo_hash                BLOB NOT NULL
        ,spending_data            BLOB
        ,frozen                   BOOLEAN DEFAULT FALSE
        ,spendableIn              INT
        ,spending_height          INTEGER
        ,unspendable              BOOLEAN
        ,PRIMARY KEY (transaction_id, idx)
	  );
	`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create outputs table - [%+v]", err)
	}

	// Partial index over unspent outputs — see Postgres schema for rationale.
	// SQLite supports partial indexes via the WHERE clause.
	if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS px_outputs_unspent_by_parent ON outputs (transaction_id) WHERE spending_data IS NULL;`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create px_outputs_unspent_by_parent index - [%+v]", err)
	}

	if _, err := db.Exec(`
      CREATE TABLE IF NOT EXISTS block_ids (
         transaction_id INTEGER NOT NULL REFERENCES transactions(id) ON DELETE CASCADE
        ,block_id 			 BIGINT NOT NULL
        ,block_height        BIGINT NOT NULL
        ,subtree_idx       BIGINT NOT NULL
        ,PRIMARY KEY (transaction_id, block_id)
	  );
	`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create block_ids table - [%+v]", err)
	}

	if _, err := db.Exec(`
      CREATE TABLE IF NOT EXISTS conflicting_children (
         transaction_id        INTEGER NOT NULL REFERENCES transactions(id) ON DELETE CASCADE
        ,child_transaction_id  BIGINT NOT NULL
        ,PRIMARY KEY (transaction_id, child_transaction_id)
	  );
	`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create conflicting_children table - [%+v]", err)
	}

	// Check if we need to migrate the block_ids table in SQLite
	rows, err := db.Query(`
		SELECT COUNT(*)
		FROM pragma_table_info('block_ids')
		WHERE name IN ('block_height', 'subtree_idx')
	`)
	if err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not check block_ids columns - [%+v]", err)
	}

	var columnCount int

	if rows.Next() {
		if err := rows.Scan(&columnCount); err != nil {
			_ = db.Close()
			return errors.NewStorageError("could not scan column count - [%+v]", err)
		}
	}

	rows.Close()

	// Only perform migration if the new columns don't exist
	if columnCount < 2 {
		// For SQLite, we just recreate the tables with the correct constraints
		// SQLite doesn't support dropping foreign key constraints directly
		if _, err := db.Exec(`
			CREATE TABLE IF NOT EXISTS block_ids_new (
				transaction_id INTEGER NOT NULL REFERENCES transactions(id) ON DELETE CASCADE
				,block_id     INTEGER NOT NULL
				,block_height INTEGER NOT NULL
				,subtree_idx  INTEGER NOT NULL
				,PRIMARY KEY (transaction_id, block_id)
			);

			INSERT OR IGNORE INTO block_ids_new
			SELECT transaction_id, block_id, 0, 0
			FROM block_ids;

			DROP TABLE block_ids;

			ALTER TABLE block_ids_new RENAME TO block_ids;
		`); err != nil {
			_ = db.Close()
			return errors.NewStorageError("could not migrate block_ids table - [%+v]", err)
		}
	}

	// Check if we need to migrate the inputs table (check if ON DELETE CASCADE is missing)
	rows, err = db.Query(`
		SELECT sql FROM sqlite_master
		WHERE type='table' AND name='inputs'
		AND sql NOT LIKE '%ON DELETE CASCADE%'
	`)
	if err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not check inputs table - [%+v]", err)
	}

	needsInputsMigration := rows.Next()

	rows.Close()

	if needsInputsMigration {
		if _, err := db.Exec(`
			CREATE TABLE IF NOT EXISTS inputs_new (
				transaction_id               INTEGER NOT NULL REFERENCES transactions(id) ON DELETE CASCADE
				,idx                        INTEGER NOT NULL
				,previous_transaction_hash  BLOB NOT NULL
				,previous_tx_idx           INTEGER NOT NULL
				,previous_tx_satoshis      INTEGER NOT NULL
				,previous_tx_script        BLOB
				,unlocking_script          BLOB NOT NULL
				,sequence_number           INTEGER NOT NULL
				,PRIMARY KEY (transaction_id, idx)
			);

			INSERT OR IGNORE INTO inputs_new
			SELECT * FROM inputs;

			DROP TABLE inputs;

			ALTER TABLE inputs_new RENAME TO inputs;
		`); err != nil {
			_ = db.Close()
			return errors.NewStorageError("could not migrate inputs table - [%+v]", err)
		}
	}

	// Check if we need to migrate the outputs table (check if ON DELETE CASCADE is missing)
	rows, err = db.Query(`
		SELECT sql FROM sqlite_master
		WHERE type='table' AND name='outputs'
		AND sql NOT LIKE '%ON DELETE CASCADE%'
	`)
	if err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not check outputs table - [%+v]", err)
	}

	needsOutputsMigration := rows.Next()

	rows.Close()

	if needsOutputsMigration {
		if _, err := db.Exec(`
			CREATE TABLE IF NOT EXISTS outputs_new (
				transaction_id    INTEGER NOT NULL REFERENCES transactions(id) ON DELETE CASCADE
				,idx             INTEGER NOT NULL
				,satoshis        INTEGER NOT NULL
				,locking_script  BLOB NOT NULL
				,utxo_hash       BLOB NOT NULL
				,PRIMARY KEY (transaction_id, idx)
			);

			INSERT OR IGNORE INTO outputs_new
			SELECT * FROM outputs;

			DROP TABLE outputs;

			ALTER TABLE outputs_new RENAME TO outputs;
		`); err != nil {
			_ = db.Close()
			return errors.NewStorageError("could not migrate outputs table - [%+v]", err)
		}
	}

	// Check if we need to add the unmined_since column to transactions table
	rows, err = db.Query(`
		SELECT COUNT(*)
		FROM pragma_table_info('transactions')
		WHERE name = 'unmined_since'
	`)
	if err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not check transactions table for unmined_since column - [%+v]", err)
	}

	var unminedSinceColumnCount int

	if rows.Next() {
		if err := rows.Scan(&unminedSinceColumnCount); err != nil {
			_ = db.Close()
			return errors.NewStorageError("could not scan unmined_since column count - [%+v]", err)
		}
	}

	rows.Close()

	// Add unmined_since column if it doesn't exist
	if unminedSinceColumnCount == 0 {
		if _, err := db.Exec(`
			ALTER TABLE transactions ADD COLUMN unmined_since BIGINT;
		`); err != nil {
			_ = db.Close()
			return errors.NewStorageError("could not add unmined_since column to transactions table - [%+v]", err)
		}
	}

	// Check if we need to add the preserve_until column to transactions table
	rows, err = db.Query(`
		SELECT COUNT(*)
		FROM pragma_table_info('transactions')
		WHERE name = 'preserve_until'
	`)
	if err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not check transactions table for preserve_until column - [%+v]", err)
	}

	var preserveUntilColumnCount int

	if rows.Next() {
		if err := rows.Scan(&preserveUntilColumnCount); err != nil {
			_ = db.Close()
			return errors.NewStorageError("could not scan preserve_until column count - [%+v]", err)
		}
	}

	rows.Close()

	// Add preserve_until column if it doesn't exist
	if preserveUntilColumnCount == 0 {
		if _, err := db.Exec(`
			ALTER TABLE transactions ADD COLUMN preserve_until BIGINT;
		`); err != nil {
			_ = db.Close()
			return errors.NewStorageError("could not add preserve_until column to transactions table - [%+v]", err)
		}
	}

	// Add the nullable lane columns to a database created before them. No
	// default and no backfill: NULL reads as no lane position.
	if err := addSqliteLaneColumns(context.Background(), db); err != nil {
		_ = db.Close()
		return err
	}

	// Add the nullable spending_height column to an outputs table created before
	// it existed. No default and no backfill: NULL reads as a spend recorded
	// without a height.
	var spendingHeightColumns int
	if err := db.QueryRow(`SELECT count(*) FROM pragma_table_info('outputs') WHERE name = 'spending_height'`).Scan(&spendingHeightColumns); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not check outputs table for spending_height column - [%+v]", err)
	}

	if spendingHeightColumns == 0 {
		if _, err := db.Exec(`ALTER TABLE outputs ADD COLUMN spending_height INTEGER`); err != nil {
			_ = db.Close()
			return errors.NewStorageError("could not add spending_height column to outputs table - [%+v]", err)
		}
	}

	// The same for unspendable. NULL reads as an output the UTXO set keeps.
	var unspendableColumns int
	if err := db.QueryRow(`SELECT count(*) FROM pragma_table_info('outputs') WHERE name = 'unspendable'`).Scan(&unspendableColumns); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not check outputs table for unspendable column - [%+v]", err)
	}

	if unspendableColumns == 0 {
		if _, err := db.Exec(`ALTER TABLE outputs ADD COLUMN unspendable BOOLEAN`); err != nil {
			_ = db.Close()
			return errors.NewStorageError("could not add unspendable column to outputs table - [%+v]", err)
		}
	}

	if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS px_transactions_preserve_until ON transactions (preserve_until) WHERE preserve_until IS NOT NULL;`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create px_transactions_preserve_until index - [%+v]", err)
	}

	// The pruner's DELETE and its check for candidates left select by delete_at_height; without
	// this index each is a full scan of transactions. PostgreSQL has had it since the column.
	if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS ux_transactions_delete_at_height ON transactions (delete_at_height) WHERE delete_at_height IS NOT NULL;`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create ux_transactions_delete_at_height index - [%+v]", err)
	}

	// conflict_intents — conflict-resolution write-ahead log (#861). See the
	// postgres schema for the rationale; SQLite mirror with BLOB columns.
	if _, err := db.Exec(`
      CREATE TABLE IF NOT EXISTS conflict_intents (
         intent_id     BLOB PRIMARY KEY
        ,kind          TEXT NOT NULL
        ,block_height  BIGINT NOT NULL
        ,block_hash    BLOB NOT NULL
        ,tx_hashes     BLOB NOT NULL
        ,started_at    BIGINT NOT NULL
	  );
	`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create conflict_intents table - [%+v]", err)
	}

	var ownerColumns int
	if err := db.QueryRow(`SELECT count(*) FROM pragma_table_info('transactions') WHERE name = 'conflict_owner'`).Scan(&ownerColumns); err != nil {
		return err
	}
	if ownerColumns == 0 {
		if _, err := db.Exec(`ALTER TABLE transactions ADD COLUMN conflict_owner BLOB`); err != nil {
			return err
		}
	}
	var recoveryColumns int
	if err := db.QueryRow(`SELECT count(*) FROM pragma_table_info('conflict_intents') WHERE name = 'recovery'`).Scan(&recoveryColumns); err != nil {
		return err
	}
	if recoveryColumns == 0 {
		if _, err := db.Exec(`ALTER TABLE conflict_intents ADD COLUMN recovery BLOB`); err != nil {
			return errors.NewStorageError("could not add conflict recovery column", err)
		}
	}

	// Serves ConflictingTxHashes: block validation reads the conflicting set once
	// per block instead of one row per transaction of an already-validated subtree.
	if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS px_transactions_conflicting ON transactions (hash) WHERE conflicting = true;`); err != nil {
		_ = db.Close()
		return errors.NewStorageError("could not create px_transactions_conflicting index - [%+v]", err)
	}

	return nil
}

// QueryOldUnminedTransactions returns transaction hashes for unmined transactions older than the cutoff height.
// This method is used by the store-agnostic cleanup implementation.
func (s *Store) QueryOldUnminedTransactions(ctx context.Context, cutoffBlockHeight uint32) (_ []chainhash.Hash, err error) {
	defer wrapDriverFault(&err)

	// Query to find old unmined transactions (extracted from PreserveParentsOfOldUnminedTransactions)
	q := `
		SELECT hash
		FROM transactions
		WHERE unmined_since IS NOT NULL
		  AND unmined_since <= $1
		ORDER BY unmined_since
		LIMIT 1000
	`

	rows, err := s.db.QueryContext(ctx, q, cutoffBlockHeight)
	if err != nil {
		return nil, errors.NewStorageError("failed to query old unmined transactions", err)
	}
	defer rows.Close()

	var txHashes []chainhash.Hash

	for rows.Next() {
		var hashBytes []byte

		if err := rows.Scan(&hashBytes); err != nil {
			s.logger.Errorf("[QueryOldUnminedTransactions] Error scanning transaction row: %v", err)
			continue
		}

		txHash := chainhash.Hash{}
		copy(txHash[:], hashBytes)
		txHashes = append(txHashes, txHash)
	}

	if err := rows.Err(); err != nil {
		return nil, errors.NewStorageError("error iterating unmined transactions", err)
	}

	return txHashes, nil
}

// PreserveTransactions marks transactions to be preserved from deletion until a specific block height.
// This clears any existing DeleteAtHeight and sets PreserveUntil to the specified height.
// Used to protect parent transactions when cleaning up unmined transactions.
//
// PRUNE-ELIGIBILITY GATE: only transactions that already carry a delete_at_height stamp (eligible
// now) or are already being preserved (preserve_until set, so renewal still works) are preserved.
// A transaction with neither is not fully spent, so it is not at risk of pruning and there is
// nothing to protect — preserving it would be pointless work, and it is exactly the not-fully-spent
// input that the expiry path could otherwise turn into a bad deletion stamp. The setter-side check
// in ProcessExpiredPreservations remains the safety net for the case where a preserved (eligible)
// tx is later un-spent by a reorg.
//
// The gate assumes preservation re-runs each pruner cycle for still-needed parents: a parent that
// has no DAH when a cycle runs is skipped, but if it later becomes fully spent it gains a DAH via
// the normal setDAH path and a subsequent cycle re-admits and re-protects it — well within the
// retention window before the pruner would act.
//
// IDEMPOTENCY: This operation is safely re-runnable:
// - SQL UPDATE returns 0 rows affected (not an error) if records already deleted
// - Multiple preservation attempts with same preserveUntil are idempotent
// - Missing transactions are logged but don't cause failures
func (s *Store) PreserveTransactions(ctx context.Context, txIDs []chainhash.Hash, preserveUntilHeight uint32) (err error) {
	defer wrapDriverFault(&err)

	if len(txIDs) == 0 {
		return nil
	}

	totalAffected := int64(0)

	// Process in chunks to stay within SQLite's parameter limit
	for i := 0; i < len(txIDs); i += maxINClauseSize {
		end := i + maxINClauseSize
		if end > len(txIDs) {
			end = len(txIDs)
		}

		chunk := make([][]byte, end-i)
		for j, txID := range txIDs[i:end] {
			chunk[j] = txID[:]
		}

		// preserveUntilHeight is $1, hashes start at $2.
		// Only preserve prune-eligible txs: those that already carry a delete_at_height stamp
		// (eligible now), OR are already preserved (preserve_until set — they were eligible and
		// are being held; this lets a still-needed preservation be renewed/extended each cycle
		// even though the first preservation cleared the DAH). A tx with neither is not fully
		// spent, so it is not at risk of pruning and needs no protection — gating here avoids
		// pointless writes and keeps not-fully-spent inputs out of the preservation/expiry path.
		inClause, inArgs := buildINClause(chunk, 2)
		query := fmt.Sprintf(`
			UPDATE transactions
			SET preserve_until = $1, delete_at_height = NULL
			WHERE hash IN %s
			AND (delete_at_height IS NOT NULL OR preserve_until IS NOT NULL)
		`, inClause)
		args := append([]interface{}{preserveUntilHeight}, inArgs...)

		result, err := s.db.ExecContext(ctx, query, args...)
		if err != nil {
			return errors.NewStorageError("failed to preserve transactions", err)
		}

		rowsAffected, err := result.RowsAffected()
		if err != nil {
			s.logger.Warnf("[PreserveTransactions] Could not get rows affected: %v", err)
		} else {
			totalAffected += rowsAffected
		}
	}

	s.logger.Debugf("[PreserveTransactions] Successfully preserved %d out of %d transactions", totalAffected, len(txIDs))

	return nil
}

// ProcessExpiredPreservations handles transactions whose preservation period has expired.
// For each transaction with PreserveUntil <= currentHeight it clears PreserveUntil, and sets
// delete_at_height ONLY when the transaction is genuinely safe to drop.
//
// Upholding the invariant "delete_at_height set ⟹ safe to delete": preservation can be
// requested for ANY parent of an old unmined transaction, including parents that are not yet
// fully spent (e.g. a parent with one output spent by a now-resolved mempool child and another
// output still live). Stamping such a parent for deletion would let the pruner — which deletes
// purely on the delete_at_height stamp — remove a transaction that still has live UTXOs.
//
// The eligibility CASE mirrors setDAH's conditions (the canonical setter):
//   - conflicting transactions get a DAH (they do not need to be mined); and
//   - non-conflicting transactions get a DAH only when all outputs are spent AND the tx is in at
//     least one block AND it is on the longest chain (unmined_since IS NULL).
//
// The stamped height (currentHeight+retention) is computed from the pruner's currentHeight rather
// than setDAH's blockHeight.Load()+1, so it may differ by a block; this is immaterial against the
// retention window and avoids depending on the store's async block-height counter here.
//
// An ineligible transaction simply has its preserve_until cleared with delete_at_height left
// NULL; the store's normal DAH mechanism (setDAH on the next spend/mine) re-stamps it if and
// when it actually becomes eligible. This runs once per pruner cycle over only the small set of
// expiring preservations, so the correlated subqueries are off the hot delete path.
func (s *Store) ProcessExpiredPreservations(ctx context.Context, currentHeight uint32) (err error) {
	defer wrapDriverFault(&err)

	// Retention 0 disables pruning: no DAH is ever stamped (mirrors setDAH's early return), so
	// clearing preserve_until is all that remains to do here.
	retention := s.settings.GetUtxoStoreSpentDeleteRetention()
	if retention == 0 {
		query := `UPDATE transactions SET preserve_until = NULL WHERE preserve_until IS NOT NULL AND preserve_until <= $1`
		if _, err := s.db.ExecContext(ctx, query, currentHeight); err != nil {
			return errors.NewStorageError("failed to process expired preservations", err)
		}

		return nil
	}

	deleteAtHeight := currentHeight + retention

	// The conflicting branch writes $1 unconditionally rather than preserving an existing DAH the
	// way setDAH does (COALESCE). That is intentional and safe here, NOT a bug to "fix": every row
	// matched by the WHERE clause has preserve_until set, and a preserved row always has a NULL
	// delete_at_height — PreserveTransactions clears it at preserve time, and every DAH setter
	// (setDAH, the SetMined CASE, and SetConflicting) leaves it untouched while preserve_until is
	// set — so there is never an existing conflicting DAH to keep.
	query := `
		UPDATE transactions
		SET delete_at_height = CASE
			WHEN conflicting THEN %[1]s
			WHEN unmined_since IS NULL
			     AND EXISTS(SELECT 1 FROM block_ids b WHERE b.transaction_id = transactions.id)
			     AND NOT EXISTS(SELECT 1 FROM outputs o WHERE o.transaction_id = transactions.id AND o.spending_data IS NULL AND ` + s.inUTXOSetSQL() + `)
			THEN %[1]s
			ELSE NULL
		END,
		preserve_until = NULL
		WHERE preserve_until IS NOT NULL AND preserve_until <= $2
	`
	query = fmt.Sprintf(query, flooredDAHSQL("transactions.id", "$1", retention))

	result, err := s.db.ExecContext(ctx, query, deleteAtHeight, currentHeight)
	if err != nil {
		return errors.NewStorageError("failed to process expired preservations", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		s.logger.Warnf("[ProcessExpiredPreservations] Could not get rows affected: %v", err)
	} else {
		s.logger.Infof("[ProcessExpiredPreservations] Processed %d expired preservations at height %d", rowsAffected, currentHeight)
	}

	return nil
}

// RawDB returns the underlying *usql.DB connection. For test/debug use only.
func (s *Store) RawDB() *usql.DB {
	return s.db
}

// maxINClauseSize is the maximum number of hash placeholders in a single IN clause.
// SQLite's SQLITE_MAX_VARIABLE_NUMBER default is 999. We use 400 to leave
// headroom for additional parameters in the same query (e.g. block_id, height).
// maxPostgresParams is the safe upper bound for SQL bind parameters per statement.
// PostgreSQL supports 65535, but SQLite defaults to 999. Use the lower limit to cover both.
const maxPostgresParams = 999

const maxINClauseSize = 400

// postgresBatchDecorateChunkSize is used by BatchPreviousOutputsDecorate when
// the store is backed by Postgres. Postgres allows up to 65535 bind parameters
// per statement; each (hash, idx) pair uses 2 params, so 4000 pairs → 8000
// params, well under the limit. Larger chunks cut the number of round-trips by
// ~10× on a typical 1800-tx block, which is the dominant factor in per-block
// wall time during legacy sync. SQLite keeps maxINClauseSize (400) to stay
// under its 999-param default.
const postgresBatchDecorateChunkSize = 4000

// batchDecorateChunkSizeOverride is set by tests to force a smaller chunk size
// so the multi-chunk path is exercised without building 400+ fixtures. Zero
// means "use the engine-appropriate default". Never set in production.
var batchDecorateChunkSizeOverride int

// buildINClause generates a SQL IN clause placeholder string and corresponding args.
// startIdx is the 1-based parameter index for the first placeholder ($startIdx, $startIdx+1, ...).
// Returns the clause string like "($3,$4,$5)" and the args slice.
func buildINClause(hashes [][]byte, startIdx int) (string, []interface{}) {
	placeholders := make([]string, len(hashes))
	args := make([]interface{}, len(hashes))
	for i, h := range hashes {
		placeholders[i] = fmt.Sprintf("$%d", startIdx+i)
		args[i] = h
	}
	return "(" + strings.Join(placeholders, ",") + ")", args
}

// outpointPair represents a (transaction hash, output index) pair for a composite IN filter.
type outpointPair struct {
	hash []byte
	idx  uint32
}

// buildCompositeValuesPairs generates a VALUES list for (hash, idx) pairs
// intended to be used as a join source, e.g.
//
//	FROM (VALUES (...)) AS v(h, i) JOIN transactions t ON t.hash = v.h ...
//
// The Postgres variant annotates the FIRST row with `::bytea` / `::bigint`
// type casts so the planner can resolve VALUES column types early — without
// those, postgres defaults placeholder types to `text`, which forces runtime
// coercion at every join and blocks index use on transactions(hash). SQLite
// infers VALUES column types dynamically from the bound values and doesn't
// need (or support) the `::` cast syntax.
//
// startIdx is the 1-based parameter index for the first placeholder. Returns
// the `VALUES ...` clause (no surrounding parentheses — caller wraps it) and
// the args slice. For empty input, returns ("", nil).
//
// Why not `WHERE (t.hash, o.idx) IN ((h1,i1),...)`? Postgres plans that as
// `transaction_id = t.id`-only index scan on outputs_pkey with the idx
// predicate as a post-read filter, which reads every output of every matched
// parent. The VALUES-join form forces a per-pair composite-PK lookup
// (`transaction_id = t.id AND idx = v.i`), an ~90× cost reduction on 3-pair
// cases and a much larger reduction when parent txs have many outputs.
func buildCompositeValuesPairs(pairs []outpointPair, startIdx int, engine string) (string, []interface{}) {
	if len(pairs) == 0 {
		return "", nil
	}
	groups := make([]string, len(pairs))
	args := make([]interface{}, 0, len(pairs)*2)
	postgres := engine == string(util.Postgres)
	for i, p := range pairs {
		a := startIdx + (2 * i)
		b := a + 1
		if i == 0 && postgres {
			// Annotate types on the first row so postgres infers v.h as bytea
			// and v.i as bigint instead of text/unknown.
			groups[i] = fmt.Sprintf("($%d::bytea,$%d::bigint)", a, b)
		} else {
			groups[i] = fmt.Sprintf("($%d,$%d)", a, b)
		}
		args = append(args, p.hash, p.idx)
	}
	return "VALUES " + strings.Join(groups, ","), args
}

// buildMultiValueInsert generates a multi-row VALUES clause with positional parameters.
// baseSQL is the INSERT ... VALUES prefix (without the actual values).
// colsPerRow is the number of columns per row.
// numRows is the number of rows to insert.
// Returns the full SQL string and the starting parameter index for args population.
// Example: buildMultiValueInsert("INSERT INTO t (a,b) VALUES ", 2, 3, 1)
// -> "INSERT INTO t (a,b) VALUES ($1,$2),($3,$4),($5,$6)"
func buildMultiValueInsert(baseSQL string, colsPerRow, numRows, startIdx int) string {
	var sb strings.Builder
	sb.WriteString(baseSQL)
	paramIdx := startIdx
	for row := 0; row < numRows; row++ {
		if row > 0 {
			sb.WriteByte(',')
		}
		sb.WriteByte('(')
		for col := 0; col < colsPerRow; col++ {
			if col > 0 {
				sb.WriteByte(',')
			}
			sb.WriteString(fmt.Sprintf("$%d", paramIdx))
			paramIdx++
		}
		sb.WriteByte(')')
	}
	return sb.String()
}

// isLockError checks if the error is a database lock/deadlock error
func isLockError(err error) bool {
	if err == nil {
		return false
	}

	// PostgreSQL deadlock/lock errors (pgx driver)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == usql.PgErrSerializationFail || pgErr.Code == usql.PgErrDeadlockDetected || pgErr.Code == usql.PgErrLockNotAvailable
	}

	// PostgreSQL deadlock/lock errors (lib/pq fallback)
	if pqErr, ok := err.(*pq.Error); ok {
		return pqErr.Code == usql.PgErrSerializationFail || pqErr.Code == usql.PgErrDeadlockDetected || pqErr.Code == usql.PgErrLockNotAvailable
	}

	// SQLite busy/locked errors, extended codes included
	var sqliteErr *sqlite.Error
	if errors.As(err, &sqliteErr) {
		return usql.IsSQLiteLockCode(sqliteErr.Code())
	}

	// Check error message for common lock patterns. teranode's errors package
	// keeps only the message of a driver error it wraps, so an insert failure
	// wrapped by NewStorageError reaches here, not the typed arm above.
	// "database table is locked" is SQLITE_LOCKED's message, matched as in
	// isDeadlock.
	errStr := err.Error()
	return strings.Contains(errStr, "database is locked") ||
		strings.Contains(errStr, "database table is locked") ||
		strings.Contains(errStr, "deadlock") ||
		strings.Contains(errStr, "lock timeout")
}

// sendUnlockBatch processes a batch of SetLocked(false) calls via setUnlockedBulk,
// which chunks large batches into multiple UPDATE statements (maxINClauseSize=400).
func (s *Store) sendUnlockBatch(batch []*batchUnlockItem) {
	ctx := s.ctx

	if len(batch) == 1 {
		hashes := []chainhash.Hash{batch[0].hash}
		batch[0].done <- s.setUnlockedBulk(ctx, hashes)
		return
	}

	hashes := make([]chainhash.Hash, len(batch))
	for i, item := range batch {
		hashes[i] = item.hash
	}

	err := s.setUnlockedBulk(ctx, hashes)
	for _, item := range batch {
		item.done <- err
	}
}

// SpendsMadeBy returns the coins this transaction consumed, as records Unspend can restore.
//
// This store keeps transactions in extended form, meaning each input carries the amount and
// locking script of the output it spends, so the answer comes straight off the transaction
// through the shared helper. That helper is the same loop this store's SetConflicting runs, and
// the same one the conflict undo used to run inline, so the records are identical to what the
// undo built for itself before it started asking the store.
func (s *Store) SpendsMadeBy(ctx context.Context, txHash chainhash.Hash) (_ []*utxo.Spend, err error) {
	defer wrapDriverFault(&err)

	txMeta, err := s.Get(ctx, &txHash, fields.Tx)
	if err != nil {
		return nil, err
	}

	if txMeta == nil || txMeta.Tx == nil {
		return nil, errors.NewTxNotFoundError("[SpendsMadeBy][%s] no transaction", txHash.String())
	}

	return utxo.SpendsForTx(txMeta.Tx)
}

// TakeSpendLease reports false and writes nothing. The SQL store has no tentative state, so no spend needs a lease.
func (s *Store) TakeSpendLease(ctx context.Context, hash *chainhash.Hash, attempt []byte) ([]byte, bool, error) {
	return nil, false, nil
}

// ReleaseSpendLease does nothing. The SQL store has no tentative state, so no spend needs a lease.
func (s *Store) ReleaseSpendLease(ctx context.Context, hash *chainhash.Hash, attempt, lease []byte) error {
	return nil
}

// SpendLeasesLive reports false. The SQL store has no tentative state, so no spend needs a lease.
func (s *Store) SpendLeasesLive(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error) {
	return false, nil
}
