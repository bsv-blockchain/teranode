package pruner

import (
	"context"
	"fmt"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo/pruner"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/usql"
)

// Ensure Store implements the Pruner Service interface
var _ pruner.Service = (*Service)(nil)

// Service implements the utxo.CleanupService interface for SQL-based UTXO stores
type Service struct {
	safetyWindow     uint32 // Block height retention for child stability verification
	defensiveEnabled bool   // Enable defensive checks before deleting UTXO transactions
	logger           ulogger.Logger
	settings         *settings.Settings
	db               *usql.DB
	ctx              context.Context
	reapConflicting  func(ctx context.Context, txHash chainhash.Hash, blockHeight, safetyWindow uint32) (bool, error)
}

// Options contains configuration options for the cleanup service
type Options struct {
	// Logger is the logger to use
	Logger ulogger.Logger

	// DB is the SQL database connection
	DB *usql.DB

	// Ctx is the context to use to signal shutdown
	Ctx context.Context

	// SafetyWindow is the number of blocks a child must be stable before parent deletion
	// If not specified, defaults to global_blockHeightRetention (288 blocks)
	SafetyWindow uint32

	// ReapConflicting deletes one expired conflicting record and the references its parents hold
	// to it in one transaction. It returns false when the record is no longer eligible or when a
	// conflict intent is pending, and the pruner then keeps the record for a later block.
	ReapConflicting func(ctx context.Context, txHash chainhash.Hash, blockHeight, safetyWindow uint32) (bool, error)
}

// NewService creates a new cleanup service for the SQL store
func NewService(tSettings *settings.Settings, opts Options) (*Service, error) {
	if opts.Logger == nil {
		return nil, errors.NewProcessingError("logger is required")
	}

	if tSettings == nil {
		return nil, errors.NewProcessingError("settings is required")
	}

	if opts.DB == nil {
		return nil, errors.NewProcessingError("db is required")
	}

	safetyWindow := opts.SafetyWindow
	if safetyWindow == 0 {
		// Default to global retention setting (288 blocks)
		safetyWindow = tSettings.GlobalBlockHeightRetention
	}

	service := &Service{
		safetyWindow:     safetyWindow,
		defensiveEnabled: tSettings.Pruner.UTXODefensiveEnabled,
		logger:           opts.Logger,
		settings:         tSettings,
		db:               opts.DB,
		ctx:              opts.Ctx,
		reapConflicting:  opts.ReapConflicting,
	}

	return service, nil
}

// Start starts the cleanup service
func (s *Service) Start(ctx context.Context) {
	s.logger.Infof("[SQLCleanupService] service ready")
}

// AddObserver adds an observer to be notified when pruning completes.
// This is a no-op for the SQL pruner service as it doesn't support observers yet.
func (s *Service) AddObserver(observer pruner.Observer) {
	// No-op: SQL pruner doesn't support observers yet
}

// Prune removes transactions marked for deletion at or before the specified height.
// Returns the number of records processed and any error encountered. Each chunk commits on its
// own, so on an error the count is what the committed chunks deleted.
// This method is synchronous and blocks until pruning completes or context is cancelled.
func (s *Service) Prune(ctx context.Context, blockHeight uint32, blockHashStr string) (int64, error) {
	if blockHeight == 0 {
		return 0, errors.NewProcessingError("Cannot prune at block height 0")
	}

	startTime := time.Now()

	// Log start of cleanup
	s.logger.Infof("[pruner][%s:%d] phase 2: starting cleanup scan (delete_at_height <= %d)",
		blockHashStr, blockHeight, blockHeight)

	// Execute the cleanup
	deletedCount, err := s.deleteTombstoned(ctx, blockHeight)
	if err != nil {
		s.logger.Errorf("[pruner][%s:%d] phase 2: cleanup failed after deleting %s records: %v",
			blockHashStr, blockHeight, util.FormatComma(deletedCount), err)
		return deletedCount, err
	}

	// Calculate throughput
	elapsed := time.Since(startTime)
	tps := float64(deletedCount) / elapsed.Seconds()

	// Format TPS for readability
	var tpsStr string
	if tps >= 1_000_000 {
		tpsStr = fmt.Sprintf("%.1fM records/sec", tps/1_000_000)
	} else if tps >= 1_000 {
		tpsStr = fmt.Sprintf("%.1fK records/sec", tps/1_000)
	} else {
		tpsStr = fmt.Sprintf("%.2f records/sec", tps)
	}

	s.logger.Infof("[pruner][%s:%d] phase 2: completed cleanup in %v: deleted %s records (%s)",
		blockHashStr, blockHeight, elapsed, util.FormatComma(deletedCount), tpsStr)

	return deletedCount, nil
}

// DefensiveDeleteFilter selects the records the defensive pruner may delete. It takes the block height as
// $1 and the safety window as $2 and expects the transactions table aliased as t.
const DefensiveDeleteFilter = `t.delete_at_height IS NOT NULL
				  AND t.delete_at_height <= $1
				  AND (t.unmined_since IS NULL OR t.conflicting)
				  AND NOT EXISTS (
				    -- Find ANY unstable child - if found, parent cannot be deleted
				    -- This ensures ALL children must be stable before parent deletion
				    SELECT 1
				    FROM outputs o
				    WHERE o.transaction_id = t.id
				      AND o.spending_data IS NOT NULL
				      AND (
				        -- Extract child TX hash from spending_data (first 32 bytes)
				        -- Check if this child is NOT stable
				        NOT EXISTS (
				          SELECT 1
				          FROM transactions child
				          INNER JOIN block_ids child_blocks ON child.id = child_blocks.transaction_id
				          WHERE child.hash = substr(o.spending_data, 1, 32)
				            AND child.unmined_since IS NULL  -- Child must be mined
				            AND child_blocks.block_height <= ($1 - $2)  -- Child must be stable
				        )
				      )
				  )`

// deleteTombstoned removes transactions that have passed their expiration time.
// Only deletes parent transactions if their last spending child is mined and stable.
// Records that are currently unmined (unmined_since set) are skipped unless they are conflicting,
// even if they still carry a delete_at_height: MarkTransactionsOnLongestChain(false) does not clear
// it. This is defence in depth: the check and the delete are one statement, but a record that becomes
// unmined concurrently with the delete is not covered. A skipped record has its delete_at_height
// cleared (unless preserve_until is set), matching the store invariant that an unmined transaction has
// no DAH, so it no longer matches the DAH index in later cycles.
func (s *Service) deleteTombstoned(ctx context.Context, blockHeight uint32) (int64, error) {
	// Use configured safety window from settings
	safetyWindow := s.safetyWindow

	s.clearUnminedDeleteAtHeight(ctx, blockHeight)

	chunkSize := deleteChunkSize(s.settings)

	// Defensive child verification is conditional on the UTXODefensiveEnabled setting
	// When disabled, parents are deleted without verifying children are stable
	if !s.defensiveEnabled {
		deleteQuery, remainingQuery := DeleteStatements(false, false)

		return s.deleteInChunks(ctx, chunkSize, deleteQuery, remainingQuery, blockHeight)
	}

	// Defensive mode enabled - verify ALL spending children are stable before deletion.
	// This prevents orphaning any child transaction. Conflicting records are left to the reaper.
	deleteQuery, remainingQuery := DeleteStatements(true, s.reapConflicting != nil)

	count, err := s.deleteInChunks(ctx, chunkSize, deleteQuery, remainingQuery, blockHeight, safetyWindow)
	if err != nil {
		return count, err
	}

	reaped, reapErr := s.reapExpiredConflicting(ctx, blockHeight, safetyWindow)
	if reapErr != nil {
		return count, reapErr
	}

	return count + reaped, nil
}

// defaultDeleteChunkSize is the chunk deleteTombstoned uses when pruner_utxoChunkSize is below 1.
const defaultDeleteChunkSize = 1000

// deleteChunkSize is how many transactions one DELETE statement of the pruner removes:
// pruner_utxoChunkSize, defaulted below 1. Each row also removes its inputs, outputs and
// block_ids by cascade.
func deleteChunkSize(tSettings *settings.Settings) int {
	if n := tSettings.Pruner.UTXOChunkSize; n >= 1 {
		return n
	}

	return defaultDeleteChunkSize
}

// DeleteFilter selects the records the pruner may delete when defensive mode is off. It takes the
// block height as $1 and expects the transactions table aliased as t.
const DeleteFilter = `t.delete_at_height IS NOT NULL
				  AND t.delete_at_height <= $1
				  AND (t.unmined_since IS NULL OR t.conflicting)`

// DeleteStatements returns the pruner's chunk DELETE and its check for candidates left, with
// defensive mode on or off. Both take the block height as $1 and, in defensive mode, the safety
// window as $2; the DELETE takes the chunk size after them. excludeConflicting leaves conflicting
// records out of both, for the reaper.
//
// The DELETE repeats the DAH conditions outside the chunk, so a selected row whose DAH is cleared
// while the statement waits for its lock is rechecked against its latest version and kept. That
// makes a short chunk no proof that the backlog is done; the check runs the same candidate filter.
func DeleteStatements(defensive, excludeConflicting bool) (deleteQuery, remainingQuery string) {
	filter, nArgs := DeleteFilter, 1
	if defensive {
		filter, nArgs = DefensiveDeleteFilter, 2
	}

	candidates := `SELECT t.id FROM transactions t WHERE ` + filter
	if excludeConflicting {
		candidates += ` AND NOT t.conflicting`
	}

	deleteQuery = fmt.Sprintf(`
		DELETE FROM transactions
		WHERE id IN (%s LIMIT $%d)
		  AND delete_at_height IS NOT NULL
		  AND delete_at_height <= $1
		  AND (unmined_since IS NULL OR conflicting)
	`, candidates, nArgs+1)

	return deleteQuery, `SELECT EXISTS (` + candidates + `)`
}

// deleteInChunks runs deleteQuery, chunkSize rows per statement, until a short chunk is followed
// by a remainingQuery that finds no candidate left. Both statements come from DeleteStatements
// and take args as $1 onwards. Each statement commits on its own, so a large backlog is never one
// unbounded statement holding every row lock and every cascaded delete until it commits. The
// count is what the statements deleted before any error.
func (s *Service) deleteInChunks(ctx context.Context, chunkSize int, deleteQuery, remainingQuery string, args ...interface{}) (int64, error) {
	deleteArgs := append(append(make([]interface{}, 0, len(args)+1), args...), chunkSize)

	var total int64

	for {
		if err := ctx.Err(); err != nil {
			return total, errors.NewStorageError("pruning cancelled after deleting %d transactions", total, err)
		}

		result, err := s.db.ExecContext(ctx, deleteQuery, deleteArgs...)
		if err != nil {
			return total, errors.NewStorageError("failed to delete transactions", err)
		}

		count, err := result.RowsAffected()
		if err != nil {
			return total, errors.NewStorageError("failed to get rows affected", err)
		}

		total += count

		if count == int64(chunkSize) {
			continue
		}

		var remaining bool
		if err = s.db.QueryRowContext(ctx, remainingQuery, args...).Scan(&remaining); err != nil {
			return total, errors.NewStorageError("failed to check for transactions left to delete", err)
		}

		if !remaining {
			return total, nil
		}
	}
}

// clearUnminedDeleteAtHeight clears delete_at_height on unmined, non-conflicting, non-preserved records
// that are due for deletion, so the delete below skips them and later cycles no longer match them.
// A failure is only logged: nothing is deleted on its account and the rows are retried next cycle.
func (s *Service) clearUnminedDeleteAtHeight(ctx context.Context, blockHeight uint32) {
	result, err := s.db.ExecContext(ctx, `
		UPDATE transactions
		SET delete_at_height = NULL
		WHERE delete_at_height IS NOT NULL
		  AND delete_at_height <= $1
		  AND unmined_since IS NOT NULL
		  AND NOT conflicting
		  AND preserve_until IS NULL
	`, blockHeight)
	if err != nil {
		s.logger.Errorf("[pruner] failed to clear delete_at_height of unmined records: %v", err)
		return
	}

	if count, err := result.RowsAffected(); err == nil && count > 0 {
		s.logger.Infof("[pruner] cleared delete_at_height of %d unmined records", count)
	}
}

// reapExpiredConflicting reaps every expired conflicting record the defensive delete skipped. Each
// record is reaped in its own transaction by the store, which keeps a record that was promoted or that
// has a conflict intent pending. A record that cannot be reaped is kept and retried next block.
func (s *Service) reapExpiredConflicting(ctx context.Context, blockHeight, safetyWindow uint32) (int64, error) {
	if s.reapConflicting == nil {
		return 0, nil
	}

	rows, err := s.db.QueryContext(ctx, `
		SELECT t.hash FROM transactions t
		WHERE `+DefensiveDeleteFilter+`
		  AND t.conflicting
	`, blockHeight, safetyWindow)
	if err != nil {
		return 0, errors.NewStorageError("failed to list expired conflicting transactions", err)
	}

	defer rows.Close()

	var hashes []chainhash.Hash

	for rows.Next() {
		var raw []byte
		if err = rows.Scan(&raw); err != nil {
			return 0, errors.NewStorageError("failed to scan expired conflicting transaction", err)
		}

		hash, hashErr := chainhash.NewHash(raw)
		if hashErr != nil {
			continue
		}

		hashes = append(hashes, *hash)
	}

	if err = rows.Err(); err != nil {
		return 0, errors.NewStorageError("failed to read expired conflicting transactions", err)
	}

	if err = rows.Close(); err != nil {
		return 0, errors.NewStorageError("failed to close expired conflicting transactions", err)
	}

	var reaped int64

	for i := range hashes {
		ok, reapErr := s.reapConflicting(ctx, hashes[i], blockHeight, safetyWindow)
		if reapErr != nil {
			s.logger.Errorf("[pruner] keeping conflicting transaction %s: %v", hashes[i].String(), reapErr)

			continue
		}

		if ok {
			reaped++
		}
	}

	return reaped, nil
}
