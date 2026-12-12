package pruner

import (
	"context"
	"sync"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo/pruner"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/jackc/pgx/v5/pgxpool"
)

const deleteChunkSize = 10_000

type Service struct {
	logger           ulogger.Logger
	pool             *pgxpool.Pool
	safetyWindow     uint32
	defensiveEnabled bool
	observers        []pruner.Observer
	observersMu      sync.Mutex
}

type Options struct {
	Logger ulogger.Logger
	Pool   *pgxpool.Pool
}

func NewService(tSettings *settings.Settings, opts Options) (*Service, error) {
	if opts.Logger == nil {
		return nil, errors.NewProcessingError("logger is required")
	}

	if tSettings == nil {
		return nil, errors.NewProcessingError("settings is required")
	}

	if opts.Pool == nil {
		return nil, errors.NewProcessingError("pool is required")
	}

	return &Service{
		logger:           opts.Logger,
		pool:             opts.Pool,
		safetyWindow:     tSettings.GlobalBlockHeightRetention,
		defensiveEnabled: tSettings.Pruner.UTXODefensiveEnabled,
	}, nil
}

func (s *Service) Start(ctx context.Context) {
}

func (s *Service) AddObserver(observer pruner.Observer) {
	s.observersMu.Lock()
	defer s.observersMu.Unlock()

	s.observers = append(s.observers, observer)
}

func (s *Service) Prune(ctx context.Context, height uint32, blockHashStr string) (int64, error) {
	startTime := time.Now()

	deleted, err := s.deleteTombstoned(ctx, height)
	if err != nil {
		s.logger.Errorf("[packedsql pruner][%s:%d] cleanup failed: %v", blockHashStr, height, err)
		return 0, err
	}

	if deleted > 0 {
		s.logger.Infof("[packedsql pruner][%s:%d] deleted %d transactions in %s", blockHashStr, height, deleted, time.Since(startTime))
	}

	s.observersMu.Lock()
	observers := make([]pruner.Observer, len(s.observers))
	copy(observers, s.observers)
	s.observersMu.Unlock()

	for _, o := range observers {
		o.OnPruneComplete(height, deleted)
	}

	return deleted, nil
}

const victimsSQL = `SELECT hash FROM packed_txs
WHERE delete_at_height IS NOT NULL AND delete_at_height <= $1
AND (unmined_since IS NULL OR (flags & 4) <> 0)
LIMIT $2`

const clearUnminedDAHSQL = `UPDATE packed_txs SET delete_at_height = NULL
WHERE delete_at_height IS NOT NULL AND delete_at_height <= $1
AND unmined_since IS NOT NULL AND (flags & 4) = 0 AND preserve_until IS NULL`

const lockVictimsSQL = `SELECT hash FROM packed_txs
WHERE hash = ANY($1::bytea[]) AND delete_at_height IS NOT NULL AND delete_at_height <= $2
AND (unmined_since IS NULL OR (flags & 4) <> 0)
ORDER BY hash FOR UPDATE`

// defensiveVictimsSQL only tombstones a row once every spender recorded in its slots is
// itself stably mined. Slots are addressed by vout, so the slot count must come from the
// physical length of the spends blob (page0_count counts only *spendable* outputs and is
// smaller whenever the transaction has an unspendable output). Overflow pages carry their
// own spend slots and are checked alongside page 0.
const defensiveVictimsSQL = `SELECT t.hash FROM packed_txs t
WHERE t.delete_at_height IS NOT NULL AND t.delete_at_height <= $1
AND (t.unmined_since IS NULL OR (t.flags & 4) <> 0)
AND NOT EXISTS (
  SELECT 1 FROM (
    SELECT substring(t.spends FROM g.slot * 36 + 1 FOR 32) AS spender
    FROM generate_series(0, octet_length(t.spends) / 36 - 1) AS g(slot)
    UNION ALL
    SELECT substring(pg.spends FROM gp.slot * 36 + 1 FOR 32) AS spender
    FROM packed_tx_pages pg
    CROSS JOIN LATERAL generate_series(0, octet_length(pg.spends) / 36 - 1) AS gp(slot)
    WHERE pg.hash = t.hash
  ) sp
  WHERE octet_length(sp.spender) = 32 AND sp.spender <> '\x0000000000000000000000000000000000000000000000000000000000000000'::bytea
    AND NOT EXISTS (
      SELECT 1 FROM packed_txs child
      WHERE child.hash = sp.spender
        AND child.unmined_since IS NULL
        AND EXISTS (
          SELECT 1 FROM generate_series(0, octet_length(child.block_refs) / 12 - 1) AS b(i)
          WHERE (get_byte(child.block_refs, b.i * 12 + 4)
               + get_byte(child.block_refs, b.i * 12 + 5) * 256
               + get_byte(child.block_refs, b.i * 12 + 6) * 65536
               + get_byte(child.block_refs, b.i * 12 + 7) * 16777216) <= $3
        )
    )
)
LIMIT $2`

func (s *Service) deleteTombstoned(ctx context.Context, blockHeight uint32) (int64, error) {
	var total int64

	s.clearUnminedDeleteAtHeight(ctx, blockHeight)

	for {
		if err := ctx.Err(); err != nil {
			return total, err
		}

		var (
			victims [][]byte
			err     error
		)

		if s.defensiveEnabled {
			stableHorizon := int64(blockHeight) - int64(s.safetyWindow)
			victims, err = s.selectVictims(ctx, defensiveVictimsSQL, int64(blockHeight), stableHorizon)
		} else {
			victims, err = s.selectVictims(ctx, victimsSQL, int64(blockHeight), 0)
		}

		if err != nil {
			return total, err
		}

		if len(victims) == 0 {
			return total, nil
		}

		deleted, err := s.deleteVictims(ctx, victims, int64(blockHeight))
		if err != nil {
			return total, err
		}

		total += deleted

		if len(victims) < deleteChunkSize {
			return total, nil
		}
	}
}

// clearUnminedDeleteAtHeight drops a stale delete_at_height from unmined, non-conflicting, non-preserved
// rows (a reorg moves a fully spent tx off the main chain without touching its DAH). A failure is only
// logged: nothing is deleted on its account, because the victim queries skip unmined rows too.
func (s *Service) clearUnminedDeleteAtHeight(ctx context.Context, blockHeight uint32) {
	ct, err := s.pool.Exec(ctx, clearUnminedDAHSQL, int64(blockHeight))
	if err != nil {
		s.logger.Errorf("[packedsql pruner] failed to clear delete_at_height of unmined records: %v", err)
		return
	}

	if ct.RowsAffected() > 0 {
		s.logger.Infof("[packedsql pruner] cleared delete_at_height of %d unmined records", ct.RowsAffected())
	}
}

func (s *Service) selectVictims(ctx context.Context, query string, height, extra int64) ([][]byte, error) {
	args := []any{height, deleteChunkSize}
	if query == defensiveVictimsSQL {
		args = append(args, extra)
	}

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, errors.NewStorageError("packedsql pruner: victim query failed", err)
	}

	defer rows.Close()

	var victims [][]byte

	for rows.Next() {
		var h []byte
		if err = rows.Scan(&h); err != nil {
			return nil, errors.NewStorageError("packedsql pruner: victim scan failed", err)
		}

		victims = append(victims, h)
	}

	return victims, rows.Err()
}

// deleteVictims re-checks eligibility under a row lock in the delete transaction, so a concurrent
// Unspend, SetConflicting or lock that cleared delete_at_height after the victim select keeps its
// row and pages.
func (s *Service) deleteVictims(ctx context.Context, victims [][]byte, height int64) (int64, error) {
	dbTx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, errors.NewStorageError("packedsql pruner: failed to begin delete transaction", err)
	}

	defer func() { _ = dbTx.Rollback(ctx) }()

	rows, err := dbTx.Query(ctx, lockVictimsSQL, victims, height)
	if err != nil {
		return 0, errors.NewStorageError("packedsql pruner: victim lock failed", err)
	}

	var confirmed [][]byte

	for rows.Next() {
		var h []byte
		if err = rows.Scan(&h); err != nil {
			rows.Close()
			return 0, errors.NewStorageError("packedsql pruner: victim lock scan failed", err)
		}

		confirmed = append(confirmed, h)
	}

	rows.Close()

	if err = rows.Err(); err != nil {
		return 0, errors.NewStorageError("packedsql pruner: victim lock rows failed", err)
	}

	if len(confirmed) == 0 {
		return 0, nil
	}

	for _, stmt := range []string{
		`DELETE FROM packed_tx_pages WHERE hash = ANY($1::bytea[])`,
		`DELETE FROM utxo_overrides WHERE hash = ANY($1::bytea[])`,
		`DELETE FROM conflicting_children WHERE hash = ANY($1::bytea[]) OR child_hash = ANY($1::bytea[])`,
	} {
		if _, err = dbTx.Exec(ctx, stmt, confirmed); err != nil {
			return 0, errors.NewStorageError("packedsql pruner: side-table delete failed", err)
		}
	}

	ct, err := dbTx.Exec(ctx, `DELETE FROM packed_txs WHERE hash = ANY($1::bytea[])`, confirmed)
	if err != nil {
		return 0, errors.NewStorageError("packedsql pruner: master delete failed", err)
	}

	if err = dbTx.Commit(ctx); err != nil {
		return 0, errors.NewStorageError("packedsql pruner: failed to commit delete transaction", err)
	}

	return ct.RowsAffected(), nil
}
