package pruner

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo/packedsql/pgtx"
	"github.com/bsv-blockchain/teranode/stores/utxo/pruner"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const deleteChunkSize = 10_000

// reapPageSize is how many conflicting records the reaper lists at once. A variable so a test can
// shorten it.
var reapPageSize = 1_000

type Service struct {
	logger           ulogger.Logger
	pool             *pgxpool.Pool
	safetyWindow     uint32
	defensiveEnabled bool
	reapConflicting  func(ctx context.Context, txHash chainhash.Hash, blockHeight, stableHorizon int64) (bool, error)
	observers        []pruner.Observer
	observersMu      sync.Mutex
}

type Options struct {
	Logger ulogger.Logger
	Pool   *pgxpool.Pool

	// ReapConflicting deletes one expired conflicting record and the spends its parents record for
	// it, in one transaction. It returns false when it keeps the record. Defensive mode uses it for
	// every conflicting record; without it they are deleted like the others.
	ReapConflicting func(ctx context.Context, txHash chainhash.Hash, blockHeight, stableHorizon int64) (bool, error)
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
		reapConflicting:  opts.ReapConflicting,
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

const clearUnminedDAHSQL = `UPDATE packed_txs SET delete_at_height = NULL
WHERE delete_at_height IS NOT NULL AND delete_at_height <= $1
AND unmined_since IS NOT NULL AND (flags & 4) = 0 AND preserve_until IS NULL`

// expiredFilter selects the records the pruner may delete at height $1.
const expiredFilter = `t.delete_at_height IS NOT NULL AND t.delete_at_height <= $1
AND (t.unmined_since IS NULL OR (t.flags & 4) <> 0)`

// DefensiveFilter selects the records the defensive pruner may delete at height $1: a row goes only
// once every spender recorded in its slots is itself mined at or below the stable horizon $2. It
// expects packed_txs aliased as t.
//
// Slots are addressed by vout, so the slot count must come from the physical length of the spends
// blob (page0_count counts only *spendable* outputs and is smaller whenever the transaction has an
// unspendable output). Overflow pages carry their own spend slots and are checked alongside page 0.
const DefensiveFilter = expiredFilter + `
AND NOT EXISTS (
  SELECT 1 FROM (
    SELECT substring(t.spends FROM g.slot * 40 + 1 FOR 32) AS spender
    FROM generate_series(0, octet_length(t.spends) / 40 - 1) AS g(slot)
    UNION ALL
    SELECT substring(pg.spends FROM gp.slot * 40 + 1 FOR 32) AS spender
    FROM packed_tx_pages pg
    CROSS JOIN LATERAL generate_series(0, octet_length(pg.spends) / 40 - 1) AS gp(slot)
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
               + get_byte(child.block_refs, b.i * 12 + 7) * 16777216) <= $2
        )
    )
)`

// filter returns what the service may delete itself, and the arguments. The victim select and the
// check under the row locks both use it. Conflicting records are left out when the reaper takes them.
func (s *Service) filter(blockHeight uint32) (string, []any) {
	if !s.defensiveEnabled {
		return expiredFilter, []any{int64(blockHeight)}
	}

	args := []any{int64(blockHeight), s.stableHorizon(blockHeight)}

	if s.reapsConflicting() {
		return `(t.flags & 4) = 0 AND ` + DefensiveFilter, args
	}

	return DefensiveFilter, args
}

func (s *Service) stableHorizon(blockHeight uint32) int64 {
	return int64(blockHeight) - int64(s.safetyWindow)
}

func (s *Service) reapsConflicting() bool {
	return s.defensiveEnabled && s.reapConflicting != nil
}

func (s *Service) deleteTombstoned(ctx context.Context, blockHeight uint32) (int64, error) {
	var total int64

	s.clearUnminedDeleteAtHeight(ctx, blockHeight)

	filter, args := s.filter(blockHeight)
	victimsSQL := `SELECT t.hash FROM packed_txs t WHERE ` + filter

	victimsSQL += fmt.Sprintf(` LIMIT $%d`, len(args)+1)

	for {
		if err := ctx.Err(); err != nil {
			return total, err
		}

		victims, err := selectHashes(ctx, s.pool, victimsSQL, append(slices.Clone(args), deleteChunkSize)...)
		if err != nil {
			return total, err
		}

		if len(victims) > 0 {
			deleted, err := s.deleteVictims(ctx, victims, filter, args)
			if err != nil {
				return total, err
			}

			total += deleted
		}

		if len(victims) < deleteChunkSize {
			break
		}
	}

	if !s.reapsConflicting() {
		return total, nil
	}

	reaped, err := s.reapExpiredConflicting(ctx, blockHeight)

	return total + reaped, err
}

// reapExpiredConflicting reaps the expired conflicting records, each in its own transaction. It
// lists them in pages, in hash order. A record that cannot be reaped is kept and tried again at the
// next block.
func (s *Service) reapExpiredConflicting(ctx context.Context, blockHeight uint32) (int64, error) {
	height, horizon := int64(blockHeight), s.stableHorizon(blockHeight)

	var (
		reaped int64
		last   = []byte{}
	)

	for {
		victims, err := selectHashes(ctx, s.pool,
			`SELECT t.hash FROM packed_txs t WHERE (t.flags & 4) <> 0 AND t.hash > $3::bytea AND `+DefensiveFilter+`
			 ORDER BY t.hash LIMIT $4`, height, horizon, last, reapPageSize)
		if err != nil {
			return reaped, err
		}

		for _, victim := range victims {
			if err = ctx.Err(); err != nil {
				return reaped, err
			}

			hash := chainhash.Hash(victim)

			ok, reapErr := s.reapConflicting(ctx, hash, height, horizon)
			if reapErr != nil {
				s.logger.Errorf("[packedsql pruner] keeping conflicting transaction %s: %v", hash, reapErr)
				continue
			}

			if ok {
				reaped++
			}
		}

		if len(victims) < reapPageSize {
			return reaped, nil
		}

		last = victims[len(victims)-1]
	}
}

// clearUnminedDeleteAtHeight drops a stale delete_at_height from unmined, non-conflicting, non-preserved
// rows (a reorg moves a fully spent tx off the main chain without touching its DAH). A failure is only
// logged: nothing is deleted on its account, because the victim queries skip unmined rows too.
func (s *Service) clearUnminedDeleteAtHeight(ctx context.Context, blockHeight uint32) {
	var cleared int64

	err := pgtx.Retry(ctx, func() error {
		ct, err := s.pool.Exec(ctx, clearUnminedDAHSQL, int64(blockHeight))
		cleared = ct.RowsAffected()

		return err
	})
	if err != nil {
		s.logger.Errorf("[packedsql pruner] failed to clear delete_at_height of unmined records: %v", err)
		return
	}

	if cleared > 0 {
		s.logger.Infof("[packedsql pruner] cleared delete_at_height of %d unmined records", cleared)
	}
}

type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

func selectHashes(ctx context.Context, q querier, query string, args ...any) ([][]byte, error) {
	rows, err := q.Query(ctx, query, args...)
	if err != nil {
		return nil, errors.NewStorageError("packedsql pruner: victim query failed", err)
	}

	defer rows.Close()

	var hashes [][]byte

	for rows.Next() {
		var h []byte
		if err = rows.Scan(&h); err != nil {
			return nil, errors.NewStorageError("packedsql pruner: victim scan failed", err)
		}

		hashes = append(hashes, h)
	}

	if err = rows.Err(); err != nil {
		return nil, errors.NewStorageError("packedsql pruner: victim rows failed", err)
	}

	return hashes, nil
}

// deleteVictims locks the victims and then selects them again with the same filter. The second
// statement reads what committed while the first one waited, so a row that an Unspend, SetConflicting
// or lock made ineligible after the victim select is kept, and so is one whose spender a reorg unmined.
func (s *Service) deleteVictims(ctx context.Context, victims [][]byte, filter string, args []any) (int64, error) {
	var deleted int64

	err := pgtx.Run(ctx, s.pool, "packedsql pruner delete", func(dbTx pgx.Tx) error {
		deleted = 0

		if _, err := dbTx.Exec(ctx,
			`SELECT 1 FROM packed_txs WHERE hash = ANY($1::bytea[]) ORDER BY hash FOR UPDATE`, victims); err != nil {
			return errors.NewStorageError("packedsql pruner: victim lock failed", err)
		}

		confirmed, err := selectHashes(ctx, dbTx,
			fmt.Sprintf(`SELECT t.hash FROM packed_txs t WHERE t.hash = ANY($%d::bytea[]) AND `, len(args)+1)+filter,
			append(slices.Clone(args), victims)...)
		if err != nil {
			return err
		}

		if len(confirmed) == 0 {
			return nil
		}

		for _, stmt := range []string{
			`DELETE FROM packed_tx_pages WHERE hash = ANY($1::bytea[])`,
			`DELETE FROM utxo_overrides WHERE hash = ANY($1::bytea[])`,
			`DELETE FROM conflicting_children WHERE hash = ANY($1::bytea[]) OR child_hash = ANY($1::bytea[])`,
		} {
			if _, err = dbTx.Exec(ctx, stmt, confirmed); err != nil {
				return errors.NewStorageError("packedsql pruner: side-table delete failed", err)
			}
		}

		ct, err := dbTx.Exec(ctx, `DELETE FROM packed_txs WHERE hash = ANY($1::bytea[])`, confirmed)
		if err != nil {
			return errors.NewStorageError("packedsql pruner: master delete failed", err)
		}

		deleted = ct.RowsAffected()

		return nil
	})
	if err != nil {
		return 0, err
	}

	return deleted, nil
}
