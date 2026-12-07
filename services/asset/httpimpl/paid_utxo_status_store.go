package httpimpl

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	statusReceiptRetention = 24 * time.Hour
	statusReceiptPoolSize  = 8
	statusReceiptLockRetry = 25 * time.Millisecond
)

var errStatusReceiptBusy = errors.New("payment is being redeemed")

// Sharing this table across payee replicas gives one redemption per payment.
// Keep the transaction ID longer than the maximum lifetime of a valid quote.
type postgresStatusReceipts struct {
	pool   *pgxpool.Pool
	cancel context.CancelFunc
	done   chan struct{}
}

func openStatusReceipts(ctx context.Context, dsn string) (*postgresStatusReceipts, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("invalid UTXO status receipts DSN")
	}
	// The pool is dedicated to paid lookups. Allow an operator to set a
	// lower ceiling in the DSN to fit the total budget across replicas.
	cfg.MaxConns = min(cfg.MaxConns, statusReceiptPoolSize)
	if cfg.MinConns > cfg.MaxConns || cfg.MinIdleConns > cfg.MaxConns {
		return nil, errors.New("UTXO status receipt pool minimum exceeds its maximum")
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, errors.New("unable to open UTXO status receipt pool")
	}
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		// IF NOT EXISTS alone can race in PostgreSQL's catalogs during two
		// replicas' initial startup. Serialize only this small schema operation.
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended('teranode_paid_utxo_status.schema',0))"); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS teranode_paid_utxo_status (
			txid text PRIMARY KEY, request_hash text NOT NULL, observed_at timestamptz, response bytea
		)`); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `CREATE INDEX IF NOT EXISTS teranode_paid_utxo_status_fresh
			ON teranode_paid_utxo_status(observed_at) WHERE response IS NOT NULL`); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `CREATE INDEX IF NOT EXISTS teranode_paid_utxo_status_retention
			ON teranode_paid_utxo_status(observed_at)`)
		return err
	})

	if err != nil {
		pool.Close()
		return nil, errors.New("unable to initialize UTXO status receipts")
	}
	// The sweeper also prunes the final responses after traffic stops.
	sweepCtx, cancel := context.WithCancel(context.Background())
	s := &postgresStatusReceipts{pool: pool, cancel: cancel, done: make(chan struct{})}
	go s.prune(sweepCtx)
	return s, nil
}

func (s *postgresStatusReceipts) Close() { s.cancel(); <-s.done; s.pool.Close() }

func (s *postgresStatusReceipts) prune(ctx context.Context) {
	defer close(s.done)
	ticker := time.NewTicker(paidStatusFreshness)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		s.sweep(ctx)
	}
}

func (s *postgresStatusReceipts) sweep(parent context.Context) {
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()
	for ctx.Err() == nil {
		cleared, removed, err := s.pruneBatch(ctx)
		if err != nil || max(cleared, removed) < 128 {
			return
		}
	}
}

func (s *postgresStatusReceipts) Redeem(ctx context.Context, txid, key string, run func() (paidStatusResponse, error)) (paidStatusResponse, error) {
	for {
		result, err := s.redeemOnce(ctx, txid, key, run)
		if !errors.Is(err, errStatusReceiptBusy) {
			return result, err
		}
		// A duplicate waits outside the transaction and pool. It can recover
		// the same receipt after the replica processing it commits.
		timer := time.NewTimer(statusReceiptLockRetry)
		select {
		case <-ctx.Done():
			timer.Stop()
			return paidStatusResponse{}, ctx.Err()
		case <-timer.C:
		}
	}
}

func (s *postgresStatusReceipts) redeemOnce(ctx context.Context, txid, key string, run func() (paidStatusResponse, error)) (paidStatusResponse, error) {
	var result paidStatusResponse
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var locked bool
		if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))`, txid).Scan(&locked); err != nil {
			return err
		}
		if !locked {
			return errStatusReceiptBusy
		}

		var bound string
		var observed time.Time
		err := tx.QueryRow(ctx, `SELECT request_hash, observed_at, response FROM teranode_paid_utxo_status WHERE txid=$1`, txid).
			Scan(&bound, &observed, &result.Body)
		if err == nil {
			if key != bound {
				return errPaymentReused
			}
			if len(result.Body) == 0 || time.Since(observed) >= paidStatusFreshness {
				return errStatusExpired
			}
			result.CreatedAt = observed
			result.Status = 200
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}

		// Keep one connection and the transaction-scoped lock across wallet
		// acceptance. A lease could expire while the wallet is still
		// committing, allowing a second replica to internalize the payment.
		result, err = run()
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO teranode_paid_utxo_status(txid,request_hash,observed_at,response)
			VALUES ($1,$2,$3,$4)`, txid, key, result.CreatedAt, result.Body)
		return err
	})
	return result, err
}

func (s *postgresStatusReceipts) pruneBatch(ctx context.Context) (int64, int64, error) {
	now := time.Now().UTC()
	removed, err := s.pool.Exec(ctx, `DELETE FROM teranode_paid_utxo_status WHERE txid IN
		(SELECT txid FROM teranode_paid_utxo_status WHERE observed_at <= $1
		 ORDER BY observed_at LIMIT 128 FOR UPDATE SKIP LOCKED)`, now.Add(-statusReceiptRetention))
	if err != nil {
		return 0, 0, err
	}
	cleared, err := s.pool.Exec(ctx, `UPDATE teranode_paid_utxo_status SET response=NULL WHERE txid IN
		(SELECT txid FROM teranode_paid_utxo_status WHERE response IS NOT NULL AND observed_at <= $1
		 ORDER BY observed_at LIMIT 128 FOR UPDATE SKIP LOCKED)`, now.Add(-paidStatusFreshness))
	return cleared.RowsAffected(), removed.RowsAffected(), err
}
