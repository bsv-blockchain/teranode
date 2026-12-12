package httpimpl

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	statusReceiptRetention = 24 * time.Hour
	statusReceiptPoolSize  = 8
	statusReceiptLockRetry = 25 * time.Millisecond
)

// Sharing this table across payee replicas gives one redemption per payment.
// Keep the transaction ID longer than the maximum lifetime of a valid quote.
type postgresStatusReceipts struct {
	pool        *pgxpool.Pool
	redemptions chan struct{}
	payers      sync.Map // authenticated identity -> in-flight redemption, bounded by pool size
	logger      ulogger.Logger
	cancel      context.CancelFunc
	done        chan struct{}
}

func statusReceiptPoolConfig(dsn string) (*pgxpool.Config, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, errors.NewConfigurationError("invalid UTXO status receipts DSN")
	}
	// The pool is dedicated to paid lookups. Allow an operator to set a
	// lower ceiling in the DSN to fit the total budget across replicas.
	cfg.MaxConns = min(cfg.MaxConns, statusReceiptPoolSize)
	if cfg.MaxConns < 2 {
		return nil, errors.NewConfigurationError("UTXO status receipt pool needs at least two connections")
	}
	if cfg.MinConns > cfg.MaxConns || cfg.MinIdleConns > cfg.MaxConns {
		return nil, errors.NewConfigurationError("UTXO status receipt pool minimum exceeds its maximum")
	}
	return cfg, nil
}

func openStatusReceipts(ctx context.Context, cfg *pgxpool.Config, logger ulogger.Logger) (*postgresStatusReceipts, error) {
	pool, err := pgxpool.NewWithConfig(ctx, cfg.Copy())
	if err != nil {
		return nil, errors.NewServiceUnavailableError("unable to open UTXO status receipt pool")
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
		return nil, errors.NewServiceUnavailableError("unable to initialize UTXO status receipts")
	}
	// The sweeper also prunes the final responses after traffic stops.
	sweepCtx, cancel := context.WithCancel(context.Background())
	s := &postgresStatusReceipts{
		pool: pool, redemptions: make(chan struct{}, cfg.MaxConns-1), logger: logger,
		cancel: cancel, done: make(chan struct{}),
	}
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
	for {
		cleared, removed, err := s.pruneBatch(ctx)
		if err != nil {
			if parent.Err() == nil {
				var pgErr *pgconn.PgError
				switch {
				case errors.As(err, &pgErr):
					s.logger.Warnf("Paid UTXO status receipt sweep failed (PostgreSQL SQLSTATE %s)", pgErr.Code)
				case ctx.Err() != nil:
					s.logger.Warnf("Paid UTXO status receipt sweep timed out")
				default:
					s.logger.Warnf("Paid UTXO status receipt sweep failed (%T)", err)
				}
			}
			return
		}
		if max(cleared, removed) < 128 {
			return
		}
	}
}

func (s *postgresStatusReceipts) Redeem(ctx context.Context, payer, txid, key string, run func(alreadyPaid bool) (paidStatusResponse, error)) (paidStatusResponse, error) {
	for delay := statusReceiptLockRetry; ; delay = min(2*delay, time.Second) {
		result, err := s.redeemOnce(ctx, payer, txid, key, run)
		if !errors.Is(err, errStatusReceiptBusy) {
			var rejected *unfulfilledPayment
			if err != nil && ctx.Err() == nil && !errors.Is(err, errStatusReceiptFull) &&
				!errors.Is(err, errPaymentReused) && !errors.Is(err, errStatusExpired) &&
				!errors.As(err, &rejected) {
				s.logger.Warnf("Paid UTXO status redemption unavailable (%T)", err)
			}
			return result, err
		}
		// A duplicate waits outside the transaction and pool. It can recover
		// the same receipt after the replica processing it commits.
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return paidStatusResponse{}, ctx.Err()
		case <-timer.C:
		}
	}
}

func (s *postgresStatusReceipts) redeemOnce(ctx context.Context, payer, txid, key string, run func(alreadyPaid bool) (paidStatusResponse, error)) (paidStatusResponse, error) {
	var result paidStatusResponse
	admitted, ownsPayer := false, false
	defer func() {
		if admitted {
			<-s.redemptions
		}
		if ownsPayer {
			s.payers.Delete(payer)
		}
	}()
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return result, err
	}
	defer conn.Release()
	// Only transaction finalization may outlive a disconnect. The admission
	// checks, wallet operation and lookup all retain the caller's context.
	finalize, cancel := context.WithTimeout(context.WithoutCancel(ctx), 35*time.Second)
	defer cancel()
	var lookupErr error
	err = pgx.BeginFunc(finalize, conn, func(tx pgx.Tx) error {
		var locked bool
		if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))`, txid).Scan(&locked); err != nil {
			return err
		}
		if !locked {
			return errStatusReceiptBusy
		}

		var bound string
		var fresh, pending bool
		err := tx.QueryRow(ctx, `SELECT request_hash, observed_at, response, COALESCE(octet_length(response)=0,false),
			observed_at > statement_timestamp() - $2::bigint * interval '1 second'
			FROM teranode_paid_utxo_status WHERE txid=$1`, txid, int64(paidStatusFreshness/time.Second)).
			Scan(&bound, &result.CreatedAt, &result.Body, &pending, &fresh)
		if err == nil {
			if key != bound {
				return errPaymentReused
			}
			if !fresh || result.Body == nil && !pending {
				return errStatusExpired
			}
			if !pending {
				result.Status = http.StatusOK
				return nil
			}
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}

		// A payer can have many sessions and transaction IDs. Only one new
		// payment per authenticated identity may occupy a slot on this replica.
		// Reads of an existing receipt above never consume this allowance.
		if _, busy := s.payers.LoadOrStore(payer, struct{}{}); busy {
			return errStatusReceiptFull
		}
		ownsPayer = true

		// Keep one connection and the transaction-scoped lock across wallet
		// acceptance. Leave at least one connection for replays and pruning
		// even if the wallet is slow to refuse a series of payments.
		select {
		case s.redemptions <- struct{}{}:
		default:
			return errStatusReceiptFull
		}
		// Release the permit after the transaction commits or rolls back.
		admitted = true
		result, err = run(pending)
		if errors.Is(err, errStatusLookup) {
			// A zero-length body records payment without an observation.
			// NULL is an expired receipt. Failed retries never extend the window.
			if pending {
				return err
			}
			lookupErr = err
			result.Body = []byte{}
		} else if err != nil {
			return err
		}
		write, stop := context.WithTimeout(finalize, 2*time.Second)
		defer stop()
		// PostgreSQL timestamps the completed observation. Transaction time
		// would measure from before the wallet acceptance and lookup.
		return tx.QueryRow(write, `INSERT INTO teranode_paid_utxo_status(txid,request_hash,observed_at,response)
			VALUES ($1,$2,statement_timestamp(),$3)
			ON CONFLICT (txid) DO UPDATE SET observed_at=EXCLUDED.observed_at, response=EXCLUDED.response
			WHERE teranode_paid_utxo_status.request_hash=EXCLUDED.request_hash AND octet_length(teranode_paid_utxo_status.response)=0
			RETURNING observed_at`, txid, key, result.Body).Scan(&result.CreatedAt)
	})
	if err == nil {
		err = lookupErr
	}
	return result, err
}

func (s *postgresStatusReceipts) pruneBatch(ctx context.Context) (int64, int64, error) {
	removed, err := s.pool.Exec(ctx, `DELETE FROM teranode_paid_utxo_status WHERE txid IN
		(SELECT txid FROM teranode_paid_utxo_status WHERE observed_at <= statement_timestamp() - $1::bigint * interval '1 second'
		 ORDER BY observed_at LIMIT 128 FOR UPDATE SKIP LOCKED)`, int64(statusReceiptRetention/time.Second))
	if err != nil {
		return 0, 0, err
	}
	cleared, err := s.pool.Exec(ctx, `UPDATE teranode_paid_utxo_status SET response=NULL WHERE txid IN
		(SELECT txid FROM teranode_paid_utxo_status WHERE response IS NOT NULL
		 AND observed_at <= statement_timestamp() - $1::bigint * interval '1 second'
		 ORDER BY observed_at LIMIT 128 FOR UPDATE SKIP LOCKED)`, int64(paidStatusFreshness/time.Second))
	return cleared.RowsAffected(), removed.RowsAffected(), err
}
