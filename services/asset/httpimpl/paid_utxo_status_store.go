package httpimpl

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Sharing this table across payee replicas gives one redemption per payment.
// The txid tombstone remains after the short-lived response bytes are pruned.
type postgresStatusReceipts struct {
	pool   *pgxpool.Pool
	cancel context.CancelFunc
	done   chan struct{}
}

func openStatusReceipts(ctx context.Context, dsn string) (*postgresStatusReceipts, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, errors.New("invalid UTXO status receipts DSN")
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
		_, err := tx.Exec(ctx, `CREATE INDEX IF NOT EXISTS teranode_paid_utxo_status_fresh
			ON teranode_paid_utxo_status(observed_at) WHERE response IS NOT NULL`)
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
		for ctx.Err() == nil {
			count, err := s.pruneBatch(ctx)
			if err != nil || count < 128 {
				break
			}
		}
	}
}

func (s *postgresStatusReceipts) Redeem(ctx context.Context, txid, key string, run func() (paidStatusResponse, error)) (paidStatusResponse, error) {
	var result paidStatusResponse
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// The unique txid serializes concurrent replicas. Only commit the row
		// with a fulfilled lookup: declined payments cannot accumulate receipts.
		// The payment's BRC-29 output and payee action label already bind it to
		// the original request across a crash or rollback.
		if _, err := tx.Exec(ctx, `INSERT INTO teranode_paid_utxo_status(txid,request_hash) VALUES ($1,$2) ON CONFLICT DO NOTHING`, txid, key); err != nil {
			return err
		}

		var bound string
		var observed *time.Time
		if err := tx.QueryRow(ctx, `SELECT request_hash,observed_at,response FROM teranode_paid_utxo_status WHERE txid=$1 FOR UPDATE`, txid).
			Scan(&bound, &observed, &result.Body); err != nil {
			return err
		}
		if key != bound {
			return errPaymentReused
		}
		if observed != nil {
			if len(result.Body) == 0 || time.Since(*observed) >= paidStatusFreshness {
				return errStatusExpired
			}
			result.CreatedAt = *observed
			result.Status = 200
			return nil
		}
		var err error
		result, err = run()
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE teranode_paid_utxo_status SET observed_at=$2,response=$3 WHERE txid=$1`, txid, result.CreatedAt, result.Body)
		return err
	})
	return result, err
}

func (s *postgresStatusReceipts) pruneBatch(ctx context.Context) (int64, error) {
	result, err := s.pool.Exec(ctx, `UPDATE teranode_paid_utxo_status SET response=NULL WHERE txid IN
				(SELECT txid FROM teranode_paid_utxo_status WHERE response IS NOT NULL AND observed_at < now()-interval '10 seconds'
				 ORDER BY observed_at LIMIT 128 FOR UPDATE SKIP LOCKED)`)
	return result.RowsAffected(), err
}
