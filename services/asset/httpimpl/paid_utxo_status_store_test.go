package httpimpl

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	tpostgres "github.com/bsv-blockchain/teranode/test/utils/postgres"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func newPaidStatusTestStore(t *testing.T, dsn string) *postgresStatusReceipts {
	t.Helper()
	supplied := dsn != ""
	if !supplied {
		isolated, closeDB, err := tpostgres.SetupTestPostgresContainer()
		test.SkipIfContainerUnavailable(t, err)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, closeDB()) })
		dsn = isolated
	}
	u, err := url.Parse(dsn)
	require.NoError(t, err)
	if supplied {
		ip := net.ParseIP(u.Hostname())
		require.True(t, u.Hostname() == "localhost" || (ip != nil && ip.IsLoopback()), "requires disposable loopback PostgreSQL")
	}

	ctx := context.Background()
	admin, err := pgxpool.New(ctx, dsn)
	require.NoError(t, err)
	t.Cleanup(admin.Close)
	var suffix [16]byte
	_, err = rand.Read(suffix[:])
	require.NoError(t, err)
	schema := fmt.Sprintf("paid_status_test_%x", suffix)
	identifier := pgx.Identifier{schema}.Sanitize()
	_, err = admin.Exec(ctx, "CREATE SCHEMA "+identifier)
	require.NoError(t, err)
	t.Cleanup(func() { _, err := admin.Exec(ctx, "DROP SCHEMA "+identifier+" CASCADE"); require.NoError(t, err) })
	params := u.Query()
	params.Set("search_path", schema)
	u.RawQuery = params.Encode()
	store, err := openStatusReceipts(ctx, u.String())
	require.NoError(t, err)
	t.Cleanup(store.Close)
	return store
}

func TestPaidStatusPostgresReceipts(t *testing.T) {
	dsn := os.Getenv("TERANODE_TEST_UTXO_STATUS_RECEIPTS_DSN")
	store := newPaidStatusTestStore(t, dsn)
	ctx := context.Background()
	crash := errors.New("simulated loss after wallet acceptance")
	_, err := store.Redeem(ctx, "tx", "original", func() (paidStatusResponse, error) {
		return paidStatusResponse{}, crash
	})
	require.ErrorIs(t, err, crash)
	noWork := func() (paidStatusResponse, error) {
		return paidStatusResponse{}, errors.New("unexpected repeated work")
	}
	var rows int
	require.NoError(t, store.pool.QueryRow(ctx, "SELECT count(*) FROM teranode_paid_utxo_status").Scan(&rows))
	require.Zero(t, rows, "unfulfilled operations must not grow permanent receipts")

	// A fresh pool represents a restarted process/second independently serving replica.
	replica, err := openStatusReceipts(ctx, store.pool.Config().ConnString())
	require.NoError(t, err)
	defer replica.Close()
	var calls atomic.Int64
	seen := time.Now().UTC().Truncate(time.Microsecond)
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for i := range 16 {
		st := store
		if i%2 == 1 {
			st = replica
		}
		wg.Go(func() {
			res, e := st.Redeem(ctx, "tx", "original", func() (paidStatusResponse, error) {
				calls.Add(1)
				return paidStatusResponse{Status: 200, Body: []byte("evidence"), CreatedAt: seen}, nil
			})
			if e == nil && (!res.CreatedAt.Equal(seen) || string(res.Body) != "evidence") {
				e = errors.New("changed response on retry")
			}
			errs <- e
		})
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		require.NoError(t, e)
	}
	require.EqualValues(t, 1, calls.Load())
	_, err = store.pool.Exec(ctx, `UPDATE teranode_paid_utxo_status SET observed_at=now()-interval '30 seconds' WHERE txid='tx'`)
	require.NoError(t, err)
	_, err = replica.Redeem(ctx, "tx", "original", noWork)
	require.ErrorIs(t, err, errStatusExpired)
	n, err := store.pruneBatch(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
	var cleared bool
	require.NoError(t, store.pool.QueryRow(ctx, `SELECT response IS NULL FROM teranode_paid_utxo_status WHERE txid='tx'`).Scan(&cleared))
	require.True(t, cleared)
	_, err = replica.Redeem(ctx, "tx", "changed", noWork)
	require.ErrorIs(t, err, errPaymentReused)
}
