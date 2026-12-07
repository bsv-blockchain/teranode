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
	n, deleted, err := store.pruneBatch(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
	require.Zero(t, deleted)
	var cleared bool
	require.NoError(t, store.pool.QueryRow(ctx, `SELECT response IS NULL FROM teranode_paid_utxo_status WHERE txid='tx'`).Scan(&cleared))
	require.True(t, cleared)
	_, err = replica.Redeem(ctx, "tx", "changed", noWork)
	require.ErrorIs(t, err, errPaymentReused)

	_, err = store.pool.Exec(ctx, `UPDATE teranode_paid_utxo_status SET observed_at=now()-interval '25 hours' WHERE txid='tx'`)
	require.NoError(t, err)
	n, deleted, err = store.pruneBatch(ctx)
	require.NoError(t, err)
	require.Zero(t, n)
	require.EqualValues(t, 1, deleted)
	require.NoError(t, store.pool.QueryRow(ctx, "SELECT count(*) FROM teranode_paid_utxo_status").Scan(&rows))
	require.Zero(t, rows)
}

func TestPaidStatusDuplicatesDoNotHoldReceiptConnections(t *testing.T) {
	original := newPaidStatusTestStore(t, os.Getenv("TERANODE_TEST_UTXO_STATUS_RECEIPTS_DSN"))
	dsn, err := url.Parse(original.pool.Config().ConnString())
	require.NoError(t, err)
	qs := dsn.Query()
	qs.Set("pool_max_conns", "2")
	dsn.RawQuery = qs.Encode()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	store, err := openStatusReceipts(ctx, dsn.String())
	require.NoError(t, err)
	defer store.Close()

	var workers sync.WaitGroup
	entersWallet := make(chan struct{})
	releaseWallet := make(chan struct{})
	errs := make(chan error, 9)
	work := func() (paidStatusResponse, error) {
		return paidStatusResponse{Status: 200, Body: []byte("evidence"), CreatedAt: time.Now().UTC()}, nil
	}
	workers.Go(func() {
		_, err := store.Redeem(ctx, "pending", "request", func() (paidStatusResponse, error) {
			close(entersWallet)
			select {
			case <-releaseWallet:
				return work()
			case <-ctx.Done():
				return paidStatusResponse{}, ctx.Err()
			}
		})
		errs <- err
	})
	var release sync.Once
	defer workers.Wait()
	defer release.Do(func() { close(releaseWallet) })
	select {
	case <-entersWallet:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	acquisitions := store.pool.Stat().AcquireCount()
	for range 8 {
		workers.Go(func() {
			_, err := store.Redeem(ctx, "pending", "request", func() (paidStatusResponse, error) {
				return paidStatusResponse{}, errors.New("duplicate unexpectedly entered wallet")
			})
			errs <- err
		})
	}
	require.Eventually(t, func() bool {
		return store.pool.Stat().AcquireCount() >= acquisitions+8
	}, 2*time.Second, 20*time.Millisecond, "duplicates must release their pooled connection")
	other, stopOther := context.WithTimeout(ctx, 2*time.Second)
	defer stopOther()
	_, err = store.Redeem(other, "independent", "another request", work)
	require.NoError(t, err)
	// Leave the initial payment suspended until independent work finishes.
	// Its blocked duplicates must then return the original fulfilled receipt.
	release.Do(func() { close(releaseWallet) })
	for range 9 {
		require.NoError(t, <-errs)
	}
}
