package httpimpl

import (
	"context"
	"crypto/rand"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	tpostgres "github.com/bsv-blockchain/teranode/test/utils/postgres"
	"github.com/bsv-blockchain/teranode/ulogger"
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
	store := openPaidStatusTestStore(t, ctx, u.String())
	t.Cleanup(store.Close)
	return store
}

func openPaidStatusTestStore(t *testing.T, ctx context.Context, dsn string) *postgresStatusReceipts {
	t.Helper()
	cfg, err := statusReceiptPoolConfig(dsn)
	require.NoError(t, err)
	store, err := openStatusReceipts(ctx, cfg, ulogger.TestLogger{})
	require.NoError(t, err)
	return store
}

func TestPaidStatusPostgresReceipts(t *testing.T) {
	dsn := os.Getenv("TERANODE_TEST_UTXO_STATUS_RECEIPTS_DSN")
	store := newPaidStatusTestStore(t, dsn)
	ctx := context.Background()
	crash := errors.NewError("simulated loss after wallet acceptance")
	_, err := store.Redeem(ctx, "payer", "tx", "original", func(bool) (paidStatusResponse, error) {
		return paidStatusResponse{}, crash
	})
	require.ErrorIs(t, err, crash)
	noWork := func(bool) (paidStatusResponse, error) {
		return paidStatusResponse{}, errors.NewError("unexpected repeated work")
	}
	var rows int
	require.NoError(t, store.pool.QueryRow(ctx, "SELECT count(*) FROM teranode_paid_utxo_status").Scan(&rows))
	require.Zero(t, rows, "unfulfilled operations must not grow permanent receipts")

	// A fresh pool represents a restarted process/second independently serving replica.
	replica := openPaidStatusTestStore(t, ctx, store.pool.Config().ConnString())
	defer replica.Close()
	disconnected, stop := context.WithCancel(ctx)
	_, err = store.Redeem(disconnected, "payer", "interrupted", "original", func(accepted bool) (paidStatusResponse, error) {
		require.False(t, accepted)
		stop()
		return paidStatusResponse{}, errStatusLookup
	})
	require.ErrorIs(t, err, errStatusLookup)
	_, err = replica.Redeem(ctx, "payer", "interrupted", "other", noWork)
	require.ErrorIs(t, err, errPaymentReused)
	recovered, err := replica.Redeem(ctx, "payer", "interrupted", "original", func(accepted bool) (paidStatusResponse, error) {
		require.True(t, accepted, "recover the lookup without accepting a second payment")
		return paidStatusResponse{Status: http.StatusOK, Body: []byte("recovered")}, nil
	})
	require.NoError(t, err)
	replay, err := store.Redeem(ctx, "payer", "interrupted", "original", noWork)
	require.NoError(t, err)
	require.Equal(t, recovered, replay)
	_, err = store.pool.Exec(ctx, "DELETE FROM teranode_paid_utxo_status WHERE txid='interrupted'")
	require.NoError(t, err)
	var calls atomic.Int64
	var seen time.Time
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	results := make(chan paidStatusResponse, 16)
	for i := range 16 {
		st := store
		if i%2 == 1 {
			st = replica
		}
		wg.Go(func() {
			res, e := st.Redeem(ctx, "payer", "tx", "original", func(bool) (paidStatusResponse, error) {
				calls.Add(1)
				if err := st.pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&seen); err != nil {
					return paidStatusResponse{}, err
				}
				return paidStatusResponse{Status: http.StatusOK, Body: []byte("evidence")}, nil
			})
			results <- res
			errs <- e
		})
	}
	wg.Wait()
	close(errs)
	close(results)
	for e := range errs {
		require.NoError(t, e)
	}
	require.EqualValues(t, 1, calls.Load())
	var observed time.Time
	require.NoError(t, store.pool.QueryRow(ctx, "SELECT observed_at FROM teranode_paid_utxo_status WHERE txid='tx'").Scan(&observed))
	require.GreaterOrEqual(t, observed.UnixMicro(), seen.UnixMicro(), "stamp after the lookup")
	for result := range results {
		require.True(t, result.CreatedAt.Equal(observed))
		require.Equal(t, "evidence", string(result.Body))
	}
	_, err = store.pool.Exec(ctx, `UPDATE teranode_paid_utxo_status SET observed_at=now()-interval '30 seconds' WHERE txid='tx'`)
	require.NoError(t, err)
	_, err = replica.Redeem(ctx, "payer", "tx", "original", noWork)
	require.ErrorIs(t, err, errStatusExpired)
	n, deleted, err := store.pruneBatch(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
	require.Zero(t, deleted)
	var cleared bool
	require.NoError(t, store.pool.QueryRow(ctx, `SELECT response IS NULL FROM teranode_paid_utxo_status WHERE txid='tx'`).Scan(&cleared))
	require.True(t, cleared)
	_, err = replica.Redeem(ctx, "payer", "tx", "changed", noWork)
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
	qs.Set("pool_max_conns", "3")
	dsn.RawQuery = qs.Encode()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	store := openPaidStatusTestStore(t, ctx, dsn.String())
	defer store.Close()

	var workers sync.WaitGroup
	entersWallet := make(chan struct{})
	releaseWallet := make(chan struct{})
	errs := make(chan error, 9)
	work := func(bool) (paidStatusResponse, error) {
		return paidStatusResponse{Status: http.StatusOK, Body: []byte("evidence")}, nil
	}
	workers.Go(func() {
		_, err := store.Redeem(ctx, "payer", "pending", "request", func(bool) (paidStatusResponse, error) {
			close(entersWallet)
			select {
			case <-releaseWallet:
				return work(false)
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
			_, err := store.Redeem(ctx, "payer", "pending", "request", func(bool) (paidStatusResponse, error) {
				return paidStatusResponse{}, errors.NewError("duplicate unexpectedly entered wallet")
			})
			errs <- err
		})
	}
	require.Eventually(t, func() bool {
		return store.pool.Stat().AcquireCount() >= acquisitions+8
	}, 2*time.Second, 20*time.Millisecond, "duplicates must release their pooled connection")
	_, err = store.Redeem(ctx, "payer", "another-payment", "another request", func(bool) (paidStatusResponse, error) {
		t.Error("second concurrent wallet operation for the same payer")
		return paidStatusResponse{}, nil
	})
	require.ErrorIs(t, err, errStatusReceiptFull)
	other, stopOther := context.WithTimeout(ctx, 2*time.Second)
	defer stopOther()
	_, err = store.Redeem(other, "independent-payer", "independent", "another request", work)
	require.NoError(t, err)
	// Leave the initial payment suspended until independent work finishes.
	// Its blocked duplicates must then return the original fulfilled receipt.
	release.Do(func() { close(releaseWallet) })
	for range 9 {
		require.NoError(t, <-errs)
	}
	_, err = store.Redeem(ctx, "payer", "another-payment", "another request", work)
	require.NoError(t, err)
}

func TestPaidStatusSlowWalletRefusalLeavesCapacityForReplay(t *testing.T) {
	original := newPaidStatusTestStore(t, os.Getenv("TERANODE_TEST_UTXO_STATUS_RECEIPTS_DSN"))
	dsn, err := url.Parse(original.pool.Config().ConnString())
	require.NoError(t, err)
	params := dsn.Query()
	params.Set("pool_max_conns", "2")
	dsn.RawQuery = params.Encode()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	store := openPaidStatusTestStore(t, ctx, dsn.String())
	defer store.Close()
	work := func(bool) (paidStatusResponse, error) {
		return paidStatusResponse{Status: http.StatusOK, Body: []byte("evidence")}, nil
	}
	saved, err := store.Redeem(ctx, "payer", "fulfilled", "request", work)
	require.NoError(t, err)

	entered := make(chan struct{})
	release := make(chan struct{})
	refused := errors.NewError("wallet did not accept payment")
	done := make(chan error, 1)
	go func() {
		defer close(done)
		_, err := store.Redeem(ctx, "payer", "wallet-refusal", "request", func(bool) (paidStatusResponse, error) {
			close(entered)
			select {
			case <-release:
				return paidStatusResponse{}, refused
			case <-ctx.Done():
				return paidStatusResponse{}, ctx.Err()
			}
		})
		done <- err
	}()
	defer func() { cancel(); <-done }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	forbidden := func(bool) (paidStatusResponse, error) {
		t.Error("wallet called for a replay or while the new-payment limit is full")
		return paidStatusResponse{}, nil
	}
	_, err = store.Redeem(ctx, "other-payer", "new", "request", forbidden)
	require.ErrorIs(t, err, errStatusReceiptFull)
	response := httptest.NewRecorder()
	writePaidStatusResponse(response, paidStatusResponse{}, err, 7)
	require.Equal(t, http.StatusServiceUnavailable, response.Code)
	replayed, err := store.Redeem(ctx, "payer", "fulfilled", "request", forbidden)
	require.NoError(t, err)
	require.Equal(t, saved, replayed)
	close(release)
	require.ErrorIs(t, <-done, refused)
	var rows int
	require.NoError(t, store.pool.QueryRow(ctx, "SELECT count(*) FROM teranode_paid_utxo_status").Scan(&rows))
	require.Equal(t, 1, rows)
}

func TestPaidStatusLogsFailedReceiptSweep(t *testing.T) {
	fixture := newPaidStatusTestStore(t, os.Getenv("TERANODE_TEST_UTXO_STATUS_RECEIPTS_DSN"))
	logger := &countingLogger{Logger: ulogger.TestLogger{}}
	store, err := openStatusReceipts(t.Context(), fixture.pool.Config(), logger)
	require.NoError(t, err)
	defer store.Close()
	_, err = fixture.pool.Exec(t.Context(), "ALTER TABLE teranode_paid_utxo_status RENAME TO test_missing_receipts")
	require.NoError(t, err)

	store.sweep(t.Context())

	require.EqualValues(t, 1, logger.warns.Load())
}
