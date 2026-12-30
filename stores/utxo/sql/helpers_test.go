package sql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/usql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/require"
)

// driverFaultError is the error the fault injector returns: a database/sql driver failure with no
// teranode code, below everything the store wraps.
type driverFaultError struct{}

func (driverFaultError) Error() string { return "injected driver fault" }

// driverFaults is a database/sql connector that fails one driver call, the failAt-th counted
// across every connection, with driverFaultError, and passes every other call through. A call is
// a prepare, an exec, a query, a begin, a commit or a row fetch. failAt zero fails nothing.
//
// With connectOnly set it counts and fails only new connections and hands back the driver's own
// connection unwrapped, for the store's PostgreSQL paths that take the raw pgx connection out of
// database/sql and would not accept a wrapped one.
type driverFaults struct {
	connector   driver.Connector
	connectOnly bool
	// original is the store's own pool and pool the injector's; withPlainPool switches between them.
	original, pool *usql.DB

	mu       sync.Mutex
	calls    int
	failAt   int
	failWith error // the error the failing call returns; nil means driverFaultError
	// corrupt counts and spoils row fetches only: the failAt-th fetch succeeds but hands back values
	// no Scan accepts, the way a column holding bad data would.
	corrupt bool
	// failQuery, when set, is text whose first matching query fails once with failQueryWith.
	failQuery     string
	failQueryWith error
	queryFired    bool
}

// armQuery makes the first query from now whose text contains match fail with err, once.
func (d *driverFaults) armQuery(match string, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.failQuery, d.failQueryWith, d.queryFired = match, err, false
}

// queryFaultFired reports whether the armQuery fault was reached.
func (d *driverFaults) queryFaultFired() bool {
	d.mu.Lock()
	defer d.mu.Unlock()

	return d.queryFired
}

func (d *driverFaults) hitQuery(query string) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.failQuery == "" || d.queryFired || !strings.Contains(query, d.failQuery) {
		return nil
	}

	d.queryFired = true

	return d.failQueryWith
}

// arm makes the n-th driver call from now fail, and resets the count; arm(0) disarms.
func (d *driverFaults) arm(n int) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.calls = 0
	d.failAt = n
}

// callCount is the number of driver calls since the last arm.
func (d *driverFaults) callCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()

	return d.calls
}

func (d *driverFaults) hit() error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.failAt == 0 || d.corrupt {
		return nil
	}

	d.calls++

	if d.calls == d.failAt {
		if d.failWith != nil {
			return d.failWith
		}

		return driverFaultError{}
	}

	return nil
}

func (d *driverFaults) Connect(ctx context.Context) (driver.Conn, error) {
	if d.connectOnly {
		if err := d.hit(); err != nil {
			return nil, err
		}

		return d.connector.Connect(ctx)
	}

	conn, err := d.connector.Connect(ctx)
	if err != nil {
		return nil, err
	}

	return &faultConn{Conn: conn, faults: d}, nil
}

func (d *driverFaults) Driver() driver.Driver { return d.connector.Driver() }

// dsnConnector opens connections to one data source name through a driver that has no connector
// of its own.
type dsnConnector struct {
	drv driver.Driver
	dsn string
}

func (c dsnConnector) Connect(context.Context) (driver.Conn, error) { return c.drv.Open(c.dsn) }

func (c dsnConnector) Driver() driver.Driver { return c.drv }

type faultConn struct {
	driver.Conn
	faults *driverFaults
}

func (c *faultConn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *faultConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	if err := c.faults.hit(); err != nil {
		return nil, err
	}

	var (
		stmt driver.Stmt
		err  error
	)

	if p, ok := c.Conn.(driver.ConnPrepareContext); ok {
		stmt, err = p.PrepareContext(ctx, query)
	} else {
		stmt, err = c.Conn.Prepare(query)
	}

	if err != nil {
		return nil, err
	}

	return &faultStmt{Stmt: stmt, faults: c.faults}, nil
}

func (c *faultConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	execer, ok := c.Conn.(driver.ExecerContext)
	if !ok {
		return nil, driver.ErrSkip
	}

	if err := c.faults.hit(); err != nil {
		return nil, err
	}

	return execer.ExecContext(ctx, query, args)
}

func (c *faultConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	queryer, ok := c.Conn.(driver.QueryerContext)
	if !ok {
		return nil, driver.ErrSkip
	}

	if err := c.faults.hitQuery(query); err != nil {
		return nil, err
	}

	if err := c.faults.hit(); err != nil {
		return nil, err
	}

	rows, err := queryer.QueryContext(ctx, query, args)
	if err != nil {
		return nil, err
	}

	return &faultRows{Rows: rows, faults: c.faults}, nil
}

func (c *faultConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if err := c.faults.hit(); err != nil {
		return nil, err
	}

	var (
		tx  driver.Tx
		err error
	)

	if b, ok := c.Conn.(driver.ConnBeginTx); ok {
		tx, err = b.BeginTx(ctx, opts)
	} else {
		tx, err = c.Conn.Begin() //nolint:staticcheck // the fallback database/sql itself uses
	}

	if err != nil {
		return nil, err
	}

	return &faultTx{Tx: tx, faults: c.faults}, nil
}

func (c *faultConn) CheckNamedValue(nv *driver.NamedValue) error {
	if checker, ok := c.Conn.(driver.NamedValueChecker); ok {
		return checker.CheckNamedValue(nv)
	}

	return driver.ErrSkip
}

func (c *faultConn) ResetSession(ctx context.Context) error {
	if resetter, ok := c.Conn.(driver.SessionResetter); ok {
		return resetter.ResetSession(ctx)
	}

	return nil
}

func (c *faultConn) IsValid() bool {
	if validator, ok := c.Conn.(driver.Validator); ok {
		return validator.IsValid()
	}

	return true
}

type faultStmt struct {
	driver.Stmt
	faults *driverFaults
}

func (s *faultStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	if err := s.faults.hit(); err != nil {
		return nil, err
	}

	if execer, ok := s.Stmt.(driver.StmtExecContext); ok {
		return execer.ExecContext(ctx, args)
	}

	values := make([]driver.Value, len(args))
	for i, arg := range args {
		values[i] = arg.Value
	}

	return s.Stmt.Exec(values) //nolint:staticcheck // the fallback database/sql itself uses
}

func (s *faultStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	if err := s.faults.hit(); err != nil {
		return nil, err
	}

	var (
		rows driver.Rows
		err  error
	)

	if queryer, ok := s.Stmt.(driver.StmtQueryContext); ok {
		rows, err = queryer.QueryContext(ctx, args)
	} else {
		values := make([]driver.Value, len(args))
		for i, arg := range args {
			values[i] = arg.Value
		}

		rows, err = s.Stmt.Query(values) //nolint:staticcheck // the fallback database/sql itself uses
	}

	if err != nil {
		return nil, err
	}

	return &faultRows{Rows: rows, faults: s.faults}, nil
}

func (s *faultStmt) CheckNamedValue(nv *driver.NamedValue) error {
	if checker, ok := s.Stmt.(driver.NamedValueChecker); ok {
		return checker.CheckNamedValue(nv)
	}

	return driver.ErrSkip
}

type faultTx struct {
	driver.Tx
	faults *driverFaults
}

// Commit fails a commit that the database rolled back, and hands the caller a bare error. A commit
// whose outcome is unknown, lost after the database committed, is not modelled.
func (tx *faultTx) Commit() error {
	if err := tx.faults.hit(); err != nil {
		_ = tx.Tx.Rollback()

		return err
	}

	return tx.Tx.Commit()
}

type faultRows struct {
	driver.Rows
	faults *driverFaults
}

func (r *faultRows) Next(dest []driver.Value) error {
	if err := r.faults.hit(); err != nil {
		return err
	}

	if err := r.Rows.Next(dest); err != nil {
		return err
	}

	if r.faults.spoilThisFetch() {
		for i := range dest {
			dest[i] = unscannable{}
		}
	}

	return nil
}

// withPlainPool runs fn on the store's own pool, so a fixture write that needs a raw pgx connection
// works on a backend that wraps every call.
func (d *driverFaults) withPlainPool(store *Store, fn func()) {
	store.db = d.original
	defer func() { store.db = d.pool }()

	fn()
}

// unscannable is a driver value database/sql refuses to convert into any destination type.
type unscannable struct{}

// spoilThisFetch counts a row fetch in corrupt mode and reports whether it is the one to spoil.
func (d *driverFaults) spoilThisFetch() bool {
	d.mu.Lock()
	defer d.mu.Unlock()

	if !d.corrupt || d.failAt == 0 {
		return false
	}

	d.calls++

	return d.calls == d.failAt
}

// faultBackend is one database engine the store runs on, opened so a test can fail any one of the
// store's driver calls.
type faultBackend struct {
	name string
	open func(t *testing.T) (*Store, *driverFaults, context.Context)
	// only names the rows this backend runs; nil means every row.
	only []string
}

// faultBackends are SQLite on a file and PostgreSQL on the shared test server. Each opens the
// store as production does, so the schema is real, then points the store at a second pool on the
// same database whose connections go through the injector, with usql's retries off so the
// injected fault reaches the store. On SQLite any driver call can fail. On PostgreSQL only opening
// a connection can, and the pool keeps no idle connection, so each statement or transaction opens
// one: the store takes pgx's own connection out of database/sql for its batched writes.
func faultBackends() []faultBackend {
	return []faultBackend{
		{name: "sqlite", open: func(t *testing.T) (*Store, *driverFaults, context.Context) {
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)

			tSettings := test.CreateBaseTestSettings(t)
			tSettings.DataFolder = t.TempDir()
			tSettings.UtxoStore.DBTimeout = 30 * time.Second
			tSettings.BatcherDrainMode = true

			u, err := url.Parse("sqlite:///driver_faults")
			require.NoError(t, err)

			store, err := New(ctx, ulogger.TestLogger{}, tSettings, u)
			require.NoError(t, err)
			t.Cleanup(func() { _ = store.Close(context.Background()) })

			dsn := filepath.Join(tSettings.DataFolder, "driver_faults.db") +
				"?cache=shared&_pragma=busy_timeout=5000&_pragma=journal_mode=WAL&_pragma=foreign_keys=on"

			return store, swapInFaultPool(t, store, &driverFaults{connector: dsnConnector{drv: store.db.Driver(), dsn: dsn}}), ctx
		}},
		{name: "postgres", open: func(t *testing.T) (*Store, *driverFaults, context.Context) {
			ctx := context.Background()
			dbURL := startPostgresContainer(t, ctx)
			store := newPostgresTestStore(t, ctx, dbURL)

			cfg, err := pgx.ParseConfig(dbURL.String())
			require.NoError(t, err)

			cfg.DefaultQueryExecMode = pgx.QueryExecModeExec

			return store, swapInFaultPool(t, store, &driverFaults{connector: stdlib.GetConnector(*cfg), connectOnly: true}), ctx
		}},
		// Every call wrapped, for a method that never takes a raw pgx connection: the batched spend's
		// bulk reads, which run only on PostgreSQL.
		{name: "postgres-batched", only: []string{"Spend"}, open: func(t *testing.T) (*Store, *driverFaults, context.Context) {
			ctx := context.Background()
			dbURL := startPostgresContainer(t, ctx)
			store := newPostgresTestStore(t, ctx, dbURL)
			store.settings.UtxoStore.BatchSQLOperations = true

			cfg, err := pgx.ParseConfig(dbURL.String())
			require.NoError(t, err)

			cfg.DefaultQueryExecMode = pgx.QueryExecModeExec

			return store, swapInFaultPool(t, store, &driverFaults{connector: stdlib.GetConnector(*cfg)}), ctx
		}},
	}
}

// runs reports whether the backend runs the named row.
func (b faultBackend) runs(row string) bool {
	return b.only == nil || slices.Contains(b.only, row)
}

// swapInFaultPool points store at a pool whose connections come from the disarmed injector
// faults, and returns it.
func swapInFaultPool(t *testing.T, store *Store, faults *driverFaults) *driverFaults {
	t.Helper()

	pool := usql.WrapDB(sql.OpenDB(faults))
	pool.SetMaxOpenConns(5)

	if faults.connectOnly {
		pool.SetMaxIdleConns(0)
	}

	pool.SetRetryConfig(usql.RetryConfig{Enabled: false})

	// PostgreSQL builds an index in the background on store.db; let it finish before the swap.
	store.stopPostgresConflictingIndexBuild()

	original := store.db
	store.db = pool
	faults.original, faults.pool = original, pool

	t.Cleanup(func() {
		store.db = original
		_ = pool.Close()
	})

	return faults
}
