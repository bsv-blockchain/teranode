package util

import (
	"fmt"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/usql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/labstack/gommon/random"
)

type SQLEngine string

const (
	Postgres     SQLEngine = "postgres"
	Sqlite       SQLEngine = "sqlite"
	SqliteMemory SQLEngine = "sqlitememory"
)

// InitSQLDB initializes a SQL database connection based on the provided URL scheme.
// Supports PostgreSQL, SQLite, and in-memory SQLite databases.
// Returns a configured database connection with appropriate settings applied.
// If servicePoolSettings is provided, it will override the global PostgreSQL pool settings.
func InitSQLDB(logger ulogger.Logger, storeURL *url.URL, tSettings *settings.Settings, servicePoolSettings ...*settings.PostgresSettings) (*usql.DB, error) {
	switch storeURL.Scheme {
	case "postgres":
		var poolSettings *settings.PostgresSettings
		if len(servicePoolSettings) > 0 && servicePoolSettings[0] != nil {
			poolSettings = servicePoolSettings[0]
		}
		return InitPostgresDB(logger, storeURL, tSettings, poolSettings)
	case "sqlite", "sqlitememory":
		return InitSQLiteDB(logger, storeURL, tSettings)
	}

	return nil, errors.NewConfigurationError("db: unknown scheme: %s", storeURL.Scheme)
}

// postgresConnConfig builds the pgx connection config for a postgres:// store URL.
func postgresConnConfig(storeURL *url.URL) (*pgx.ConnConfig, error) {
	dbHost := storeURL.Hostname()
	port := storeURL.Port()
	dbPort, _ := strconv.Atoi(port)
	dbName := storeURL.Path[1:]
	dbUser := ""
	dbPassword := ""

	if storeURL.User != nil {
		dbUser = storeURL.User.Username()
		dbPassword, _ = storeURL.User.Password()
	}

	// Default sslmode to "disable"
	sslMode := "disable"

	// Check if "sslmode" is present in the query parameters
	queryParams := storeURL.Query()
	if val, ok := queryParams["sslmode"]; ok && len(val) > 0 {
		sslMode = val[0] // Use the first value if multiple are provided
	}

	// Build connection string for pgx. Values are quoted: an unquoted empty
	// value would swallow the next keyword ("password= dbname=x" sets the
	// password to "dbname=x" and leaves dbname unset).
	dbInfo := fmt.Sprintf("user=%s password=%s dbname=%s sslmode=%s host=%s port=%d",
		QuotePostgresConnValue(dbUser), QuotePostgresConnValue(dbPassword), QuotePostgresConnValue(dbName),
		QuotePostgresConnValue(sslMode), QuotePostgresConnValue(dbHost), dbPort)

	// Use pgx/stdlib with QueryExecModeExec to skip prepared statement overhead.
	// QueryExecModeExec skips the Prepare step (no Parse/Describe round-trip),
	// sending parameters as bound values without caching a named statement.
	// This avoids generic-plan degradation that CacheStatement mode can cause
	// with CTE+UNNEST batch queries on large datasets.
	connConfig, err := pgx.ParseConfig(dbInfo)
	if err != nil {
		return nil, errors.NewServiceError("failed to parse postgres config", err)
	}
	connConfig.DefaultQueryExecMode = pgx.QueryExecModeExec

	// lock_timeout in the URL bounds each lock wait on the connection, for a caller that must fail
	// rather than queue behind another session's lock.
	if val := queryParams.Get("lock_timeout"); val != "" {
		if connConfig.RuntimeParams == nil {
			connConfig.RuntimeParams = map[string]string{}
		}

		connConfig.RuntimeParams["lock_timeout"] = val
	}

	return connConfig, nil
}

// QuotePostgresConnValue quotes a value for a keyword/value connection string,
// escaping backslashes and single quotes as libpq and pgx expect.
func QuotePostgresConnValue(value string) string {
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(value) + "'"
}

// InitPostgresDB initializes a PostgreSQL database connection with connection pooling.
// Extracts connection parameters from the URL and applies SSL mode configuration.
// Sets up connection limits based on the provided settings.
// If servicePoolSettings is provided, it overrides the global PostgreSQL pool settings.
// Otherwise, uses the global PostgresSettings from tSettings.
func InitPostgresDB(logger ulogger.Logger, storeURL *url.URL, tSettings *settings.Settings, servicePoolSettings *settings.PostgresSettings) (*usql.DB, error) {
	connConfig, err := postgresConnConfig(storeURL)
	if err != nil {
		return nil, err
	}

	sqlDB := stdlib.OpenDB(*connConfig)
	db := usql.WrapDB(sqlDB)

	logger.Infof("Using postgres DB: %s@%s:%d/%s", connConfig.User, connConfig.Host, connConfig.Port, connConfig.Database)

	// Determine which pool settings to use: service-specific override or global defaults
	poolSettings := &tSettings.Postgres
	if servicePoolSettings != nil {
		// Merge service-specific settings with global defaults (zero values use global)
		poolSettings = &settings.PostgresSettings{
			MaxOpenConns:                   servicePoolSettings.MaxOpenConns,
			MaxIdleConns:                   servicePoolSettings.MaxIdleConns,
			ConnMaxLifetime:                servicePoolSettings.ConnMaxLifetime,
			ConnMaxIdleTime:                servicePoolSettings.ConnMaxIdleTime,
			RetryMaxAttempts:               servicePoolSettings.RetryMaxAttempts,
			RetryBaseDelay:                 servicePoolSettings.RetryBaseDelay,
			RetryEnabled:                   servicePoolSettings.RetryEnabled,
			CircuitBreakerEnabled:          servicePoolSettings.CircuitBreakerEnabled,
			CircuitBreakerFailureThreshold: servicePoolSettings.CircuitBreakerFailureThreshold,
			CircuitBreakerHalfOpenMax:      servicePoolSettings.CircuitBreakerHalfOpenMax,
			CircuitBreakerCooldown:         servicePoolSettings.CircuitBreakerCooldown,
			CircuitBreakerFailureWindow:    servicePoolSettings.CircuitBreakerFailureWindow,
		}
		// Use global defaults for zero values
		if poolSettings.MaxOpenConns == 0 {
			poolSettings.MaxOpenConns = tSettings.Postgres.MaxOpenConns
		}
		if poolSettings.MaxIdleConns == 0 {
			poolSettings.MaxIdleConns = tSettings.Postgres.MaxIdleConns
		}
		if poolSettings.ConnMaxLifetime == 0 {
			poolSettings.ConnMaxLifetime = tSettings.Postgres.ConnMaxLifetime
		}
		if poolSettings.ConnMaxIdleTime == 0 {
			poolSettings.ConnMaxIdleTime = tSettings.Postgres.ConnMaxIdleTime
		}
		if poolSettings.RetryMaxAttempts == 0 {
			poolSettings.RetryMaxAttempts = tSettings.Postgres.RetryMaxAttempts
		}
		if poolSettings.RetryBaseDelay == 0 {
			poolSettings.RetryBaseDelay = tSettings.Postgres.RetryBaseDelay
		}
		// Circuit breaker enablement: nil means "inherit global", non-nil is the
		// service's explicit choice and always wins - including an explicit
		// false, which must be able to opt a service out of a globally-enabled
		// breaker.
		if poolSettings.CircuitBreakerEnabled == nil {
			poolSettings.CircuitBreakerEnabled = tSettings.Postgres.CircuitBreakerEnabled
		}
		if poolSettings.CircuitBreakerFailureThreshold == 0 {
			poolSettings.CircuitBreakerFailureThreshold = tSettings.Postgres.CircuitBreakerFailureThreshold
		}
		if poolSettings.CircuitBreakerHalfOpenMax == 0 {
			poolSettings.CircuitBreakerHalfOpenMax = tSettings.Postgres.CircuitBreakerHalfOpenMax
		}
		if poolSettings.CircuitBreakerCooldown == 0 {
			poolSettings.CircuitBreakerCooldown = tSettings.Postgres.CircuitBreakerCooldown
		}
		if poolSettings.CircuitBreakerFailureWindow == 0 {
			poolSettings.CircuitBreakerFailureWindow = tSettings.Postgres.CircuitBreakerFailureWindow
		}
	}

	// Configure connection pool settings
	db.SetMaxOpenConns(poolSettings.MaxOpenConns)
	db.SetMaxIdleConns(poolSettings.MaxIdleConns)
	db.SetConnMaxLifetime(poolSettings.ConnMaxLifetime)
	db.SetConnMaxIdleTime(poolSettings.ConnMaxIdleTime)

	// Configure retry settings
	db.SetRetryConfig(usql.RetryConfig{
		MaxAttempts: poolSettings.RetryMaxAttempts,
		BaseDelay:   poolSettings.RetryBaseDelay,
		Enabled:     poolSettings.RetryEnabled,
	})

	// Configure circuit breaker if enabled (requires all settings to be explicitly set)
	if poolSettings.CircuitBreakerEnabled != nil && *poolSettings.CircuitBreakerEnabled {
		cbConfig := usql.CircuitBreakerConfig{
			FailureThreshold: poolSettings.CircuitBreakerFailureThreshold,
			HalfOpenMax:      poolSettings.CircuitBreakerHalfOpenMax,
			Cooldown:         poolSettings.CircuitBreakerCooldown,
			FailureWindow:    poolSettings.CircuitBreakerFailureWindow,
			Enabled:          true,
			OnStateChange: func(from, to usql.CircuitState, reason string) {
				logger.Warnf("PostgreSQL circuit breaker state changed: %s -> %s (%s)", from.String(), to.String(), reason)
			},
		}
		cb := usql.NewCircuitBreaker(cbConfig)
		if cb != nil {
			db.SetCircuitBreaker(cb)
			logger.Infof("PostgreSQL circuit breaker configured: FailureThreshold=%d, HalfOpenMax=%d, Cooldown=%v, FailureWindow=%v",
				poolSettings.CircuitBreakerFailureThreshold,
				poolSettings.CircuitBreakerHalfOpenMax,
				poolSettings.CircuitBreakerCooldown,
				poolSettings.CircuitBreakerFailureWindow)
		} else {
			logger.Warnf("PostgreSQL circuit breaker enabled but not configured correctly (all threshold/timing values must be > 0)")
		}
	}

	logger.Infof("PostgreSQL connection pool configured: MaxOpenConns=%d, MaxIdleConns=%d, ConnMaxLifetime=%v, ConnMaxIdleTime=%v",
		poolSettings.MaxOpenConns,
		poolSettings.MaxIdleConns,
		poolSettings.ConnMaxLifetime,
		poolSettings.ConnMaxIdleTime)

	logger.Infof("PostgreSQL retry configured: MaxAttempts=%d, BaseDelay=%v, Enabled=%v",
		poolSettings.RetryMaxAttempts,
		poolSettings.RetryBaseDelay,
		poolSettings.RetryEnabled)

	// Log initial pool metrics
	logPostgresPoolMetrics(logger, db)

	return db, nil
}

// InitSQLiteDB initializes a SQLite database connection with WAL mode and shared cache.
// Supports both file-based and in-memory databases based on the URL scheme.
// Enables foreign keys and configures pragmas for optimal performance.
func InitSQLiteDB(logger ulogger.Logger, storeURL *url.URL, tSettings *settings.Settings) (*usql.DB, error) {
	var filename string

	var err error

	if storeURL.Scheme == "sqlitememory" {
		// `_pragma=foreign_keys=on` ensures every connection from the pool
		// enforces FKs. Without it, FK enforcement is per-connection state
		// that only applies to whichever connection happened to run a
		// `PRAGMA foreign_keys = ON` call — other pooled connections start
		// with FKs OFF (SQLite default) and silently allow violations.
		filename = fmt.Sprintf("file:%s?mode=memory&cache=shared&_pragma=foreign_keys=on", random.String(16))
	} else {
		folder := tSettings.DataFolder
		dbName := storeURL.Path[1:]

		filename, err = filepath.Abs(path.Join(folder, fmt.Sprintf("%s.db", dbName)))
		if err != nil {
			return nil, errors.NewServiceError("failed to get absolute path for sqlite DB", err)
		}

		// Create the directory containing the database file (handles nested paths like teranode1/blockchain1.db)
		dbDir := filepath.Dir(filename)
		if err = os.MkdirAll(dbDir, 0755); err != nil {
			return nil, errors.NewServiceError("failed to create data folder %s", dbDir, err)
		}

		/* Don't be tempted by a large busy_timeout. Just masks a bigger problem.
		Fail fast. This is 'dev mode' sqlite after all */
		// See sqlitememory branch for rationale on `foreign_keys=on`.
		filename = fmt.Sprintf("%s?cache=shared&_pragma=busy_timeout=5000&_pragma=journal_mode=WAL&_pragma=foreign_keys=on", filename)
	}

	logger.Infof("Using sqlite DB: %s", filename)

	var db *usql.DB

	db, err = usql.Open("sqlite", filename)
	if err != nil {
		return nil, errors.NewServiceError("failed to open sqlite DB", err)
	}

	// foreign_keys is set per-connection via the `_pragma=foreign_keys=on`
	// DSN parameter above. A post-open `db.Exec("PRAGMA foreign_keys = ON")`
	// would only affect a single pooled connection — other connections from
	// the pool would silently start with FKs OFF (the SQLite default),
	// causing constraint violations to be missed.

	if _, err = db.Exec(`PRAGMA locking_mode = SHARED;`); err != nil {
		_ = db.Close()
		return nil, errors.NewServiceError("could not enable shared locking mode", err)
	}

	/* recommend setting max connection to low number - don't hide a problem by allowing infinite connections.
	This is sqlite, our local db, this isn't about performance. Use a small number. See the problem. Fail fast. */
	// Bound the SQLite pool. Left unbounded, each store's connections accumulate
	// temp/page workspace in modernc.org/memory's global arena (which never returns
	// pages to the OS), so under CI load (-race, -p=32) the per-binary peak RSS
	// ratcheted unpredictably — the main driver of sql.test's bimodal ~2G/~34G swing
	// and the intermittent OOM (#1051). SQLite serialises writes anyway, so 5 is ample.
	db.SetMaxOpenConns(5)
	return db, nil
}

// logPostgresPoolMetrics logs PostgreSQL connection pool statistics including
// open connections, idle connections, wait count, and wait duration.
func logPostgresPoolMetrics(logger ulogger.Logger, db *usql.DB) {
	stats := db.Stats()
	logger.Infof("PostgreSQL connection pool metrics: OpenConnections=%d, InUse=%d, Idle=%d, WaitCount=%d, WaitDuration=%v, MaxIdleClosed=%d, MaxIdleTimeClosed=%d, MaxLifetimeClosed=%d",
		stats.OpenConnections,
		stats.InUse,
		stats.Idle,
		stats.WaitCount,
		stats.WaitDuration,
		stats.MaxIdleClosed,
		stats.MaxIdleTimeClosed,
		stats.MaxLifetimeClosed)
}
