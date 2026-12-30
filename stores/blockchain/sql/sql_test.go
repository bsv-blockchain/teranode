package sql

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/test/utils/postgres"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	hashPrevBlock, _  = chainhash.NewHashFromStr("0f9188f13cb7b2c71f2a335e3a4fc328bf5beb436012afca590b1a11466e2206")
	hashMerkleRoot, _ = chainhash.NewHashFromStr("6c487efd5e078c65988f78a52f6d9438a7a9eaf1b9446f78e692e81e8d593970")
	bits, _           = model.NewNBitFromString("207fffff")
	coinbaseTx, _     = bt.NewTxFromString("01000000010000000000000000000000000000000000000000000000000000000000000000ffffffff17030100002f6d312d65752f29c267ffea1adb87f33b398fffffffff03ac505763000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88acaa505763000000001976a9143c22b6d9ba7b50b6d6e615c69d11ecb2ba3db14588acaa505763000000001976a914b7177c7deb43f3869eabc25cfd9f618215f34d5588ac00000000")
	subtree, _        = chainhash.NewHashFromStr("0e3e2357e806b6cdb1f70b54c3a3a17b6714ee1f0e68bebb44a74b1efd512098")

	block2PrevBlockHash, _  = chainhash.NewHashFromStr("39e0c1ec707ef27692c46df360109072388cca151b24054d2d70035d1034662a")
	block2MerkleRootHash, _ = chainhash.NewHashFromStr("b881339d3b500bcaceb5d2f1225f45edd77e846805ddffe27788fc06f218f177")
	coinbaseTx2, _          = bt.NewTxFromString("01000000010000000000000000000000000000000000000000000000000000000000000000ffffffff17030200002f6d312d65752f605f77009f74384816a31807ffffffff03ac505763000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88acaa505763000000001976a9143c22b6d9ba7b50b6d6e615c69d11ecb2ba3db14588acaa505763000000001976a914b7177c7deb43f3869eabc25cfd9f618215f34d5588ac00000000")
	block3Hash, _           = chainhash.NewHashFromStr("3bb0ca67e7675a43534adecf058c38347cd59e2936eb7f6475a7f6354386af58")
	block3PrevBlockHash, _  = chainhash.NewHashFromStr("484e58c7bf0208d787314710535ef7be8ca31748bc9fef5e1ee2de67ebda757a")
	block3MerkleRootHash, _ = chainhash.NewHashFromStr("d1de05a65845a49ad63eed887c4cf7cc824e02b5d10de82829f740b748b9737f")
	coinbaseTx3, _          = bt.NewTxFromString("01000000010000000000000000000000000000000000000000000000000000000000000000ffffffff17030300002f6d312d65752fb670097da68d1b768d8b21f6ffffffff03ac505763000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88acaa505763000000001976a9143c22b6d9ba7b50b6d6e615c69d11ecb2ba3db14588acaa505763000000001976a914b7177c7deb43f3869eabc25cfd9f618215f34d5588ac00000000")
	block1                  = &model.Block{
		Header: &model.BlockHeader{
			Version:        1,
			Timestamp:      1729259727,
			Nonce:          0,
			HashPrevBlock:  hashPrevBlock,
			HashMerkleRoot: hashMerkleRoot,
			Bits:           *bits,
		},
		Height:           1,
		CoinbaseTx:       coinbaseTx,
		TransactionCount: 1,
		Subtrees: []*chainhash.Hash{
			subtree,
		},
	}
	block2 = &model.Block{
		Header: &model.BlockHeader{
			Version:        1,
			Timestamp:      1729259727,
			Nonce:          1,
			HashPrevBlock:  block2PrevBlockHash,
			HashMerkleRoot: block2MerkleRootHash,
			Bits:           *bits,
		},
		Height:           2,
		CoinbaseTx:       coinbaseTx2,
		TransactionCount: 1,
		Subtrees: []*chainhash.Hash{
			subtree,
		},
	}

	block3 = &model.Block{
		Header: &model.BlockHeader{
			Version:        1,
			Timestamp:      1729259727,
			Nonce:          1,
			HashPrevBlock:  block3PrevBlockHash,
			HashMerkleRoot: block3MerkleRootHash,
			Bits:           *bits,
		},
		CoinbaseTx:       coinbaseTx3,
		TransactionCount: 1,
		Subtrees: []*chainhash.Hash{
			subtree,
		},
	}
	blockAlternative2 = &model.Block{
		Header: &model.BlockHeader{
			Version:        1,
			Timestamp:      1231469744,
			Nonce:          1639830025,
			HashPrevBlock:  block2PrevBlockHash,
			HashMerkleRoot: block2MerkleRootHash,
			Bits:           *bits,
		},
		CoinbaseTx:       coinbaseTx2,
		TransactionCount: 1,
		Subtrees: []*chainhash.Hash{
			subtree,
		},
	}
)

func assertMainnetGenesis(t *testing.T, blockHeader *model.BlockHeader) {
	assert.Equal(t, "0f9188f13cb7b2c71f2a335e3a4fc328bf5beb436012afca590b1a11466e2206", blockHeader.Hash().String())
	assert.Equal(t, uint32(1), blockHeader.Version)
	assert.Equal(t, &chainhash.Hash{}, blockHeader.HashPrevBlock)
	assert.Equal(t, "4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b", blockHeader.HashMerkleRoot.String())
	assert.Equal(t, uint32(1231006505), blockHeader.Timestamp)
	assert.Equal(t, []byte{0xff, 0xff, 0x0, 0x1d}, blockHeader.Bits.CloneBytes())
	assert.Equal(t, uint32(2083236893), blockHeader.Nonce)
}

func assertRegtestGenesis(t *testing.T, blockHeader *model.BlockHeader) {
	assert.Equal(t, "0f9188f13cb7b2c71f2a335e3a4fc328bf5beb436012afca590b1a11466e2206", blockHeader.Hash().String())
	assert.Equal(t, uint32(1), blockHeader.Version)
	assert.Equal(t, &chainhash.Hash{}, blockHeader.HashPrevBlock)
	assert.Equal(t, "4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b", blockHeader.HashMerkleRoot.String())
	assert.Equal(t, uint32(1296688602), blockHeader.Timestamp)
	assert.Equal(t, []byte{0xff, 0xff, 0x7f, 0x20}, blockHeader.Bits.CloneBytes())
	assert.Equal(t, uint32(2), blockHeader.Nonce)
}

// A SQLite database created by an older version still carries idx_inserted_at, which
// served only the removed GetBlocksByTime. Running the schema setup again must drop it.
func TestCreateSqliteSchema_DropsRetiredIndex(t *testing.T) {
	storeURL, err := url.Parse("sqlitememory:///drop_retired_index")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, test.CreateBaseTestSettings(t))
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	db := s.GetDB()

	_, err = db.Exec(`CREATE INDEX idx_inserted_at ON blocks (inserted_at)`)
	require.NoError(t, err)

	require.NoError(t, createSqliteSchema(db))

	var count int
	require.NoError(t, db.QueryRow(
		`SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = 'idx_inserted_at'`,
	).Scan(&count))
	require.Zero(t, count, "idx_inserted_at must be dropped")
}

// Both retired-index helpers must hand a database failure back to the schema
// setup rather than swallow it. A closed database makes every statement fail.
func TestRetiredIndexHelpers_ReturnDatabaseErrors(t *testing.T) {
	storeURL, err := url.Parse("sqlitememory:///retired_index_errors")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, test.CreateBaseTestSettings(t))
	require.NoError(t, err)

	db := s.GetDB()
	require.NoError(t, db.Close())

	present, err := retiredIndexPresent(db)
	require.Error(t, err)
	require.False(t, present)

	err = dropRetiredIndexes(db)
	require.Error(t, err)
	require.Contains(t, err.Error(), "could not drop idx_inserted_at index")
}

// heldLogger holds the first log line whose format starts with prefix until release is closed, so
// a test can keep a background goroutine of the store inside a log call.
type heldLogger struct {
	ulogger.TestLogger
	prefix  string
	held    chan struct{}
	release chan struct{}
	first   sync.Once
}

func newHeldLogger(prefix string) *heldLogger {
	return &heldLogger{prefix: prefix, held: make(chan struct{}), release: make(chan struct{})}
}

func (l *heldLogger) New(string, ...ulogger.Option) ulogger.Logger { return l }

func (l *heldLogger) Infof(format string, _ ...interface{})  { l.hold(format) }
func (l *heldLogger) Warnf(format string, _ ...interface{})  { l.hold(format) }
func (l *heldLogger) Errorf(format string, _ ...interface{}) { l.hold(format) }

func (l *heldLogger) hold(format string) {
	if !strings.HasPrefix(format, l.prefix) {
		return
	}

	l.first.Do(func() {
		close(l.held)
		<-l.release
	})
}

// heldGoroutine is one background goroutine of a store, held in flight until release is called.
type heldGoroutine struct {
	store   *SQL
	held    <-chan struct{}
	release func()
}

func holdInLogger(s *SQL, logger *heldLogger) heldGoroutine {
	return heldGoroutine{store: s, held: logger.held, release: func() { close(logger.release) }}
}

func openHeldStore(t *testing.T, logger ulogger.Logger, tSettings *settings.Settings, storeURL string) *SQL {
	t.Helper()

	u, err := url.Parse(storeURL)
	require.NoError(t, err)

	s, err := New(logger, u, tSettings)
	require.NoError(t, err)

	return s
}

// Close waits for each goroutine New started. One still running after Close logs through a logger
// whose owner may be gone (a test's, under -race) or queries the database Close has closed.
func TestClose_WaitsForTheBackgroundGoroutines(t *testing.T) {
	oldSweep, oldRefresh := reservationSweepInterval, offChainRefreshInterval
	reservationSweepInterval, offChainRefreshInterval = 10*time.Millisecond, 10*time.Millisecond

	t.Cleanup(func() { reservationSweepInterval, offChainRefreshInterval = oldSweep, oldRefresh })

	sweep := func(t *testing.T) heldGoroutine {
		logger := newHeldLogger("sweep stale block-id reservations")
		s := openHeldStore(t, logger, test.CreateBaseTestSettings(t), "sqlitememory:///")

		// Without its table the reservation sweep fails and warns, and the logger holds it there.
		_, err := s.db.ExecContext(context.Background(), `DROP TABLE block_id_reservations`)
		require.NoError(t, err)

		return holdInLogger(s, logger)
	}

	cases := []struct {
		name     string
		start    func(t *testing.T) heldGoroutine
		closeCtx func(t *testing.T) context.Context
		waits    bool
	}{
		{name: "reservation sweep", start: sweep, waits: true},
		{
			name:  "off-chain refresh",
			waits: true,
			start: func(t *testing.T) heldGoroutine {
				tSettings := test.CreateBaseTestSettings(t)
				tSettings.BlockChain.UseInMemoryChainCheck = true
				logger := newHeldLogger("background rebuildOffChainSet")
				s := openHeldStore(t, logger, tSettings, "sqlitememory:///")
				waitForStartupRebuild(t, s)

				// Without the blocks table the refresh's rebuild fails and logs, and the logger holds it.
				_, err := s.db.ExecContext(context.Background(), `ALTER TABLE blocks RENAME TO blocks_moved`)
				require.NoError(t, err)

				return holdInLogger(s, logger)
			},
		},
		{
			name:  "on_main_chain repair",
			waits: true,
			start: func(t *testing.T) heldGoroutine {
				s := openHeldStore(t, ulogger.TestLogger{}, test.CreateBaseTestSettings(t), "sqlitememory:///")
				waitForStartupRebuild(t, s)

				held, release := make(chan struct{}), make(chan struct{})

				var once sync.Once

				s.rebuildTxHook = func(context.Context, bool, int64) error {
					once.Do(func() { close(held) })
					<-release

					return errors.NewStorageError("held repair attempt")
				}
				s.markOnMainChainDirty(false, 0, "test", errors.NewStorageError("injected"))

				return heldGoroutine{store: s, held: held, release: func() { close(release) }}
			},
		},
		{
			name:  "startup rebuild",
			waits: true,
			start: func(t *testing.T) heldGoroutine {
				tSettings := test.CreateBaseTestSettings(t)

				const storeURL = "sqlite:///close_waits_for_startup"

				// A previous process left no row on the main chain, so the next start logs from its
				// startup goroutine that it rebuilds the whole column.
				previous := openHeldStore(t, ulogger.TestLogger{}, tSettings, storeURL)
				waitForStartupRebuild(t, previous)

				_, err := previous.db.ExecContext(context.Background(), `UPDATE blocks SET on_main_chain = false`)
				require.NoError(t, err)
				require.NoError(t, previous.Close(context.Background()))

				logger := newHeldLogger("startup: on_main_chain appears unpopulated")

				return holdInLogger(openHeldStore(t, logger, tSettings, storeURL), logger)
			},
		},
		{
			name:  "reservation sweep, context cancelled before Close",
			start: sweep,
			waits: true,
			closeCtx: func(*testing.T) context.Context {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()

				return ctx
			},
		},
		{
			name:  "reservation sweep, Close deadline passes",
			start: sweep,
			waits: false,
			closeCtx: func(t *testing.T) context.Context {
				ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
				t.Cleanup(cancel)

				return ctx
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			g := tc.start(t)

			select {
			case <-g.held:
			case <-time.After(10 * time.Second):
				t.Fatal("the background goroutine was never held")
			}

			closeCtx := context.Background()
			if tc.closeCtx != nil {
				closeCtx = tc.closeCtx(t)
			}

			closed := make(chan error, 1)

			go func() { closed <- g.store.Close(closeCtx) }()

			if !tc.waits {
				// Past its deadline Close closes the database and returns, the goroutine still held.
				select {
				case err := <-closed:
					require.NoError(t, err)
				case <-time.After(time.Second):
					t.Fatal("Close did not return within a second of its 50 ms deadline")
				}

				g.release()

				return
			}

			select {
			case err := <-closed:
				t.Fatalf("Close returned (%v) while the held goroutine was still running", err)
			case <-time.After(200 * time.Millisecond):
			}

			g.release()

			select {
			case err := <-closed:
				require.NoError(t, err)
			case <-time.After(10 * time.Second):
				t.Fatal("Close did not return once the held goroutine could finish")
			}
		})
	}
}

// tickErrLogger records the errors the refresh and sweep loops log, so a test can see why a tick's
// query ended.
type tickErrLogger struct {
	ulogger.TestLogger
	mu     sync.Mutex
	logged []string
}

func (l *tickErrLogger) New(string, ...ulogger.Option) ulogger.Logger { return l }

func (l *tickErrLogger) Warnf(format string, args ...interface{})  { l.record(format, args) }
func (l *tickErrLogger) Errorf(format string, args ...interface{}) { l.record(format, args) }

func (l *tickErrLogger) record(format string, args []interface{}) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.logged = append(l.logged, fmt.Sprintf(format, args...))
}

func (l *tickErrLogger) anyContains(prefix, text string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	for _, line := range l.logged {
		if strings.HasPrefix(line, prefix) && strings.Contains(line, text) {
			return true
		}
	}

	return false
}

// A Close during a refresh or sweep tick cancels the tick's query, so Close does not wait out the
// tick's 30 s timeout. Another session's table lock holds the query in flight. PostgreSQL only:
// SQLite fails a query on a locked table at once instead of waiting on it.
func TestClose_CancelsAPeriodicTickInFlight_PostgreSQL(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping PostgreSQL tests in short mode")
	}

	oldSweep, oldRefresh := reservationSweepInterval, offChainRefreshInterval

	t.Cleanup(func() { reservationSweepInterval, offChainRefreshInterval = oldSweep, oldRefresh })

	cases := []struct {
		name     string
		sweep    time.Duration
		refresh  time.Duration
		inMemory bool
		lock     string
		logged   string
	}{
		{name: "reservation sweep", sweep: 10 * time.Millisecond, refresh: time.Hour, lock: "block_id_reservations", logged: "sweep stale block-id reservations"},
		{name: "off-chain refresh", sweep: time.Hour, refresh: 10 * time.Millisecond, inMemory: true, lock: "blocks", logged: "background rebuildOffChainSet"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			connStr, teardown, err := postgres.SetupTestPostgresContainer()
			if err != nil {
				t.Skipf("PostgreSQL container not available: %v", err)
			}

			t.Cleanup(func() { _ = teardown() })

			storeURL, err := url.Parse(connStr)
			require.NoError(t, err)

			reservationSweepInterval, offChainRefreshInterval = tc.sweep, tc.refresh

			tSettings := test.CreateBaseTestSettings(t)
			tSettings.BlockChain.UseInMemoryChainCheck = tc.inMemory

			logger := &tickErrLogger{}

			s, err := New(logger, storeURL, tSettings)
			require.NoError(t, err)

			waitForStartupRebuild(t, s)

			ctx := context.Background()

			holder, err := s.db.Conn(ctx)
			require.NoError(t, err)

			t.Cleanup(func() {
				_, _ = holder.ExecContext(ctx, "ROLLBACK")
				_ = holder.Close()
			})

			_, err = holder.ExecContext(ctx, "BEGIN")
			require.NoError(t, err)
			_, err = holder.ExecContext(ctx, "LOCK TABLE "+tc.lock+" IN ACCESS EXCLUSIVE MODE")
			require.NoError(t, err)

			waiting := func() int {
				var n int

				require.NoError(t, holder.QueryRowContext(ctx, `SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND datname = current_database() AND pid <> pg_backend_pid()`).Scan(&n))

				return n
			}

			require.Eventually(t, func() bool { return waiting() > 0 }, 10*time.Second, 10*time.Millisecond, "the tick's query never waited on the lock")

			closed := make(chan error, 1)

			go func() { closed <- s.Close(ctx) }()

			select {
			case err := <-closed:
				require.NoError(t, err)
			case <-time.After(10 * time.Second):
				t.Fatal("Close waited on the tick's query instead of cancelling it")
			}

			// The client gives up on cancel at once; the server drops the waiting query just after.
			require.Eventually(t, func() bool { return waiting() == 0 }, 5*time.Second, 10*time.Millisecond, "the tick's query is still waiting on the lock after Close returned")

			// A timeout shorter than the allowance above would also end the query; only a cancel says why.
			require.True(t, logger.anyContains(tc.logged, "context canceled"), "the tick's query did not end on Close's cancel")
			require.False(t, logger.anyContains(tc.logged, "deadline exceeded"), "a tick's query ran out its own timeout")
		})
	}
}

// A store opened as the seeder opens it has no idx_height, CreateHeightIndex adds it with the
// definition a normal open gives it and no other index, and a second call changes nothing.
func TestCreateHeightIndexOnASeederStore(t *testing.T) {
	ctx := t.Context()

	indexes := func(s *SQL) map[string]string {
		rows, err := s.db.QueryContext(ctx, `SELECT indexname, indexdef FROM pg_indexes WHERE tablename = 'blocks'`)
		require.NoError(t, err)

		defer func() { _ = rows.Close() }()

		out := map[string]string{}

		for rows.Next() {
			var name, def string

			require.NoError(t, rows.Scan(&name, &def))

			out[name] = def
		}

		require.NoError(t, rows.Err())

		return out
	}

	open := func(seeder bool) *SQL {
		connStr, teardown, err := postgres.SetupTestPostgresContainer()
		test.SkipIfContainerUnavailable(t, err)
		require.NoError(t, err)
		t.Cleanup(func() { _ = teardown() })

		storeURL, err := url.Parse(connStr)
		require.NoError(t, err)

		if seeder {
			q := storeURL.Query()
			q.Set("seeder", "true")
			storeURL.RawQuery = q.Encode()
		}

		s, err := New(ulogger.TestLogger{}, storeURL, test.CreateBaseTestSettings(t))
		require.NoError(t, err)
		t.Cleanup(func() { _ = s.Close(ctx) })

		return s
	}

	normal := indexes(open(false))
	require.Contains(t, normal, "idx_height")

	s := open(true)
	before := indexes(s)
	require.NotContains(t, before, "idx_height", "the seeder's store skips the indexes")

	// A transaction writing blocks holds the build up, which gives up rather than keep the schema lock.
	writer, err := s.db.BeginTx(ctx, nil)
	require.NoError(t, err)

	defer func() { _ = writer.Rollback() }()

	_, err = writer.ExecContext(ctx, `LOCK TABLE blocks IN ROW EXCLUSIVE MODE`)
	require.NoError(t, err)

	bound := heightIndexTimeout
	heightIndexTimeout = 500 * time.Millisecond

	defer func() { heightIndexTimeout = bound }()

	require.ErrorContains(t, CreateHeightIndex(ctx, s.GetDB(), s.GetDBEngine()), "could not create idx_height index")
	require.NoError(t, writer.Rollback())

	heightIndexTimeout = bound

	require.NoError(t, CreateHeightIndex(ctx, s.GetDB(), s.GetDBEngine()))
	require.NoError(t, CreateHeightIndex(ctx, s.GetDB(), s.GetDBEngine()), "a second call")

	after := indexes(s)
	require.Equal(t, normal["idx_height"], after["idx_height"], "the definition a normal open creates")

	delete(after, "idx_height")
	require.Equal(t, before, after, "no other index is created")

	// SQLite creates the index when it opens, so there is nothing to do and no database is read.
	require.NoError(t, CreateHeightIndex(ctx, nil, util.Sqlite))
	require.ErrorContains(t, CreateHeightIndex(ctx, nil, util.Postgres), "no database handle")
}
