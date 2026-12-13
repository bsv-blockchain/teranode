package utxoset

import (
	"context"
	"flag"
	"fmt"
	"math"
	"net/url"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"text/tabwriter"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

// Capacity benchmarks: each operation is run at rising load until its throughput stops rising,
// and the result is the peak and what ran out at the peak.
//
// The other benchmarks in this package run fixed settings, and at those settings Postgres is
// mostly idle: the batch window, a single create connection or a cap of 16 flushes sets the rate,
// so two Postgres builds that differ only in how they queue on the WAL measure the same. These
// raise the workers, and in drain mode the batcher's concurrent flushes and the pool with them,
// until two steps in a row gain under CAPACITY_MIN_GAIN_PCT, or a step errors, or its p99 blows up:
// past CAPACITY_P99_LIMIT_MS, or CAPACITY_KNEE_P99_GROWTH times what it was two steps before, over
// two steps that each gained under CAPACITY_KNEE_GAIN_PCT. Each ramp starts a step or two below
// where the operation peaked on a 128-thread box, so it usually runs three to six steps.
//
// Each operation starts on an emptied schema. Its data is loaded untimed, topped up before a step
// only when that step could run short, and used by its steps in turn: a step starts where the one
// before it stopped, so later steps run on the rows the earlier ones left. Every step opens its
// own store at its pool and batcher settings, with every pool connection opened before it starts.
//
// They run only when UTXOSET_TEST_DSN names a server and UTXOSET_CAPACITY=1. Every operation
// drops and recreates the store's tables in the database UTXOSET_TEST_DSN names, as the rest of
// this package's tests do with that variable, so point it at a scratch database, never at one
// holding a node's UTXO set. A full run, all six operations, aims to finish within five minutes;
// the summary prints the time each operation took and the total:
//
//	UTXOSET_TEST_DSN='postgres://.../db' UTXOSET_CAPACITY=1 go test ./stores/utxo/utxoset/ \
//	  -run '^$' -bench '^BenchmarkCapacity$' -benchtime 1x -timeout 30m
//
// Add /^spend_and_create_single$ to the -bench pattern for one operation. Settings, all
// optional: CAPACITY_STEPS (comma list for every operation) or CAPACITY_STEPS_<OPERATION> (for
// one, such as CAPACITY_STEPS_SPEND_AND_CREATE_DRAIN), whose values are workers, or concurrent
// flushes in drain mode; CAPACITY_WARMUP_SECONDS (1); CAPACITY_DRAIN_WARMUP_SECONDS (3, the
// warmup in drain mode); CAPACITY_STEP_SECONDS (4, the measured window; raise it and the warmups
// for a longer, steadier run); CAPACITY_MIN_GAIN_PCT (5); CAPACITY_FLAT_STEPS
// (2); CAPACITY_P99_LIMIT_MS (2000); CAPACITY_KNEE_GAIN_PCT (10); CAPACITY_KNEE_P99_GROWTH (2.5);
// CAPACITY_POOL_MAX (1200; keep it under the server's max_connections less the setup store's own pool,
// which stays open beside each step's, and the sampler's one connection); CAPACITY_MAX_ITEMS
// (6000000 calls loaded per operation at most; the Get and SetMinedMulti populations below are
// set on their own and not counted); CAPACITY_DRAIN_BATCH (500);
// CAPACITY_DRAIN_WORKERS_PER_FLUSH (8); CAPACITY_SET_MINED_BATCH (1024);
// CAPACITY_SET_MINED_POPULATION (500000); CAPACITY_GET_POPULATION (200000);
// CAPACITY_CHECKPOINT_EVERY_STEP (1; 0 checkpoints once per operation instead, which is faster
// but gave lower write-heavy peaks in trial runs); and
// CAPACITY_SERVER_CPU_STAT, the path to the server's cgroup v2 cpu.stat, which adds the
// server's own CPU to the evidence when the client can read it.

const capacityEnv = "UTXOSET_CAPACITY"

// capacityStride is a step near 7919 that shares no factor with pop, so reading index i*stride%pop
// for i from 0 to pop-1 visits every entry once while spreading consecutive reads apart.
func capacityStride(pop int64) int64 {
	gcd := func(a, b int64) int64 {
		for b != 0 {
			a, b = b, a%b
		}

		return a
	}

	stride := int64(7919)
	for gcd(stride, pop) != 1 {
		stride++
	}

	return stride
}

// capacityConfig is every knob of a capacity run, read once from the environment.
type capacityConfig struct {
	warmup, measure      time.Duration
	drainWarmup          time.Duration
	minGainPct           float64
	flatSteps            int
	p99Limit             time.Duration
	kneeGainPct          float64
	kneeP99Growth        float64
	poolMax              int
	maxItems             int
	drainBatch           int
	drainWorkersPerFlush int
	setMinedBatch        int
	getPopulation        int
	setMinedPopulation   int
	checkpointEveryStep  bool
	serverCPUStat        string
}

func loadCapacityConfig() capacityConfig {
	return capacityConfig{
		warmup:               time.Duration(capEnvInt("CAPACITY_WARMUP_SECONDS", 1)) * time.Second,
		measure:              time.Duration(capEnvInt("CAPACITY_STEP_SECONDS", 4)) * time.Second,
		drainWarmup:          time.Duration(capEnvInt("CAPACITY_DRAIN_WARMUP_SECONDS", 3)) * time.Second,
		minGainPct:           capEnvFloat("CAPACITY_MIN_GAIN_PCT", 5),
		flatSteps:            capEnvInt("CAPACITY_FLAT_STEPS", 2),
		p99Limit:             time.Duration(capEnvInt("CAPACITY_P99_LIMIT_MS", 2000)) * time.Millisecond,
		kneeGainPct:          capEnvFloat("CAPACITY_KNEE_GAIN_PCT", 10),
		kneeP99Growth:        capEnvFloat("CAPACITY_KNEE_P99_GROWTH", 2.5),
		poolMax:              capEnvInt("CAPACITY_POOL_MAX", 1200),
		maxItems:             capEnvInt("CAPACITY_MAX_ITEMS", 6_000_000),
		drainBatch:           capEnvInt("CAPACITY_DRAIN_BATCH", 500),
		drainWorkersPerFlush: capEnvInt("CAPACITY_DRAIN_WORKERS_PER_FLUSH", 8),
		setMinedBatch:        capEnvInt("CAPACITY_SET_MINED_BATCH", 1024),
		getPopulation:        capEnvInt("CAPACITY_GET_POPULATION", 200_000),
		setMinedPopulation:   capEnvInt("CAPACITY_SET_MINED_POPULATION", 500_000),
		checkpointEveryStep:  os.Getenv("CAPACITY_CHECKPOINT_EVERY_STEP") != "0",
		serverCPUStat:        os.Getenv("CAPACITY_SERVER_CPU_STAT"),
	}
}

func capEnvInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil && v > 0 {
		return v
	}

	return def
}

func capEnvFloat(name string, def float64) float64 {
	if v, err := strconv.ParseFloat(os.Getenv(name), 64); err == nil && v > 0 {
		return v
	}

	return def
}

func capEnvSteps(name string, def []int) []int {
	raw := os.Getenv(name)
	if raw == "" {
		return def
	}

	var steps []int

	for _, f := range strings.Split(raw, ",") {
		if v, err := strconv.Atoi(strings.TrimSpace(f)); err == nil && v > 0 {
			steps = append(steps, v)
		}
	}

	if len(steps) == 0 {
		return def
	}

	return steps
}

// capacityWork is the calls a step can make: call(i) runs the i-th, each worth perCall
// transactions. The step starts at first and may use calls up to n.
type capacityWork struct {
	first, n int64
	perCall  int
	call     func(ctx context.Context, i int64) error
}

// capacitySource is one operation's data, loaded untimed and used by every step of its ramp in
// turn: a step starts where the step before it stopped. grow loads calls more through the
// setup store; call runs the i-th through the store of the step under way.
type capacitySource struct {
	n    func() int64
	grow func(b *testing.B, s *Store, ctx context.Context, calls int)
	call func(ctx context.Context, s *Store, i int64) error
}

// capacityOp is one operation under test and how its load is raised.
type capacityOp struct {
	name    string
	about   string
	batched bool  // drain mode: a step's value is concurrent flushes, not workers
	steps   []int // default ramp
	perCall int   // transactions per call
	// guessRate is transactions a second per worker at the first step, used only to size the
	// data loaded before it; later steps are sized from the step before.
	guessRate float64
	tune      func(st *settings.Settings, flushes int)
	source    func() *capacitySource
}

// shape gives a step's workers, concurrent flushes and pool size for its ramp value.
func (op capacityOp) shape(cfg capacityConfig, level int) (workers, flushes, pool int) {
	if op.batched {
		flushes = level
		workers = level * cfg.drainWorkersPerFlush
		pool = level + max(4, level/8)
	} else {
		workers = level
		pool = level
	}

	return workers, flushes, min(pool, cfg.poolMax)
}

// capacitySingleTune pins every batcher that could shape the result off, so each call is its
// own database transaction whatever settings.conf the binary finds.
func capacitySingleTune(st *settings.Settings, _ int) {
	st.UtxoStore.StoreBatcherSize = 1
	st.UtxoStore.GetBatcherSize = 1
	st.BatcherDrainMode = false
}

// capacityChildSource spends one-output parents loaded in advance: SpendAndCreate of a child
// with one output when withOutput is set, a spend alone otherwise.
func capacityChildSource(withOutput bool) func() *capacitySource {
	return func() *capacitySource {
		var children []*bt.Tx

		return &capacitySource{
			n: func() int64 { return int64(len(children)) },
			grow: func(b *testing.B, s *Store, ctx context.Context, calls int) {
				children = append(children, capacityChildren(capacityParents(b, s, ctx, calls), withOutput)...)
			},
			call: func(ctx context.Context, s *Store, i int64) error {
				if withOutput {
					_, _, err := s.SpendAndCreate(ctx, children[i], 700_001)
					return err
				}

				_, err := spendOnly(ctx, s, children[i], 700_001)

				return err
			},
		}
	}
}

func capacityOps(cfg capacityConfig) []capacityOp {
	return []capacityOp{
		{
			name:      "spend_and_create_single",
			about:     "SpendAndCreate, one database transaction per call (store batcher size 1); pool = workers",
			steps:     []int{128, 256, 512, 1024},
			perCall:   1,
			guessRate: 200,
			tune:      capacitySingleTune,
			source:    capacityChildSource(true),
		},
		{
			name: "spend_and_create_drain",
			about: fmt.Sprintf("SpendAndCreate through the drain-mode batcher, batch size %d, background flushes; "+
				"step value = concurrent flushes (BatcherMaxConcurrent), workers = %d per flush, pool = flushes + max(4, flushes/8)",
				cfg.drainBatch, cfg.drainWorkersPerFlush),
			batched:   true,
			steps:     []int{64, 128, 256, 512, 1024},
			perCall:   1,
			guessRate: 100,
			tune: func(st *settings.Settings, flushes int) {
				capacitySingleTune(st, flushes)
				st.UtxoStore.StoreBatcherSize = cfg.drainBatch
				st.UtxoStore.StoreBatcherDurationMillis = 25
				st.UtxoStore.StoreBatcherDrainMode = true
				st.UtxoStore.StoreBatcherGreedyAccumulate = false
				st.UtxoStore.BatcherMaxConcurrent = flushes
				st.BatcherBackground = true
			},
			source: capacityChildSource(true),
		},
		{
			name:      "create",
			about:     "Create of a one-output transaction, one database transaction per call; pool = workers",
			steps:     []int{128, 256, 512, 1024},
			perCall:   1,
			guessRate: 300,
			tune:      capacitySingleTune,
			source: func() *capacitySource {
				var txs []*bt.Tx

				return &capacitySource{
					n: func() int64 { return int64(len(txs)) },
					grow: func(_ *testing.B, _ *Store, _ context.Context, calls int) {
						for range calls {
							txs = append(txs, benchTx(1))
						}
					},
					call: func(ctx context.Context, s *Store, i int64) error {
						_, err := s.Create(ctx, txs[i], 700_000)
						return err
					},
				}
			},
		},
		{
			name:      "spend",
			about:     "Spend of one output (SpendAndCreate with WithSpendOnly), one database transaction per call; pool = workers",
			steps:     []int{128, 256, 512, 1024},
			perCall:   1,
			guessRate: 500,
			tune:      capacitySingleTune,
			source:    capacityChildSource(false),
		},
		{
			name: "get",
			about: fmt.Sprintf("Get of a stored transaction, picked in turn from %d stored, get batcher off; pool = workers",
				cfg.getPopulation),
			steps:     []int{256, 512, 1024},
			perCall:   1,
			guessRate: 600,
			tune:      capacitySingleTune,
			source: func() *capacitySource {
				var (
					hashes []*chainhash.Hash
					stride int64
				)

				return &capacitySource{
					// Reads repeat over one population: none is used up.
					n: func() int64 {
						if len(hashes) == 0 {
							return 0
						}

						return math.MaxInt64
					},
					grow: func(b *testing.B, s *Store, ctx context.Context, _ int) {
						for _, p := range capacityParents(b, s, ctx, cfg.getPopulation) {
							hashes = append(hashes, p.TxIDChainHash())
						}

						stride = capacityStride(int64(len(hashes)))
					},
					call: func(ctx context.Context, s *Store, i int64) error {
						pop := int64(len(hashes))
						h := hashes[(i%pop)*stride%pop]

						meta, err := s.Get(ctx, h)
						if err == nil && meta == nil {
							return errors.NewProcessingError("no metadata returned for stored transaction %s", h)
						}

						return err
					},
				}
			},
		},
		{
			name: "set_mined",
			about: fmt.Sprintf("SetMinedMulti of %d transactions per call, on the longest chain, over %d stored transactions, "+
				"each pass over them in a new block at the same height; pool = workers; tx/s counts transactions",
				cfg.setMinedBatch, cfg.setMinedPopulation),
			steps:     []int{32, 64, 128, 256},
			perCall:   cfg.setMinedBatch,
			guessRate: 12_000,
			tune:      capacitySingleTune,
			source: func() *capacitySource {
				var hashes []*chainhash.Hash

				batch := int64(cfg.setMinedBatch)

				return &capacitySource{
					// Loading a transaction per mark would take minutes at this rate, so the
					// marks go round one population, each pass recording another block.
					n: func() int64 {
						if len(hashes) == 0 {
							return 0
						}

						return math.MaxInt64
					},
					grow: func(b *testing.B, s *Store, ctx context.Context, _ int) {
						pop := max(cfg.setMinedPopulation/cfg.setMinedBatch, 1) * cfg.setMinedBatch
						for _, p := range capacityParents(b, s, ctx, pop) {
							hashes = append(hashes, p.TxIDChainHash())
						}
					},
					call: func(ctx context.Context, s *Store, i int64) error {
						batches := int64(len(hashes)) / batch
						k, pass := i%batches, i/batches
						info := utxo.MinedBlockInfo{BlockID: uint32(1 + pass), BlockHeight: 700_001, OnLongestChain: true} //nolint:gosec // passes stay far below 2^32

						_, err := s.SetMinedMulti(ctx, hashes[k*batch:(k+1)*batch], info)

						return err
					},
				}
			},
		},
	}
}

// capacityParents stores n one-output transactions through the create statement in batches of
// a thousand from 64 goroutines: untimed setup, as fast as the store can take it.
func capacityParents(b *testing.B, s *Store, ctx context.Context, n int) []*bt.Tx {
	b.Helper()

	require.NoError(b, s.ensureTxBodyPartition(ctx, 700_000))

	const chunk = 1000

	parents := make([]*bt.Tx, n)

	var (
		wg   sync.WaitGroup
		next atomic.Int64
		bad  atomic.Value
	)

	for g := 0; g < 64; g++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for {
				lo := int(next.Add(1)-1) * chunk
				if lo >= n || bad.Load() != nil {
					return
				}

				hi := min(lo+chunk, n)
				batch := make([]*createItem, hi-lo)

				for j := range batch {
					parents[lo+j] = benchTx(1)
					batch[j] = &createItem{tx: parents[lo+j], blockHeight: 700_000,
						options: &utxo.CreateOptions{}, done: make(chan createResult, 1)}
				}

				s.sendCreateBatch(batch)

				for _, it := range batch {
					if res := <-it.done; res.err != nil {
						bad.Store(res.err.Error()) // one concrete type, or a second failure panics
					}
				}
			}
		}()
	}

	wg.Wait()

	if v := bad.Load(); v != nil {
		b.Fatalf("capacity setup create: %v", v)
	}

	return parents
}

// capacityChildren builds one child per parent spending its only output, with one output of its
// own when withOutput is set.
func capacityChildren(parents []*bt.Tx, withOutput bool) []*bt.Tx {
	children := make([]*bt.Tx, len(parents))

	for i, parent := range parents {
		child := bt.NewTx()
		_ = child.FromUTXOs(&bt.UTXO{
			TxIDHash: parent.TxIDChainHash(), Vout: 0,
			LockingScript: parent.Outputs[0].LockingScript,
			Satoshis:      parent.Outputs[0].Satoshis,
		})

		if withOutput {
			child.AddOutput(&bt.Output{Satoshis: 1_000, LockingScript: parent.Outputs[0].LockingScript})
		}

		children[i] = child
	}

	return children
}

// Wait buckets: what each sampled backend was doing, grouped into the limits a step can name.
const (
	bucketCPU      = "cpu"        // running: no wait event
	bucketWALIns   = "wal_insert" // copying its record into the WAL, or waiting for copies to finish
	bucketWALFlush = "wal_flush"  // waiting for WAL to be written and fsynced, usually its commit
	bucketLocks    = "locks"      // heavyweight row, transaction or relation locks, or a page (buffer) lock
	bucketReads    = "reads"      // reading a data page from disk
	bucketClient   = "client"     // waiting on the Go side: idle in transaction or ClientRead
	bucketOther    = "other"
)

var capacityBuckets = []string{bucketCPU, bucketWALIns, bucketWALFlush, bucketLocks, bucketReads, bucketClient, bucketOther}

// capacityWaitBucket places one sampled "type/event" (or "CPU/running", or
// "Client/idle-in-transaction") into a bucket. Stock Postgres and the WAL-lock fork name their
// WAL waits differently, so the WAL names match on substrings.
func capacityWaitBucket(ev string) string {
	typ, name, _ := strings.Cut(ev, "/")
	lower := strings.ToLower(name)

	switch {
	case typ == "CPU":
		return bucketCPU
	case typ == "Client":
		return bucketClient
	case strings.Contains(lower, "walinsert"):
		return bucketWALIns
	case strings.Contains(lower, "walwrite"), strings.Contains(lower, "walflush"), strings.Contains(lower, "walsync"),
		strings.Contains(lower, "walbufmapping"):
		return bucketWALFlush
	case typ == "Lock", typ == "Buffer", typ == "BufferPin",
		lower == "buffercontent", lower == "buffermapping", lower == "lockmanager", lower == "lock_manager":
		return bucketLocks
	case typ == "IO" && strings.HasPrefix(lower, "datafile"):
		return bucketReads
	default:
		return bucketOther
	}
}

// capacityStep is everything one step measured.
type capacityStep struct {
	Level, Workers, Flushes, Pool int
	Items                         int64 // prepared calls
	TxPerSec                      float64
	P50, P99                      time.Duration
	Calls, Errors                 int64
	FirstErr                      string
	Window                        time.Duration
	RanDry                        bool
	Samples                       int   // wait-event samples taken over the window
	SampleFailures                int   // wait-event samples whose query failed
	Used                          int64 // calls handed out, the ones in the warmup included
	LoadTime, StepTime            time.Duration
	CheckpointTime, OpenTime      time.Duration
	BusyConns                     float64 // mean acquired pool connections, client side
	Backends                      float64 // mean sampled server backends active or idle in transaction
	Buckets                       map[string]float64
	TopWaits                      string
	WALRecPerSec, WALBytesPerSec  float64
	FsyncPerSec                   float64
	ClientCores                   float64
	ServerCores                   float64 // -1 when CAPACITY_SERVER_CPU_STAT is not set
	HostCores                     float64 // -1 when /proc/stat cannot be read
	HostCPUs                      int
}

// capacitySnap is one reading of every counter a step takes a difference of.
type capacitySnap struct {
	at                 time.Time
	walRecords, walLSN int64
	fsyncs             int64
	client             time.Duration
	serverUsec         int64
	hostBusy, hostCPUs int64
	serverOK, hostOK   bool
	walOK, fsyncOK     bool
}

// capacitySampler reads the server's counters and wait events on a connection of its own, outside
// the store's pool, so sampling neither takes nor waits for one of the connections under test.
type capacitySampler struct {
	conn     *pgx.Conn
	cpuStat  string
	fsyncSQL string // the one query for WAL fsyncs, chosen when the sampler opens; empty when none works
	samples  int
	failed   int // samples whose query failed
	events   map[string]float64
	busySum  float64
	backends float64
}

func newCapacitySampler(ctx context.Context, dsn, cpuStat string) (*capacitySampler, error) {
	u, err := url.Parse(dsn)
	if err != nil {
		return nil, err
	}

	// pgx.Connect would send pool settings to the server as runtime parameters.
	q := u.Query()
	for k := range q {
		if strings.HasPrefix(k, "pool_") || k == "seeding" {
			q.Del(k)
		}
	}

	u.RawQuery = q.Encode()

	conn, err := pgx.Connect(ctx, u.String())
	if err != nil {
		return nil, err
	}

	return &capacitySampler{conn: conn, cpuStat: cpuStat, events: map[string]float64{}, fsyncSQL: capacityFsyncSource(ctx, conn)}, nil
}

const (
	capacityFsyncIO  = "SELECT coalesce(sum(fsyncs), 0)::bigint FROM pg_stat_io WHERE object = 'wal'"
	capacityFsyncWAL = "SELECT wal_sync FROM pg_stat_wal"
)

// capacityFsyncSource picks where WAL fsyncs are read, once, so both snapshots of a step read the
// same counter. pg_stat_io has WAL rows from Postgres 18 on; before that, pg_stat_wal.wal_sync.
func capacityFsyncSource(ctx context.Context, conn *pgx.Conn) string {
	var rows int64
	if conn.QueryRow(ctx, "SELECT count(*) FROM pg_stat_io WHERE object = 'wal'").Scan(&rows) == nil && rows > 0 {
		return capacityFsyncIO
	}

	var syncs int64
	if conn.QueryRow(ctx, capacityFsyncWAL).Scan(&syncs) == nil {
		return capacityFsyncWAL
	}

	return ""
}

func (cs *capacitySampler) snapshot(ctx context.Context) capacitySnap {
	snap := capacitySnap{at: time.Now(), client: processCPU()}

	snap.walOK = cs.conn.QueryRow(ctx, `SELECT (SELECT wal_records FROM pg_stat_wal),
	                                  (pg_current_wal_lsn() - '0/0'::pg_lsn)::bigint`).Scan(&snap.walRecords, &snap.walLSN) == nil

	if cs.fsyncSQL != "" {
		snap.fsyncOK = cs.conn.QueryRow(ctx, cs.fsyncSQL).Scan(&snap.fsyncs) == nil
	}

	snap.serverUsec, snap.serverOK = cgroupUsageUsec(cs.cpuStat)
	snap.hostBusy, snap.hostCPUs, snap.hostOK = hostCPUJiffies()

	return snap
}

// sample records one reading of every client backend's wait event, and the pool's busy count.
func (cs *capacitySampler) sample(ctx context.Context, busy int32) {
	rows, err := cs.conn.Query(ctx, `
		SELECT CASE WHEN state = 'idle in transaction' THEN 'Client/idle-in-transaction'
		            ELSE coalesce(wait_event_type, 'CPU') || '/' || coalesce(wait_event, 'running') END,
		       count(*)
		  FROM pg_stat_activity
		 WHERE backend_type = 'client backend'
		   AND datname = current_database()
		   AND pid <> pg_backend_pid()
		   AND state IN ('active', 'idle in transaction')
		 GROUP BY 1`)
	if err != nil {
		cs.failed++
		return
	}
	defer rows.Close()

	// A query that fails partway adds nothing: its rows are merged only once all of them arrived.
	got := map[string]float64{}

	for rows.Next() {
		var (
			ev string
			n  int64
		)

		if rows.Scan(&ev, &n) == nil {
			got[ev] += float64(n)
		}
	}

	if rows.Err() != nil {
		cs.failed++
		return
	}

	for ev, n := range got {
		cs.events[ev] += n
		cs.backends += n
	}

	cs.samples++
	cs.busySum += float64(busy)
}

// processCPU is the user plus system CPU this process has used.
func processCPU() time.Duration {
	var ru syscall.Rusage
	if syscall.Getrusage(syscall.RUSAGE_SELF, &ru) != nil {
		return 0
	}

	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

// cgroupUsageUsec reads usage_usec from a cgroup v2 cpu.stat file.
func cgroupUsageUsec(path string) (int64, bool) {
	if path == "" {
		return 0, false
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}

	for _, line := range strings.Split(string(data), "\n") {
		if v, ok := strings.CutPrefix(line, "usage_usec "); ok {
			n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
			return n, err == nil
		}
	}

	return 0, false
}

// hostCPUJiffies reads the whole machine's busy time and CPU count from /proc/stat (Linux only;
// /proc/stat is not namespaced, so inside a container it still describes the host).
func hostCPUJiffies() (busy, cpus int64, ok bool) {
	data, err := os.ReadFile("/proc/stat")
	if err != nil {
		return 0, 0, false
	}

	for _, line := range strings.Split(string(data), "\n") {
		f := strings.Fields(line)
		if len(f) < 9 || !strings.HasPrefix(f[0], "cpu") {
			continue
		}

		if f[0] != "cpu" {
			cpus++
			continue
		}

		// user nice system idle iowait irq softirq steal: everything but idle and iowait is busy.
		for i, v := range f[1:9] {
			if i == 3 || i == 4 {
				continue
			}

			n, _ := strconv.ParseInt(v, 10, 64)
			busy += n
		}
	}

	return busy, cpus, cpus > 0
}

// BenchmarkCapacity ramps each operation until its throughput stops rising; see the comment at
// the top of this file.
func BenchmarkCapacity(b *testing.B) {
	if os.Getenv(capacityEnv) != "1" || os.Getenv(externalDSNEnv) == "" {
		b.Skipf("capacity benchmarks run only with %s=1 and %s set", capacityEnv, externalDSNEnv)
	}

	cfg := loadCapacityConfig()
	header := capacityServerHeader(b, cfg)

	var (
		tables []string
		spent  []string
		start  = time.Now()
	)

	for _, op := range capacityOps(cfg) {
		b.Run(op.name, func(b *testing.B) {
			table, took, _ := runCapacityOp(b, cfg, op)
			tables = append(tables, table)
			spent = append(spent, fmt.Sprintf("%s %v", op.name, took.Round(100*time.Millisecond)))
		})
	}

	fmt.Print("\n" + header + "\n" + strings.Join(tables, "\n") +
		fmt.Sprintf("\nTotal: %v (%s).\n", time.Since(start).Round(100*time.Millisecond), strings.Join(spent, ", ")))
}

// capacityServerHeader describes the server and client the run measured.
func capacityServerHeader(b *testing.B, cfg capacityConfig) string {
	b.Helper()

	ctx := context.Background()

	cs, err := newCapacitySampler(ctx, os.Getenv(externalDSNEnv), "")
	require.NoError(b, err)

	defer func() { _ = cs.conn.Close(ctx) }()

	var parts []string

	for _, name := range []string{"server_version", "max_connections", "shared_buffers", "synchronous_commit",
		"full_page_writes", "wal_compression", "data_checksums", "wal_buffers"} {
		var v string
		if cs.conn.QueryRow(ctx, "SELECT current_setting($1)", name).Scan(&v) == nil {
			parts = append(parts, name+"="+v)
		}
	}

	_, hostCPUs, _ := hostCPUJiffies()

	return fmt.Sprintf("Capacity run: %s\nClient: GOMAXPROCS=%d, host CPUs %d. Steps: %v warmup, %v measured; stop after %d steps under %.0f%% gain, on any error, or p99 over %v.\n",
		strings.Join(parts, " "), runtime.GOMAXPROCS(0), hostCPUs, cfg.warmup, cfg.measure, cfg.flatSteps, cfg.minGainPct, cfg.p99Limit)
}

// capacityTimes is where an operation's wall time went.
type capacityTimes struct {
	load, steps, checkpoints, opens, total time.Duration
}

// runCapacityOp ramps one operation on one schema, reset when the operation starts, and returns
// its table. Its data is loaded through a setup store that stays open for the whole ramp.
func runCapacityOp(b *testing.B, cfg capacityConfig, op capacityOp) (string, time.Duration, []capacityStep) {
	opStart := time.Now()

	// The drain batcher runs about a tenth slower over the first seconds of a fresh store, so it
	// warms up longer than the per-call operations, which settle within a second.
	if op.batched {
		cfg.warmup = cfg.drainWarmup
	}

	steps := capEnvSteps("CAPACITY_STEPS_"+strings.ToUpper(op.name), capEnvSteps("CAPACITY_STEPS", op.steps))

	setup, ctx := benchStoreWith(b, nil)

	// benchStoreWith drops only some tables; tx_mined and the other side tables survive it.
	wipe(b, setup, ctx)

	var (
		src        = op.source()
		cursor     int64
		results    []capacityStep
		stopReason = "the step list ended"
		listEnded  = true
		prevRate   float64
		times      capacityTimes
	)

	for k, level := range steps {
		workers, _, _ := op.shape(cfg, level)

		hint := float64(workers) * op.guessRate
		if prevRate > 0 {
			hint = prevRate * 1.8 // the next step doubles the load, which at most nearly doubles the rate
		}

		need := max(int(hint*(cfg.warmup+cfg.measure).Seconds()*1.2)/op.perCall, 1000/op.perCall+1)

		var res capacityStep

		name := fmt.Sprintf("step%02d_workers%d", k+1, workers)
		if op.batched {
			name = fmt.Sprintf("step%02d_flushes%d", k+1, level)
		}

		ok := b.Run(name, func(b *testing.B) {
			res, cursor = runCapacityStep(b, cfg, op, level, src, setup, ctx, cursor, need)
			b.ReportMetric(res.TxPerSec, "tx/s")
			b.ReportMetric(float64(res.P50.Microseconds())/1000, "p50_ms")
			b.ReportMetric(float64(res.P99.Microseconds())/1000, "p99_ms")
			b.ReportMetric(res.BusyConns, "busy_conns")

			if res.WALRecPerSec >= 0 {
				b.ReportMetric(res.WALRecPerSec, "walrec/s")
			}

			if res.FsyncPerSec >= 0 {
				b.ReportMetric(res.FsyncPerSec, "walfsync/s")
			}

			b.ReportMetric(res.ClientCores, "client_cores")
		})

		times.load += res.LoadTime
		times.steps += res.StepTime
		times.checkpoints += res.CheckpointTime
		times.opens += res.OpenTime

		if !ok || res.Workers == 0 {
			stopReason, listEnded = "the step failed", false
			break
		}

		results = append(results, res)
		fmt.Fprintf(os.Stderr, "capacity %s %s: %.0f tx/s p99 %v busy %.0f backends %.0f %s\n",
			op.name, name, res.TxPerSec, res.P99, res.BusyConns, res.Backends, res.TopWaits)

		if stop, why := capacityShouldStop(results, cfg); stop {
			stopReason, listEnded = why, false
			break
		}

		prevRate = res.TxPerSec
	}

	times.total = time.Since(opStart)

	if len(results) == 0 {
		return fmt.Sprintf("== %s: no step completed\n", op.name), times.total, results
	}

	peak := capacityPeak(results, cfg.measure/2)
	if peak < 0 {
		return capacityTable(op, results, peak, "none", "no step ran without errors over at least half a measured window; first error: "+results[0].FirstErr, stopReason, times), times.total, results
	}

	limit, evidence := nameCapacityLimit(op, results, peak, listEnded, runtime.GOMAXPROCS(0), cfg.measure/2)
	p := results[peak]

	b.Run("peak", func(b *testing.B) {
		b.ReportMetric(p.TxPerSec, "peak_tx/s")
		b.ReportMetric(float64(p.Workers), "peak_workers")
		b.ReportMetric(float64(p.Flushes), "peak_flushes")
		b.ReportMetric(float64(p.P99.Microseconds())/1000, "peak_p99_ms")

		if p.WALRecPerSec >= 0 {
			b.ReportMetric(p.WALRecPerSec, "peak_walrec/s")
		}
	})

	return capacityTable(op, results, peak, limit, evidence, stopReason, times), times.total, results
}

// runCapacityStep tops the operation's data up to need calls past first through the setup store,
// opens a store at the step's pool and batcher settings on the same schema, and measures from
// first. It returns the step and where the next step starts. A step that runs out of data with
// under half its window measured is run again with three times as much, up to CAPACITY_MAX_ITEMS.
func runCapacityStep(b *testing.B, cfg capacityConfig, op capacityOp, level int, src *capacitySource,
	setup *Store, ctx context.Context, first int64, need int) (capacityStep, int64) {
	b.Helper()

	workers, flushes, pool := op.shape(cfg, level)
	maxCalls := int64(max(cfg.maxItems/op.perCall, 1))

	var (
		res                           capacityStep
		load, step, checkpoint, opens time.Duration
	)

	for attempt := 0; ; attempt++ {
		if have := src.n() - first; have < int64(need) && src.n() < maxCalls {
			t := time.Now()
			src.grow(b, setup, ctx, int(min(int64(need)-have, maxCalls-src.n())))
			load += time.Since(t)
		}

		t := time.Now()
		s := capacityOpenStore(b, ctx, pool, func(st *settings.Settings) { op.tune(st, flushes) })
		opens += time.Since(t)

		// By default every step starts with the dirty pages of the load and the steps before it
		// written, so each measures its own full-page images.
		if cfg.checkpointEveryStep || (first == 0 && attempt == 0) {
			t = time.Now()
			_, err := s.pool.Exec(ctx, "CHECKPOINT")
			require.NoError(b, err, "CHECKPOINT needs a superuser or the pg_checkpoint role")
			checkpoint += time.Since(t)
		}

		t = time.Now()
		res = measureCapacityStep(b, cfg, s, ctx, capacityWork{first: first, n: src.n(), perCall: op.perCall,
			call: func(ctx context.Context, i int64) error { return src.call(ctx, s, i) }}, workers)
		step += time.Since(t)

		t = time.Now()
		require.NoError(b, s.Close(ctx))
		opens += time.Since(t)

		first += res.Used

		if !capacityRetryDry(res, cfg, int(min(src.n(), maxCalls)), int(maxCalls), attempt) {
			break
		}

		need *= 3
	}

	res.Level, res.Workers, res.Flushes, res.Pool = level, workers, flushes, pool
	res.LoadTime, res.StepTime, res.CheckpointTime, res.OpenTime = load, step, checkpoint, opens

	return res, first
}

// capacityOpenStore opens a store on the schema already in place, with a pool of size pool, and
// opens every pool connection before returning, so a step does not spend its warmup connecting.
func capacityOpenStore(b *testing.B, ctx context.Context, pool int, tune func(*settings.Settings)) *Store {
	b.Helper()

	u, err := url.Parse(testDSN(b))
	require.NoError(b, err)

	q := u.Query()
	q.Set("pool_max_conns", strconv.Itoa(pool))
	u.RawQuery = q.Encode()

	st := settings.NewSettings()
	tune(st)

	s, err := New(ctx, ulogger.TestLogger{}, st, u)
	require.NoError(b, err)

	conns := make([]*pgxpool.Conn, pool)

	var (
		wg   sync.WaitGroup
		errs atomic.Value
	)

	for i := range conns {
		wg.Add(1)

		go func(i int) {
			defer wg.Done()

			c, err := s.pool.Acquire(ctx)
			if err != nil {
				errs.CompareAndSwap(nil, err.Error()) // one concrete type, or a second failure panics
				return
			}

			conns[i] = c
		}(i)
	}

	wg.Wait()

	for _, c := range conns {
		if c != nil {
			c.Release()
		}
	}

	if v := errs.Load(); v != nil {
		_ = s.Close(ctx)
		b.Fatalf("opening %d pool connections: %v", pool, v)
	}

	return s
}

// capacityRetryDry says whether a step is prepared again with more data: it ran out with under
// half its window measured, more data is allowed, and it had no errors, which must reach the ramp.
func capacityRetryDry(res capacityStep, cfg capacityConfig, calls, maxCalls, attempt int) bool {
	return res.Errors == 0 && res.RanDry && res.Window < cfg.measure/2 && calls < maxCalls && attempt < 2
}

type capacityOpTime struct{ start, end int64 }

// capacityWindowEnd is the end of a step's measured window: measEnd, or when the data ran out
// (dryAt, 0 if it never did), the moment the last call handed out finished, so the calls still
// running when a worker found nothing left still count.
func capacityWindowEnd(times [][]capacityOpTime, measEnd time.Time, dryAt int64) time.Time {
	if dryAt == 0 || !time.Unix(0, dryAt).Before(measEnd) {
		return measEnd
	}

	end := time.Unix(0, dryAt)

	for _, ts := range times {
		if n := len(ts); n > 0 && time.Unix(0, ts[n-1].end).After(end) {
			end = time.Unix(0, ts[n-1].end)
		}
	}

	if end.After(measEnd) {
		return measEnd
	}

	return end
}

// capacityLatencies picks the calls that count for a step whose window runs from warmEnd to end.
// Throughput counts every call that finished inside the window, wherever it started. Latency takes
// every call that started in the window, the ones still running at its end included, so a queue
// that builds up late in the window still shows in p99.
func capacityLatencies(times [][]capacityOpTime, warmEnd, end time.Time) (lats []int64, done int64) {
	for _, ts := range times {
		for _, t := range ts {
			if t.end > warmEnd.UnixNano() && t.end <= end.UnixNano() {
				done++
			}

			if t.start < warmEnd.UnixNano() || t.start >= end.UnixNano() {
				continue
			}

			lats = append(lats, t.end-t.start)
		}
	}

	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })

	return lats, done
}

// measureCapacityStep runs workers over work for the warmup and the measured window. Workers stop
// starting calls at the window's end and finish the ones they hold.
func measureCapacityStep(b *testing.B, cfg capacityConfig, s *Store, ctx context.Context, work capacityWork, workers int) capacityStep {
	b.Helper()

	cs, err := newCapacitySampler(ctx, testDSN(b), cfg.serverCPUStat)
	require.NoError(b, err)

	defer func() { _ = cs.conn.Close(ctx) }()

	start := time.Now()
	warmEnd := start.Add(cfg.warmup)
	measEnd := warmEnd.Add(cfg.measure)

	var (
		wg       sync.WaitGroup
		next     atomic.Int64
		errs     atomic.Int64
		firstErr atomic.Value
		dryAt    atomic.Int64
		times    = make([][]capacityOpTime, workers)
	)

	next.Store(work.first - 1)

	b.ResetTimer()

	for w := 0; w < workers; w++ {
		wg.Add(1)

		go func(w int) {
			defer wg.Done()

			for {
				t0 := time.Now()
				if !t0.Before(measEnd) {
					return
				}

				i := next.Add(1)
				if i >= work.n {
					dryAt.CompareAndSwap(0, t0.UnixNano())
					return
				}

				if err := work.call(ctx, i); err != nil {
					errs.Add(1)
					firstErr.CompareAndSwap(nil, err.Error())

					return
				}

				// Warmup calls are kept too: one that finishes inside the window counts toward
				// throughput, and one still running when the data runs out extends the window.
				times[w] = append(times[w], capacityOpTime{start: t0.UnixNano(), end: time.Now().UnixNano()})
			}
		}(w)
	}

	// The sampler covers the measured window, or up to the moment the data ran out.
	time.Sleep(time.Until(warmEnd))

	before := cs.snapshot(ctx)
	tick := time.NewTicker(250 * time.Millisecond)

	// Sampling runs to the window's end, or, when the data runs out, until the last worker has
	// finished its call, so the counters cover the same span as the calls counted.
	workersDone := make(chan struct{})

	go func() {
		wg.Wait()
		close(workersDone)
	}()

sampling:
	for {
		select {
		case <-workersDone:
			break sampling
		case now := <-tick.C:
			if !now.Before(measEnd) {
				break sampling
			}

			cs.sample(ctx, s.pool.Stat().AcquiredConns())
		}
	}

	tick.Stop()

	after := cs.snapshot(ctx)

	wg.Wait()
	b.StopTimer()

	end := capacityWindowEnd(times, measEnd, dryAt.Load())

	res := capacityStep{Errors: errs.Load(), RanDry: dryAt.Load() != 0, Buckets: map[string]float64{},
		WALRecPerSec: -1, WALBytesPerSec: -1, FsyncPerSec: -1, ServerCores: -1, HostCores: -1}

	if v, ok := firstErr.Load().(string); ok {
		res.FirstErr = v
	}

	res.Used = min(next.Load()+1, work.n) - work.first

	lats, done := capacityLatencies(times, warmEnd, end)

	res.Window = end.Sub(warmEnd)
	res.Calls = done

	if res.Window > 0 {
		res.TxPerSec = float64(res.Calls) * float64(work.perCall) / res.Window.Seconds()
	}

	if len(lats) > 0 {
		res.P50 = time.Duration(lats[len(lats)/2])
		res.P99 = time.Duration(lats[min(len(lats)-1, len(lats)*99/100)])
	}

	capacityFillCounters(&res, cs, before, after)

	return res
}

// capacityFillCounters turns two snapshots and the samples between them into rates and means.
func capacityFillCounters(res *capacityStep, cs *capacitySampler, before, after capacitySnap) {
	secs := after.at.Sub(before.at).Seconds()
	if secs <= 0 {
		return
	}

	// A counter that could not be read stays at -1, shown as "-", rather than reading as zero.
	if before.walOK && after.walOK {
		res.WALRecPerSec = float64(after.walRecords-before.walRecords) / secs
		res.WALBytesPerSec = float64(after.walLSN-before.walLSN) / secs
	}

	if before.fsyncOK && after.fsyncOK {
		res.FsyncPerSec = float64(after.fsyncs-before.fsyncs) / secs
	}

	res.ClientCores = (after.client - before.client).Seconds() / secs

	if before.serverOK && after.serverOK {
		res.ServerCores = float64(after.serverUsec-before.serverUsec) / 1e6 / secs
	}

	if before.hostOK && after.hostOK {
		res.HostCores = float64(after.hostBusy-before.hostBusy) / 100 / secs // USER_HZ is 100
		res.HostCPUs = int(after.hostCPUs)
	}

	res.Samples, res.SampleFailures = cs.samples, cs.failed
	if cs.samples == 0 {
		return
	}

	n := float64(cs.samples)
	res.BusyConns = cs.busySum / n
	res.Backends = cs.backends / n

	type ev struct {
		name string
		mean float64
	}

	evs := make([]ev, 0, len(cs.events))

	for name, total := range cs.events {
		res.Buckets[capacityWaitBucket(name)] += total / n
		evs = append(evs, ev{name, total / n})
	}

	sort.Slice(evs, func(i, j int) bool { return evs[i].mean > evs[j].mean })

	var top []string

	for i := 0; i < len(evs) && i < 3; i++ {
		top = append(top, fmt.Sprintf("%s %.0f", evs[i].name, evs[i].mean))
	}

	res.TopWaits = strings.Join(top, ", ")
}

// capacityShouldStop is the ramp's stop rule. A step that errors stops it, and so does one whose
// p99 blows up: past the limit, or the knee, where the doubled load bought a small gain for a
// much longer wait, which is a queue growing in front of a saturated resource. So do flat steps
// in a row that each failed to beat the best step before them by the minimum gain; a step slower
// than the best counts as flat.
func capacityShouldStop(steps []capacityStep, cfg capacityConfig) (bool, string) {
	if len(steps) == 0 {
		return false, ""
	}

	last := steps[len(steps)-1]

	if last.Errors > 0 {
		return true, fmt.Sprintf("%d errors at the last step, first: %s", last.Errors, last.FirstErr)
	}

	// A step the data budget cut short cannot be compared with the others, and the next one would
	// be shorter still.
	if cfg.measure > 0 && last.Window < cfg.measure/2 {
		return true, fmt.Sprintf("the data ran out with %v of the %v window measured, after the step ran up to three "+
			"times in all or CAPACITY_MAX_ITEMS was reached", last.Window.Round(100*time.Millisecond), cfg.measure)
	}

	if cfg.p99Limit > 0 && last.P99 > cfg.p99Limit {
		return true, fmt.Sprintf("p99 %v passed the %v limit", last.P99.Round(time.Millisecond), cfg.p99Limit)
	}

	var (
		best, bestBefore float64
		flat             int
	)

	for i, s := range steps {
		if i > 0 && s.TxPerSec < best*(1+cfg.minGainPct/100) {
			flat++
		} else {
			flat = 0
		}

		bestBefore = best
		best = math.Max(best, s.TxPerSec)
	}

	if flat >= cfg.flatSteps {
		return true, fmt.Sprintf("%d steps in a row gained under %.0f%%", flat, cfg.minGainPct)
	}

	// The same rule read over the last steps together, so a noisy step that clears the bar alone
	// does not restart the count: 1% then 7% is two steps that together gained under 10%.
	if n := cfg.flatSteps; len(steps) > n {
		if before := capacityBestOf(steps[:len(steps)-n]); best < before*(1+float64(n)*cfg.minGainPct/100) {
			return true, fmt.Sprintf("the last %d steps together gained under %.0f%%", n, float64(n)*cfg.minGainPct)
		}
	}

	// The knee takes two weak steps in a row, so one noisy step cannot end the ramp early.
	if len(steps) > 2 && cfg.kneeP99Growth > 0 {
		prev, base := steps[len(steps)-2], steps[len(steps)-3]
		gain := (last.TxPerSec/bestBefore - 1) * 100
		prevGain := (prev.TxPerSec/capacityBestOf(steps[:len(steps)-2]) - 1) * 100

		if base.P99 > 0 && float64(last.P99) >= cfg.kneeP99Growth*float64(base.P99) &&
			gain < cfg.kneeGainPct && prevGain < cfg.kneeGainPct {
			return true, fmt.Sprintf("p99 blew up: %.1fx in two steps that gained %.0f%% and %.0f%%",
				float64(last.P99)/float64(base.P99), prevGain, gain)
		}
	}

	return false, ""
}

// capacityBestOf is the highest throughput among steps.
func capacityBestOf(steps []capacityStep) float64 {
	var best float64
	for _, s := range steps {
		best = math.Max(best, s.TxPerSec)
	}

	return best
}

// capacityPeak is the fastest step that ran without errors over at least minWindow, or -1 when
// none did. A step whose data ran out early cannot be the peak on a short burst.
func capacityPeak(steps []capacityStep, minWindow time.Duration) int {
	peak := -1

	for i, s := range steps {
		if s.Errors == 0 && s.Window > 0 && s.Window >= minWindow && (peak < 0 || s.TxPerSec > steps[peak].TxPerSec) {
			peak = i
		}
	}

	return peak
}

var capacityBucketNames = map[string]string{
	bucketCPU:      "Postgres CPU",
	bucketWALIns:   "WAL insertion",
	bucketWALFlush: "commit fsync",
	bucketLocks:    "row or page locks",
	bucketReads:    "data file reads",
	bucketOther:    "other server waits",
}

// capacityServerBuckets are the waits inside Postgres that can be a step's limit.
var capacityServerBuckets = []string{bucketCPU, bucketWALIns, bucketWALFlush, bucketLocks, bucketReads}

// nameCapacityLimit names what ran out at the peak. The client side is ruled out first: a client
// that cannot keep its connections busy limits the run, and then the run cannot measure the store.
// Otherwise the limit is the queue inside Postgres that grew most between the peak and its
// neighbour step, the next one when there is one: more load bought no more throughput, so the
// extra work waited there. Backends waiting on the client (idle in a transaction between its
// statements) are reported but name the limit only when no queue inside Postgres grew by a quarter
// as much, because on a saturated machine every round trip slows and they grow whatever the limit is.
func nameCapacityLimit(op capacityOp, steps []capacityStep, peak int, listEnded bool, gomaxprocs int, minWindow time.Duration) (string, string) {
	p := steps[peak]
	evidence := capacityBucketSummary(p)

	if p.HostCPUs > 0 && p.HostCores >= 0.75*float64(p.HostCPUs) {
		evidence += fmt.Sprintf("; the client's host was at %.0f of %d CPUs (client %.1f, server %s)",
			p.HostCores, p.HostCPUs, p.ClientCores, capacityCores(p.ServerCores))
	}

	if p.ClientCores >= 0.85*float64(gomaxprocs) {
		return "the Go client (CPU)", fmt.Sprintf("the client used %.1f of its %d cores, so this run cannot measure the store; %s",
			p.ClientCores, gomaxprocs, evidence)
	}

	// Every check below reads the sampled busy connections or waits; without samples none can name the limit.
	if p.Samples == 0 {
		return "unknown", fmt.Sprintf("no wait or busy-connection sample was taken at the peak (%d sample queries failed); %s",
			p.SampleFailures, evidence)
	}

	demand := p.Workers
	if op.batched {
		demand = p.Flushes
	}

	if p.Pool < demand && p.BusyConns >= 0.95*float64(p.Pool) {
		return "the connection pool", fmt.Sprintf("%.0f of %d pooled connections busy, %d wanted; %s", p.BusyConns, p.Pool, demand, evidence)
	}

	if !op.batched && p.BusyConns < 0.8*float64(p.Workers) {
		return "the Go client", fmt.Sprintf("the workers held only %.0f of %d connections at a time, so this run cannot measure the store; %s",
			p.BusyConns, p.Workers, evidence)
	}

	if listEnded && peak == len(steps)-1 {
		return "not reached", "the step list ended on its fastest step, before the stop rule found where throughput stops rising; add larger steps; " + evidence
	}

	if op.batched && p.Flushes > 0 && p.BusyConns < 0.5*float64(p.Flushes) {
		return "the batcher", fmt.Sprintf("only %.0f of %d allowed flushes held a connection; %s", p.BusyConns, p.Flushes, evidence)
	}

	if p.HostCPUs > 0 && p.HostCores >= 0.9*float64(p.HostCPUs) {
		return "host CPU", evidence
	}

	grew := ""

	other, sign, against := peak+1, 1.0, "the next step added"
	if peak+1 >= len(steps) {
		other, sign, against = peak-1, -1.0, "the peak added over the step before it"
	}

	// Growth is read only against a step measured like the peak: without errors, with wait samples
	// and over at least minWindow.
	if other >= 0 {
		if s := steps[other]; s.Errors > 0 || s.Samples == 0 || s.Window < minWindow {
			evidence += "; the step beside the peak had errors, no wait samples or under half a window measured, so nothing compares"
			other = -1
		}
	}

	if other >= 0 {

		type growth struct {
			bucket string
			d      float64
		}

		var grown []growth

		for _, k := range append(capacityServerBuckets, bucketClient) {
			if d := sign * (steps[other].Buckets[k] - p.Buckets[k]); d >= 1 {
				grown = append(grown, growth{k, d})
			}
		}

		sort.Slice(grown, func(i, j int) bool { return grown[i].d > grown[j].d })

		// A server queue names the limit only if it grew by at least a quarter of what the client's
		// grew: three more backends on CPU beside forty more idle in transaction is noise.
		var clientGrew float64

		for _, g := range grown {
			if g.bucket == bucketClient {
				clientGrew = g.d
			}
		}

		var parts []string

		for _, g := range grown {
			parts = append(parts, fmt.Sprintf("%s %+.0f", g.bucket, g.d))

			if grew == "" && g.bucket != bucketClient && g.d >= clientGrew/4 {
				grew = g.bucket
			}
		}

		if len(parts) > 0 {
			evidence += fmt.Sprintf("; %s backends to %s", against, strings.Join(parts, ", "))
		}

		// Only the client's queue grew: Postgres had nothing more to wait on.
		if grew == "" && len(grown) > 0 {
			if op.batched {
				return "the batcher (its Go side)", evidence
			}

			return "the Go client", evidence + "; the added backends waited on the Go side, idle in a transaction between its " +
				"statements, so this run cannot measure the store"
		}
	}

	// No queue was seen to grow, so no wait names the limit; the largest one is only evidence.
	if grew == "" {
		largest, most := "", 0.0

		for _, k := range capacityServerBuckets {
			if p.Buckets[k] > most {
				largest, most = k, p.Buckets[k]
			}
		}

		if largest == "" {
			return "unknown", "no backend was seen waiting inside Postgres; " + evidence
		}

		return "unknown", fmt.Sprintf("no queue inside Postgres was seen to grow beside the peak; the largest wait at the peak was %s; %s",
			capacityBucketNames[largest], evidence)
	}

	if grew == bucketCPU && p.ServerCores >= 0 {
		evidence += fmt.Sprintf("; the server used %.1f cores", p.ServerCores)
	}

	return capacityBucketNames[grew], evidence
}

func capacityBucketSummary(s capacityStep) string {
	var parts []string

	for _, k := range capacityBuckets {
		if v := s.Buckets[k]; v >= 0.5 {
			parts = append(parts, fmt.Sprintf("%s %.0f", k, v))
		}
	}

	return fmt.Sprintf("at the peak %.0f backends sampled (%s)", s.Backends, strings.Join(parts, ", "))
}

func capacityCores(v float64) string {
	return capacityRate(v, 1, "%.1f")
}

// capacityRate formats v/scale, or "-" for a figure that could not be read.
func capacityRate(v, scale float64, format string) string {
	if v < 0 {
		return "-"
	}

	return fmt.Sprintf(format, v/scale)
}

// capacityTable is one operation's readable result.
func capacityTable(op capacityOp, steps []capacityStep, peak int, limit, evidence, stopReason string, times capacityTimes) string {
	var sb strings.Builder

	fmt.Fprintf(&sb, "== %s: %s\n", op.name, op.about)

	tw := tabwriter.NewWriter(&sb, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintln(tw, "step\tworkers\tflushes\tpool\ttx/s\tgain\tp50 ms\tp99 ms\tbusy conns\tbackends\tcpu\twal_insert\twal_flush\tlocks\treads\tclient\tWAL rec/s\tWAL MB/s\tfsync/s\tclient cores\tserver cores\thost cores\tnote\t")

	best := 0.0

	for i, s := range steps {
		gain := "-"
		if i > 0 && best > 0 {
			gain = fmt.Sprintf("%+.0f%%", (s.TxPerSec/best-1)*100)
		}

		best = math.Max(best, s.TxPerSec)

		var note []string
		if i == peak {
			note = append(note, "PEAK")
		}

		if s.RanDry {
			note = append(note, fmt.Sprintf("data ran out, %v measured", s.Window.Round(100*time.Millisecond)))
		}

		if s.Errors > 0 {
			note = append(note, fmt.Sprintf("%d errors", s.Errors))
		}

		fmt.Fprintf(tw, "%d\t%d\t%d\t%d\t%.0f\t%s\t%.2f\t%.2f\t%.0f\t%.0f\t%.0f\t%.0f\t%.0f\t%.0f\t%.0f\t%.0f\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t\n",
			i+1, s.Workers, s.Flushes, s.Pool, s.TxPerSec, gain,
			float64(s.P50.Microseconds())/1000, float64(s.P99.Microseconds())/1000,
			s.BusyConns, s.Backends,
			s.Buckets[bucketCPU], s.Buckets[bucketWALIns], s.Buckets[bucketWALFlush], s.Buckets[bucketLocks],
			s.Buckets[bucketReads], s.Buckets[bucketClient],
			capacityRate(s.WALRecPerSec, 1, "%.0f"), capacityRate(s.WALBytesPerSec, 1e6, "%.1f"), capacityRate(s.FsyncPerSec, 1, "%.0f"),
			capacityCores(s.ClientCores), capacityCores(s.ServerCores), capacityCores(s.HostCores), strings.Join(note, "; "))
	}

	_ = tw.Flush()

	round := func(d time.Duration) time.Duration { return d.Round(100 * time.Millisecond) }
	timeLine := fmt.Sprintf("Time: %v (data loads %v, steps %v, checkpoints %v, store opens and closes %v, other %v).\n",
		round(times.total), round(times.load), round(times.steps), round(times.checkpoints), round(times.opens),
		round(times.total-times.load-times.steps-times.checkpoints-times.opens))

	if peak < 0 {
		fmt.Fprintf(&sb, "Peak: none (%s). Stopped: %s.\n", evidence, stopReason)
		sb.WriteString(timeLine)

		return sb.String()
	}

	p := steps[peak]
	fmt.Fprintf(&sb, "Peak: %.0f tx/s at step %d (workers %d, flushes %d, pool %d), p99 %v.\n",
		p.TxPerSec, peak+1, p.Workers, p.Flushes, p.Pool, p.P99.Round(10*time.Microsecond))
	fmt.Fprintf(&sb, "Limit: %s. Evidence: %s.\n", limit, evidence)
	fmt.Fprintf(&sb, "Top waits at the peak: %s. Stopped: %s.\n", p.TopWaits, stopReason)
	sb.WriteString(timeLine)

	return sb.String()
}

// TestCapacityShouldStop pins the ramp's stop rule: a fall counts as flat, and errors or a p99
// past the limit stop it at once.
func TestCapacityShouldStop(t *testing.T) {
	rates := func(v ...float64) []capacityStep {
		out := make([]capacityStep, len(v))
		for i, r := range v {
			out[i] = capacityStep{TxPerSec: r, Window: time.Second}
		}

		return out
	}

	for _, tc := range []struct {
		name  string
		steps []capacityStep
		stop  bool
	}{
		{"rising", rates(100, 200, 400), false},
		{"one flat step", rates(100, 200, 204), false},
		{"two flat steps", rates(100, 200, 204, 206), true},
		{"a fall then a flat step", rates(100, 200, 150, 205), true},
		{"flat then rising again", rates(100, 200, 204, 300), false},
		{"noisy flat steps", rates(100, 200, 202, 214), true},
		{"errors", append(rates(100), capacityStep{TxPerSec: 300, Errors: 1, Window: time.Second}), true},
		{"data ran out early", append(rates(100), capacityStep{TxPerSec: 900, Window: 100 * time.Millisecond}), true},
		{"p99 past the limit", append(rates(100), capacityStep{TxPerSec: 300, P99: 3 * time.Second, Window: time.Second}), true},
		{"p99 knee over two weak steps", []capacityStep{{TxPerSec: 100, P99: 10 * time.Millisecond, Window: time.Second},
			{TxPerSec: 108, P99: 15 * time.Millisecond, Window: time.Second}, {TxPerSec: 114, P99: 30 * time.Millisecond, Window: time.Second}}, true},
		{"one noisy step is not a knee", []capacityStep{{TxPerSec: 50, P99: 5 * time.Millisecond, Window: time.Second}, {TxPerSec: 100, P99: 10 * time.Millisecond, Window: time.Second},
			{TxPerSec: 99, P99: 38 * time.Millisecond, Window: time.Second}}, false},
		{"p99 rises with a real gain", []capacityStep{{TxPerSec: 100, P99: 10 * time.Millisecond, Window: time.Second},
			{TxPerSec: 150, P99: 15 * time.Millisecond, Window: time.Second}, {TxPerSec: 200, P99: 30 * time.Millisecond, Window: time.Second}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := capacityConfig{measure: time.Second, minGainPct: 5, flatSteps: 2, p99Limit: 2 * time.Second, kneeGainPct: 10, kneeP99Growth: 2.5}
			stop, why := capacityShouldStop(tc.steps, cfg)
			require.Equal(t, tc.stop, stop, why)
		})
	}
}

// TestCapacityWaitBucket pins how stock and fork wait events group into limits.
func TestCapacityWaitBucket(t *testing.T) {
	for ev, want := range map[string]string{
		"CPU/running":                bucketCPU,
		"Client/idle-in-transaction": bucketClient,
		"Client/ClientRead":          bucketClient,
		"LWLock/WALInsert":           bucketWALIns,
		"LWLock/WalInsertFinish":     bucketWALIns,
		"LWLock/WalInsertGroup":      bucketWALIns,
		"LWLock/WALWrite":            bucketWALFlush,
		"LWLock/WALFlush":            bucketWALFlush,
		"IO/WalSync":                 bucketWALFlush,
		"Lock/transactionid":         bucketLocks,
		"Lock/tuple":                 bucketLocks,
		"LWLock/BufferContent":       bucketLocks,
		"Buffer/BufferExclusive":     bucketLocks,
		"Buffer/BufferShared":        bucketLocks,
		"IO/DataFileRead":            bucketReads,
		"IPC/ProcArrayGroupUpdate":   bucketOther,
	} {
		require.Equal(t, want, capacityWaitBucket(ev), ev)
	}
}

// TestNameCapacityLimit pins the limit naming: the queue that grows past the peak is the limit,
// and a saturated client or an unfinished ramp is said plainly.
func TestNameCapacityLimit(t *testing.T) {
	single := capacityOp{name: "single"}
	drain := capacityOp{name: "drain", batched: true}

	step := func(workers int, rate float64, buckets map[string]float64) capacityStep {
		return capacityStep{Workers: workers, Pool: workers, TxPerSec: rate, BusyConns: float64(workers),
			Buckets: buckets, ServerCores: -1, HostCores: -1, Samples: 16, Window: time.Second}
	}

	clientBound := step(64, 5000, map[string]float64{bucketCPU: 5})
	clientBound.ClientCores = 7.5

	idleWorkers := step(512, 165000, map[string]float64{bucketCPU: 18, bucketClient: 49})
	idleWorkers.BusyConns = 363

	cappedPool := step(64, 9000, map[string]float64{bucketCPU: 8})
	cappedPool.Pool, cappedPool.BusyConns = 8, 8

	unusedFlushes := step(512, 9000, map[string]float64{bucketWALFlush: 10})
	unusedFlushes.Flushes, unusedFlushes.BusyConns = 64, 12

	unsampledBefore := step(256, 8000, map[string]float64{})
	unsampledBefore.Samples = 0

	cutShort := step(512, 8000, map[string]float64{bucketCPU: 10, bucketWALIns: 90})
	cutShort.Window = time.Second / 10

	unsampled := step(512, 9000, map[string]float64{})
	unsampled.Samples, unsampled.BusyConns, unsampled.SampleFailures = 0, 0, 3

	for _, tc := range []struct {
		name      string
		op        capacityOp
		steps     []capacityStep
		peak      int
		listEnded bool
		want      string
	}{
		{"WAL insertion queue grows", single, []capacityStep{
			step(256, 20000, map[string]float64{bucketCPU: 60, bucketWALIns: 10}),
			step(512, 19000, map[string]float64{bucketCPU: 64, bucketWALIns: 150}),
		}, 0, false, "WAL insertion"},
		{"CPU queue grows", single, []capacityStep{
			step(64, 15000, map[string]float64{bucketCPU: 40, bucketWALFlush: 10}),
			step(128, 15100, map[string]float64{bucketCPU: 100, bucketWALFlush: 12}),
		}, 0, false, "Postgres CPU"},
		{"only client waits grow", single, []capacityStep{
			step(64, 5000, map[string]float64{bucketCPU: 5, bucketClient: 20}),
			step(128, 5100, map[string]float64{bucketCPU: 5, bucketClient: 90}),
		}, 0, false, "the Go client"},
		{"client waits grow beside a page-lock queue", single, []capacityStep{
			step(512, 27000, map[string]float64{bucketCPU: 53, bucketLocks: 120, bucketClient: 140}),
			step(1024, 29000, map[string]float64{bucketCPU: 77, bucketLocks: 570, bucketClient: 180}),
		}, 1, false, "row or page locks"},
		{"workers idle between calls", single, []capacityStep{idleWorkers}, 0, false, "the Go client"},
		{"client waits grow beside a small CPU rise", single, []capacityStep{
			step(64, 64000, map[string]float64{bucketCPU: 29, bucketWALFlush: 6, bucketClient: 22}),
			step(128, 70000, map[string]float64{bucketCPU: 32, bucketWALFlush: 9, bucketClient: 61}),
		}, 1, false, "the Go client"},
		{"ramp never flattened", single, []capacityStep{
			step(64, 5000, map[string]float64{bucketCPU: 5}),
			step(128, 9000, map[string]float64{bucketCPU: 9}),
		}, 1, true, "not reached"},
		{"pool capped below the workers", single, []capacityStep{cappedPool}, 0, false, "the connection pool"},
		{"client CPU saturated", single, []capacityStep{clientBound}, 0, false, "the Go client (CPU)"},
		{"drain flushes unused", drain, []capacityStep{unusedFlushes}, 0, false, "the batcher"},
		{"drain still rising at the last step", drain, []capacityStep{unusedFlushes}, 0, true, "not reached"},
		{"no samples taken", single, []capacityStep{unsampled}, 0, false, "unknown"},
		{"step before the peak unsampled", single, []capacityStep{
			unsampledBefore,
			step(512, 9000, map[string]float64{bucketCPU: 10, bucketClient: 100}),
		}, 1, false, "unknown"},
		{"step after the peak cut short", single, []capacityStep{
			step(256, 9000, map[string]float64{bucketCPU: 10}),
			cutShort,
		}, 0, false, "unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, evidence := nameCapacityLimit(tc.op, tc.steps, tc.peak, tc.listEnded, 8, time.Second/2)
			require.Equal(t, tc.want, got, evidence)

			if got == "not reached" {
				require.Contains(t, evidence, "the step list ended on its fastest step")
				require.NotContains(t, evidence, "still rose")
			}
		})
	}
}

func TestCapacityRetryDry(t *testing.T) {
	cfg := capacityConfig{measure: 10 * time.Second}
	dry := capacityStep{RanDry: true, Window: 2 * time.Second}
	withErr := dry
	withErr.Errors = 1

	require.True(t, capacityRetryDry(dry, cfg, 100, 1000, 0), "ran out early")
	require.False(t, capacityRetryDry(withErr, cfg, 100, 1000, 0), "a retry would hide the error from the ramp")
	require.False(t, capacityRetryDry(capacityStep{RanDry: true, Window: 6 * time.Second}, cfg, 100, 1000, 0), "half the window measured")
	require.False(t, capacityRetryDry(dry, cfg, 1000, 1000, 0), "no more data allowed")
	require.False(t, capacityRetryDry(dry, cfg, 100, 1000, 2), "third attempt")
	require.False(t, capacityRetryDry(capacityStep{Window: 2 * time.Second}, cfg, 100, 1000, 0), "did not run out")
}

func TestCapacityPeak(t *testing.T) {
	const sec = time.Second

	for _, tc := range []struct {
		name  string
		steps []capacityStep
		want  int
	}{
		{"fastest step", []capacityStep{{TxPerSec: 10, Window: sec}, {TxPerSec: 30, Window: sec}, {TxPerSec: 20, Window: sec}}, 1},
		{"fastest step had errors", []capacityStep{{TxPerSec: 10, Window: sec}, {TxPerSec: 30, Window: sec, Errors: 1}}, 0},
		{"every step had errors", []capacityStep{{TxPerSec: 10, Window: sec, Errors: 2}}, -1},
		{"data ran out in the warmup", []capacityStep{{Window: -sec}}, -1},
		{"fastest step measured under half a window", []capacityStep{{TxPerSec: 10, Window: sec}, {TxPerSec: 90, Window: sec / 4}}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, capacityPeak(tc.steps, sec/2))
		})
	}
}

func TestCapacityLatencies(t *testing.T) {
	warmEnd := time.Unix(100, 0)
	end := warmEnd.Add(10 * time.Second)
	at := func(sec float64) int64 { return warmEnd.Add(time.Duration(sec * float64(time.Second))).UnixNano() }

	times := [][]capacityOpTime{
		{{start: at(-1), end: at(0.5)}, {start: at(1), end: at(2)}},   // started in the warmup; counts
		{{start: at(9), end: at(15)}, {start: at(10), end: at(10.1)}}, // still running at the end; after it
	}

	require.Equal(t, end, capacityWindowEnd(times, end, 0), "data never ran out")
	require.Equal(t, warmEnd.Add(10*time.Second), capacityWindowEnd(times, end, at(5)), "the last call ends after the window")

	early := [][]capacityOpTime{{{start: at(1), end: at(4)}}, {{start: at(2), end: at(6)}}}
	require.Equal(t, time.Unix(0, at(6)), capacityWindowEnd(early, end, at(4.5)),
		"the window runs until the last call handed out finishes, not when a worker found nothing left")

	lats, done := capacityLatencies(times, warmEnd, end)
	require.Equal(t, int64(2), done, "every call that finished inside the window counts toward throughput, the one started in the warmup too")
	require.Equal(t, []int64{int64(time.Second), int64(6 * time.Second)}, lats,
		"the call still running at the window's end keeps its latency")
}

func TestCapacityStride(t *testing.T) {
	for _, pop := range []int64{1, 2, 7919, 2 * 7919, 7920, 200_000} {
		stride := capacityStride(pop)
		seen := make(map[int64]bool, pop)

		for i := int64(0); i < pop; i++ {
			seen[i*stride%pop] = true
		}

		require.Len(t, seen, int(pop), "population %d, stride %d", pop, stride)
	}
}

// Before Postgres 18, pg_stat_io has no WAL rows, so the sampler must read WAL fsyncs from
// pg_stat_wal. The shared container starts with fsync off, so its counter stays at zero here.
func TestCapacitySamplerFsyncSource(t *testing.T) {
	ctx := context.Background()

	cs, err := newCapacitySampler(ctx, testDSN(t), "")
	require.NoError(t, err)

	t.Cleanup(func() { _ = cs.conn.Close(ctx) })

	var version int

	require.NoError(t, cs.conn.QueryRow(ctx, "SELECT current_setting('server_version_num')::int").Scan(&version))

	want := capacityFsyncIO
	if version < 180000 {
		want = capacityFsyncWAL
	}

	require.Equal(t, want, cs.fsyncSQL, "server %d", version)

	before := cs.snapshot(ctx)
	require.True(t, before.walOK)
	require.True(t, before.fsyncOK)

	// The rate is the counter's change over the time between two readings.
	res := capacityStep{FsyncPerSec: -1, Buckets: map[string]float64{}}
	capacityFillCounters(&res, &capacitySampler{events: map[string]float64{}},
		capacitySnap{at: time.Unix(0, 0), fsyncs: 100, fsyncOK: true}, capacitySnap{at: time.Unix(2, 0), fsyncs: 300, fsyncOK: true})
	require.InDelta(t, 100, res.FsyncPerSec, 0.001)

	// A second reading that fails leaves the rate unread and keeps the source.
	require.NoError(t, cs.conn.Close(ctx))

	failed := cs.snapshot(ctx)
	require.False(t, failed.fsyncOK)
	require.Equal(t, want, cs.fsyncSQL)

	res.FsyncPerSec = -1
	failed.at = before.at.Add(time.Second)
	capacityFillCounters(&res, &capacitySampler{events: map[string]float64{}}, before, failed)
	require.Equal(t, -1.0, res.FsyncPerSec)
}

// The loop tests below drive measureCapacityStep and runCapacityStep with synthetic calls against
// the package's Postgres container, so the window, sampling and retry logic run as in a real ramp.
func capacityLoopConfig() capacityConfig {
	return capacityConfig{warmup: 500 * time.Millisecond, measure: 5 * time.Second, maxItems: 1000, poolMax: 8}
}

// capacityLoopDB opens the test database on the outer test, so a missing container skips it, and
// points the benchmark run inside it at the same database.
func capacityLoopDB(t *testing.T) {
	t.Setenv(externalDSNEnv, testDSN(t))
}

func TestCapacityMeasureDryWindow(t *testing.T) {
	capacityLoopDB(t)

	cfg := capacityLoopConfig()

	var res capacityStep

	testing.Benchmark(func(b *testing.B) {
		if b.N > 1 { // testing.Benchmark asks again with a larger N; one run is the test
			return
		}

		s, ctx := benchStoreWith(b, func(*settings.Settings) {})

		// Call 0 starts in the warmup and runs 2 s; call 1 returns at once, and its worker then
		// finds the data gone while call 0 is still running.
		work := capacityWork{n: 2, perCall: 1, call: func(_ context.Context, i int64) error {
			if i == 0 {
				time.Sleep(2 * time.Second)
			}

			return nil
		}}

		res = measureCapacityStep(b, cfg, s, ctx, work, 2)
	})

	require.True(t, res.RanDry)
	require.InDelta(t, 1500*time.Millisecond, res.Window, float64(300*time.Millisecond),
		"the window runs from the warmup's end until the warmup call still running finishes")
	require.GreaterOrEqual(t, res.Samples, 4, "sampling goes on until that call finishes")
}

func TestCapacityStepErrorIsNotRetried(t *testing.T) {
	capacityLoopDB(t)

	cfg := capacityLoopConfig()
	cfg.maxItems = 1_000_000 // room to retry, so only the error stops it

	var loaded, grows int

	op := capacityOp{name: "failing", perCall: 1, tune: func(*settings.Settings, int) {}}
	src := &capacitySource{
		n: func() int64 { return int64(loaded) },
		grow: func(*testing.B, *Store, context.Context, int) {
			grows++
			loaded++ // one call per load, so the step runs out at once
		},
		call: func(context.Context, *Store, int64) error { return errors.NewProcessingError("refused") },
	}

	var (
		res  capacityStep
		next int64
	)

	testing.Benchmark(func(b *testing.B) {
		if b.N > 1 {
			return
		}

		setup, ctx := benchStoreWith(b, nil)
		res, next = runCapacityStep(b, cfg, op, 2, src, setup, ctx, 0, 1001)
	})

	require.Equal(t, int64(1), res.Errors)
	require.True(t, res.RanDry)
	require.Equal(t, int64(1), next, "the next step starts after the call this one used")
	require.Equal(t, 1, grows, "a step with an error is not loaded and run again, so the error reaches the ramp")

	stop, why := capacityShouldStop([]capacityStep{res}, cfg)
	require.True(t, stop)
	require.Contains(t, why, "error")
}

// Every operation's real source runs two small steps against the store, as in a full run: a peak
// with no errors, and one stored row per call, so the second step used fresh inputs.
func TestCapacityOperationsRun(t *testing.T) {
	capacityLoopDB(t)

	// Sub-benchmarks repeat until -test.benchtime is used up; one run per step is the test.
	bt := flag.Lookup("test.benchtime")
	old := bt.Value.String()
	require.NoError(t, bt.Value.Set("1x"))
	t.Cleanup(func() { _ = bt.Value.Set(old) })

	cfg := capacityLoopConfig()
	cfg.warmup, cfg.drainWarmup, cfg.measure = 200*time.Millisecond, 200*time.Millisecond, time.Second
	cfg.maxItems, cfg.poolMax, cfg.checkpointEveryStep = 20_000, 16, true
	cfg.drainBatch, cfg.drainWorkersPerFlush = 50, 2
	cfg.getPopulation, cfg.setMinedPopulation, cfg.setMinedBatch = 500, 2048, 64
	cfg.minGainPct, cfg.flatSteps, cfg.p99Limit, cfg.kneeGainPct, cfg.kneeP99Growth = 5, 2, 2*time.Second, 10, 2.5

	for _, op := range capacityOps(cfg) {
		t.Run(op.name, func(t *testing.T) {
			op.steps = []int{2, 4} // two steps, so the second runs on where the first stopped

			var (
				table string
				steps []capacityStep
			)

			testing.Benchmark(func(b *testing.B) {
				if b.N > 1 {
					return
				}

				table, _, steps = runCapacityOp(b, cfg, op)
			})

			require.Contains(t, table, "Peak: ", table)
			require.Contains(t, table, "Stopped: the step list ended", table)
			require.NotContains(t, table, "Peak: none", table)
			require.NotContains(t, table, "errors", table)

			// Each operation starts on an emptied schema, so the rows left are this operation's work: one
			// per call, or per transaction marked. A step that repeated the inputs of the one before it
			// would leave fewer.
			want := map[string]struct {
				query   string
				perCall int64
			}{
				"create":                  {"SELECT count(*) FROM tx_ident", 1},
				"spend_and_create_single": {"SELECT count(*) FROM spend_journal", 1},
				"spend_and_create_drain":  {"SELECT count(*) FROM spend_journal", 1},
				"spend":                   {"SELECT count(*) FROM spend_journal", 1},
				"set_mined":               {"SELECT count(*) FROM tx_mined", int64(cfg.setMinedBatch)},
			}[op.name]
			require.Len(t, steps, 2)

			if want.query == "" {
				return // Get fails a read that returns no metadata in its call
			}

			var used int64
			for _, s := range steps {
				used += s.Used
			}

			conn, err := pgx.Connect(context.Background(), testDSN(t))
			require.NoError(t, err)

			defer func() { _ = conn.Close(context.Background()) }()

			var rows int64
			require.NoError(t, conn.QueryRow(context.Background(), want.query).Scan(&rows))
			require.Equal(t, used*want.perCall, rows, "%s after %d calls over two steps", want.query, used)
		})
	}
}
