package utxoset

import (
	"context"
	"fmt"
	"math"
	"net/url"
	"os"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-batcher/v2"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

// A like-for-like port of the append-only store's balanced throughput harness
// (PR 684, stores/utxo/throughput_pruned_test.go, TestThroughput_QueueStorePruned),
// so the two stores can be read off the same measurement.
//
// It is a port, not a rewrite. Everything that sets the number is copied: the same
// validator hot path per iteration (Get, batched BatchPreviousOutputsDecorate, Spend,
// Create-with-locked, SetLocked-false), the same transaction shape, the same worker
// chain-per-goroutine structure, the same background height ticker, the same 12 miner
// goroutines batching 4000 hashes into SetMinedMulti, the same continuously-running
// pruner service, the same bounded hand-off channel, the same warmup-then-reps timing,
// and the same reported unit: sustainable transactions per second, median over reps.
//
// Three things could NOT be copied, and each one is a caveat on the comparison rather
// than a detail:
//
//  1. There is no DAH sweep to run. In the append-only store the spend inserts a row and
//     a background sweep later stamps the parent for deletion; the harness measured the
//     rate at which creation and that reclaim pipeline balance. Here the spend IS the
//     delete, so the reclaim the other harness back-pressures against does not exist.
//
//  2. The table-size gate therefore never fires. It is kept, wired to the same 1.5M-row
//     cap on the table that holds UTXO state, because removing it would quietly change
//     the workload. The run logs how often it fired so a reader can check it did not.
//
//  3. This store's pruner reclaims retired spend-journal leaves and aged tx_body
//     partitions, on horizons of 1440 and 288 blocks. A run of this length never reaches
//     them, so the pruner spins and finds nothing. Growth in tx_ident and tx_body over
//     the run is logged for exactly that reason: it is the cost this measurement does
//     not charge.
//
// Run against a local native PostgreSQL:
//
//	UTXOSET_TEST_DSN='postgres://.../db' THROUGHPUT_WORKERS=1000,5000,10000 \
//	  go test ./stores/utxo/utxoset/ -run TestThroughput_UtxosetPruned -count=1 -v -timeout 30m

const (
	// tpRetention matches prunedRetention in the ported harness.
	tpRetention = 20
	// tpHeightTickMS matches prunedHeightTickMS.
	tpHeightTickMS = 250
	// tpMiners matches prunedMiners.
	tpMiners = 12
	// tpMineBatch matches prunedMineBatch.
	tpMineBatch = 4000
	// tpMineChanCap matches prunedMineChanCap.
	tpMineChanCap = 50000
	// tpTableCapRows matches prunedTableCapRows.
	tpTableCapRows = 1_500_000
	// tpStartHeight matches the ported harness's startHeight.
	tpStartHeight = int64(200)
)

// tpDecorateReq is one worker's request to extend a transaction's inputs from the store.
type tpDecorateReq struct {
	tx    *bt.Tx
	errCh chan error
}

func tpEnvInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}

	return def
}

func tpEnvWorkers(key string, def []int) []int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}

	out := make([]int, 0, 4)

	for _, part := range strings.Split(v, ",") {
		if n, err := strconv.Atoi(strings.TrimSpace(part)); err == nil && n > 0 {
			out = append(out, n)
		}
	}

	if len(out) == 0 {
		return def
	}

	return out
}

// tpDSN is the DSN the harness connects through, with the connection ceiling made
// explicit.
//
// The append-only store forces pool_max_conns to 80 inside its own constructor. This
// store takes whatever the URL carries, and pgx's default is one connection per CPU,
// which on this box is 16. Left alone the comparison would be 80 connections against 16
// and would be measuring pool width, not the store. So the same 80 is set here unless
// the caller has already chosen a value.
func tpDSN(t testing.TB) string {
	t.Helper()

	u, err := url.Parse(testDSN(t))
	require.NoError(t, err)

	q := u.Query()
	if !q.Has("pool_max_conns") {
		q.Set("pool_max_conns", "80")
		u.RawQuery = q.Encode()
	}

	return u.String()
}

// tpCleanDB drops this store's tables, the counterpart of the ported harness's cleanDB.
// isScratchDatabaseName reports whether a database is named as a test or bench one: "test" or
// "bench" as a whole word between underscores or hyphens, optionally numbered. teranode_testnet is
// a live network's store, not a test database.
func isScratchDatabaseName(name string) bool {
	for _, word := range strings.FieldsFunc(name, func(r rune) bool { return r == '_' || r == '-' }) {
		word = strings.TrimRight(word, "0123456789")
		if word == "test" || word == "bench" {
			return true
		}
	}

	return false
}

func tpCleanDB(t *testing.T, dsn string) {
	t.Helper()

	ctx := context.Background()

	pool, err := pgxpool.New(ctx, dsn)
	require.NoError(t, err)

	defer pool.Close()

	require.NoError(t, pool.Ping(ctx))

	// The drops below would wipe a live store, so refuse any database not named as a test or bench one.
	var dbName string
	require.NoError(t, pool.QueryRow(ctx, `SELECT current_database()`).Scan(&dbName))

	if !isScratchDatabaseName(dbName) {
		t.Fatalf("tpCleanDB: refusing to drop the store's tables in database %q, whose name has neither test nor bench as a word in it", dbName)
	}

	_, _ = pool.Exec(ctx, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity
	                       WHERE datname = current_database() AND pid != pg_backend_pid()`)

	// Every table the schema makes, as newTestStoreWith drops them. The harness builds the same
	// transactions on every run, so a table left behind makes a later run's creates collide with
	// an earlier run's: a worker whose chain already has containment rows fails its first create
	// and stops, silently, and the run measures fewer workers than it reports.
	_, err = pool.Exec(ctx, `DROP TABLE IF EXISTS utxo CASCADE;
	                         DROP TABLE IF EXISTS spend_journal CASCADE;
	                         DROP TABLE IF EXISTS applied_block CASCADE;
	                         DROP TABLE IF EXISTS applied_chunk CASCADE;
	                         DROP TABLE IF EXISTS tx_ident CASCADE;
	                         DROP TABLE IF EXISTS tx_body CASCADE;
	                         DROP TABLE IF EXISTS tx_mined CASCADE;
	                         DROP TABLE IF EXISTS tx_mined_floor CASCADE;
	                         DROP TABLE IF EXISTS tx_mined_stamped CASCADE;
	                         DROP TABLE IF EXISTS conflict_children CASCADE;
	                         DROP TABLE IF EXISTS conflict_intents CASCADE;
	                         DROP TABLE IF EXISTS preserved_parent CASCADE;
	                         DROP TABLE IF EXISTS tx_body_carry CASCADE;
	                         DROP TABLE IF EXISTS tx_body_carry_floor CASCADE;`)
	require.NoError(t, err)
}

// tpP2PKHScript is the ported harness's p2pkhScript.
func tpP2PKHScript() *bscript.Script {
	s := bscript.Script([]byte{0x76, 0xa9, 0x14,
		0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a,
		0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10, 0x11, 0x12, 0x13, 0x14,
		0x88, 0xac})

	return &s
}

// tpTxOutputs is the ported harness's reprTxOutputs: 1 by default, raised to make the
// serialized transaction representative of a real mainnet parent so the decorate read
// pays a realistic parse cost.
var tpTxOutputs = tpEnvInt("THROUGHPUT_TX_OUTPUTS", 1)

// tpPadSpendable is THROUGHPUT_PAD_SPENDABLE: padding outputs become spendable P2PKH outputs, so
// each one is a UTXO row; the default OP_RETURN padding is never stored as a UTXO.
var tpPadSpendable = os.Getenv("THROUGHPUT_PAD_SPENDABLE") != ""

// tpSeed gives every padding output distinct bytes, so the serialized body does not
// compress away and hide its own size.
var tpSeed atomic.Uint64

// tpPadOutputs is the ported harness's padReprOutputs.
func tpPadOutputs(tx *bt.Tx) {
	for i := 1; i < tpTxOutputs; i++ {
		const n = 30 // about a P2PKH-sized output payload

		if tpPadSpendable {
			tx.Outputs = append(tx.Outputs, &bt.Output{Satoshis: 1, LockingScript: tpP2PKHScript()})
			continue
		}

		b := make([]byte, 0, 3+n)
		b = append(b, bscript.OpFALSE, bscript.OpRETURN, byte(n))
		s := tpSeed.Add(1)

		for j := 0; j < n; j++ {
			b = append(b, byte(s>>(uint(j%8)*8))^byte(j*7+i)) //nolint:gosec // bench padding
		}

		tx.Outputs = append(tx.Outputs, &bt.Output{Satoshis: 0, LockingScript: bscript.NewFromBytes(b)})
	}
}

// tpGenesisTx is the ported harness's makeGenesisTx.
func tpGenesisTx(workerID int) *bt.Tx {
	tx := bt.NewTx()
	tx.Version = 1

	var h [32]byte

	h[0] = byte(workerID)
	h[1] = byte(workerID >> 8)
	h[2] = byte(workerID >> 16)
	h[3] = byte(workerID >> 24)
	h[4] = 0xFF

	prev, _ := chainhash.NewHash(h[:])
	_ = tx.From(prev.String(), 0, tpP2PKHScript().String(), 100_000_000)
	tx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x00})
	_ = tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 50_000_000)
	tpPadOutputs(tx)

	return tx
}

// tpChildTx is the ported harness's makeChildTx.
func tpChildTx(parent *bt.Tx) *bt.Tx {
	tx := bt.NewTx()
	tx.Version = 1

	_ = tx.From(
		parent.TxIDChainHash().String(), 0,
		parent.Outputs[0].LockingScript.String(),
		parent.Outputs[0].Satoshis,
	)
	tx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x00})

	outVal := parent.Outputs[0].Satoshis / 2
	if outVal == 0 {
		outVal = 1
	}

	_ = tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", outVal)
	tpPadOutputs(tx)

	return tx
}

// tpCfg is the ported harness's stableCfg, with the same defaults.
type tpCfg struct {
	reps       int
	warmup     time.Duration
	measure    time.Duration
	workers    []int
	unstableCV float64
	verbose    bool

	// done, when set, ends the run at the first rep boundary after it closes, so a caller can
	// hold the load for exactly as long as something it measures alongside.
	done <-chan struct{}
	// noMiners turns the 12 background miners off. A node marks blocks mined only in block
	// validation, so a run that measures that step keeps the load to the validator's path.
	noMiners bool
}

func tpDefaultCfg() tpCfg {
	return tpCfg{
		reps:       tpEnvInt("THROUGHPUT_REPS", 5),
		warmup:     time.Duration(tpEnvInt("THROUGHPUT_WARMUP_MS", 2000)) * time.Millisecond,
		measure:    time.Duration(tpEnvInt("THROUGHPUT_MEASURE_MS", 4000)) * time.Millisecond,
		workers:    tpEnvWorkers("THROUGHPUT_WORKERS", []int{1000, 5000, 10000}),
		unstableCV: 10.0,
		verbose:    os.Getenv("THROUGHPUT_VERBOSE") != "",
	}
}

type tpStats struct {
	median, mean, cv, min, max float64
	n                          int
}

func tpSummarize(samples []float64) tpStats {
	if len(samples) == 0 {
		return tpStats{}
	}

	sorted := append([]float64(nil), samples...)
	sort.Float64s(sorted)

	st := tpStats{n: len(sorted), min: sorted[0], max: sorted[len(sorted)-1]}

	if len(sorted)%2 == 1 {
		st.median = sorted[len(sorted)/2]
	} else {
		st.median = (sorted[len(sorted)/2-1] + sorted[len(sorted)/2]) / 2
	}

	var sum float64
	for _, v := range sorted {
		sum += v
	}

	st.mean = sum / float64(len(sorted))

	var sq float64
	for _, v := range sorted {
		sq += (v - st.mean) * (v - st.mean)
	}

	if st.mean > 0 {
		st.cv = math.Sqrt(sq/float64(len(sorted))) / st.mean * 100
	}

	return st
}

func tpUnstableFlag(cv, limit float64) string {
	if cv > limit {
		return "  <-- UNSTABLE"
	}

	return ""
}

// tpNewStore builds a fresh store on a clean database, with the same batcher and
// retention settings the ported harness configures.
func tpNewStore(t *testing.T, dsn string) (*Store, func()) {
	t.Helper()

	tpCleanDB(t, dsn)

	ctx := context.Background()

	storeURL, err := url.Parse(dsn)
	require.NoError(t, err)

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.DBTimeout = 60 * time.Second
	tSettings.UtxoStore.SpendBatcherDurationMillis = 5
	tSettings.UtxoStore.StoreBatcherDurationMillis = 5
	tSettings.UtxoStore.SpendBatcherSize = tpEnvInt("THROUGHPUT_BATCH_SIZE", 500)
	tSettings.UtxoStore.StoreBatcherSize = tpEnvInt("THROUGHPUT_BATCH_SIZE", 500)

	// THROUGHPUT_MAX_CONCURRENT bounds the batches in flight at once (utxostore_batcherMaxConcurrent).
	if n := tpEnvInt("THROUGHPUT_MAX_CONCURRENT", 0); n > 0 {
		tSettings.UtxoStore.BatcherMaxConcurrent = n
	}
	tSettings.GlobalBlockHeightRetention = tpRetention
	tSettings.UtxoStore.BlockHeightRetentionAdjustment = 0

	s, err := New(ctx, tpDropLogger{dropped: &tpDropped}, tSettings, storeURL)
	require.NoError(t, err)

	return s, func() { _ = s.Close(ctx) }
}

// tpTableStats reports live rows in the table holding UTXO state and in the two tables
// this store defers reclaim of, so a reader can see what the measured rate is not paying
// for.
func tpTableStats(ctx context.Context, pool *pgxpool.Pool) (utxoRows, identRows, bodyRows int64) {
	_ = pool.QueryRow(ctx, `SELECT COALESCE(sum(n_live_tup),0) FROM pg_stat_user_tables
	                        WHERE relname LIKE 'utxo_p%'`).Scan(&utxoRows)
	_ = pool.QueryRow(ctx, `SELECT COALESCE(sum(n_live_tup),0) FROM pg_stat_user_tables
	                        WHERE relname LIKE 'tx_ident_l%'`).Scan(&identRows)
	_ = pool.QueryRow(ctx, `SELECT COALESCE(sum(n_live_tup),0) FROM pg_stat_user_tables
	                        WHERE relname LIKE 'tx_body_%'`).Scan(&bodyRows)

	return utxoRows, identRows, bodyRows
}

// tpRunValidator is the ported runPrunedValidator, driving this store. It returns the
// per-rep transactions per second.
func tpRunValidator(t *testing.T, s *Store, numWorkers int, cfg tpCfg, statPool *pgxpool.Pool) []float64 {
	t.Helper()

	ctx := context.Background()

	var curH atomic.Int64

	curH.Store(tpStartHeight)
	// The mine bench runs this on a goroutine of its own, so a setup failure is reported with
	// t.Errorf, which any goroutine may call, and ends the run with no samples.
	if err := s.SetBlockHeight(uint32(tpStartHeight)); err != nil { //nolint:gosec // bounded
		t.Errorf("set block height: %v", err)

		return nil
	}

	svc, err := s.GetPrunerService()
	if err != nil {
		t.Errorf("pruner service: %v", err)

		return nil
	}

	svc.Start(ctx)

	mineCh := make(chan chainhash.Hash, tpMineChanCap)
	driverCtx, cancel := context.WithCancel(ctx)

	var (
		driverWG                sync.WaitGroup
		totalMined, totalPruned atomic.Int64
		prunePasses             tpPassTimes
	)

	// A failed check stops the drivers before the test ends, not only the normal path below.
	defer func() {
		cancel()
		driverWG.Wait()
	}()

	// Decorate batcher: coalesce the concurrent per-worker decorate requests into
	// block-wide BatchPreviousOutputsDecorate calls, at the same 500/5ms as the ported
	// harness and as this store's own spend and create batchers.
	decorateBatcher := batcher.NewWithPool(500, 5*time.Millisecond, func(b []*tpDecorateReq) {
		dtxs := make([]*bt.Tx, len(b))
		for i, r := range b {
			dtxs[i] = r.tx
		}

		derr := s.BatchPreviousOutputsDecorate(driverCtx, dtxs)
		for _, r := range b {
			r.errCh <- derr
		}
	}, true)

	// Table-size gate, on the table holding UTXO state, at the ported cap.
	var (
		gateClosed  atomic.Bool
		gatedPauses atomic.Int64
	)

	driverWG.Add(1)

	go func() {
		defer driverWG.Done()

		tk := time.NewTicker(500 * time.Millisecond)
		defer tk.Stop()

		for {
			select {
			case <-driverCtx.Done():
				return
			case <-tk.C:
				var live int64
				if err := statPool.QueryRow(driverCtx, `SELECT COALESCE(sum(n_live_tup),0)
					FROM pg_stat_user_tables WHERE relname LIKE 'utxo_p%'`).Scan(&live); err == nil {
					gateClosed.Store(live > tpTableCapRows)
				}
			}
		}
	}()

	// Height: advance the chain independently of prune speed.
	driverWG.Add(1)

	go func() {
		defer driverWG.Done()

		tk := time.NewTicker(tpHeightTickMS * time.Millisecond)
		defer tk.Stop()

		for {
			select {
			case <-driverCtx.Done():
				return
			case <-tk.C:
				_ = s.SetBlockHeight(uint32(curH.Add(1))) //nolint:gosec // bounded
			}
		}
	}()

	// Miners: batch-mine freshly created transactions.
	miners := tpMiners
	if cfg.noMiners {
		miners = 0

		// Nothing reads the hand-off channel without miners, so drain it.
		driverWG.Add(1)

		go func() {
			defer driverWG.Done()

			for {
				select {
				case <-driverCtx.Done():
					return
				case <-mineCh:
				}
			}
		}()
	}

	for m := 0; m < miners; m++ {
		driverWG.Add(1)

		go func() {
			defer driverWG.Done()

			buf := make([]*chainhash.Hash, 0, tpMineBatch)

			flush := func() {
				if len(buf) == 0 {
					return
				}

				if _, mErr := s.SetMinedMulti(driverCtx, buf, utxo.MinedBlockInfo{
					BlockID: 1, BlockHeight: uint32(curH.Load()), OnLongestChain: true, //nolint:gosec // bounded
				}); mErr == nil {
					totalMined.Add(int64(len(buf)))
				} else if driverCtx.Err() == nil {
					t.Logf("[prune] SetMinedMulti(%d): %v", len(buf), mErr)
				}

				buf = buf[:0]
			}

			tk := time.NewTicker(100 * time.Millisecond)
			defer tk.Stop()

			for {
				select {
				case <-driverCtx.Done():
					return
				case h := <-mineCh:
					hh := h
					buf = append(buf, &hh)

					if len(buf) >= tpMineBatch {
						flush()
					}
				case <-tk.C:
					flush()
				}
			}
		}()
	}

	// Pruner: run continuously, exactly as the ported harness does.
	driverWG.Add(1)

	go func() {
		defer driverWG.Done()

		for {
			if driverCtx.Err() != nil {
				return
			}

			passStart, droppedBefore := time.Now(), tpDropped.Load()
			d, pErr := svc.Prune(driverCtx, uint32(curH.Load()), "bench") //nolint:gosec // bounded
			prunePasses.add(time.Since(passStart), d, tpDropped.Load()-droppedBefore)
			if pErr == nil {
				totalPruned.Add(d)
			} else if driverCtx.Err() == nil {
				t.Logf("[prune] Prune: %v", pErr)
			}

			if d == 0 {
				select {
				case <-driverCtx.Done():
					return
				case <-time.After(5 * time.Millisecond):
				}
			}
		}
	}()

	// Genesis transaction per worker, untimed, fanned out so the create batcher fills.
	parents := make([]*bt.Tx, numWorkers)

	{
		conc := runtime.GOMAXPROCS(0) * 16
		if conc > numWorkers {
			conc = numWorkers
		}

		var (
			gwg    sync.WaitGroup
			genErr atomic.Value
		)

		sem := make(chan struct{}, conc)

		for i := 0; i < numWorkers; i++ {
			i := i
			sem <- struct{}{}

			gwg.Add(1)

			go func() {
				defer gwg.Done()
				defer func() { <-sem }()

				g := tpGenesisTx(i)
				if _, cErr := s.Create(ctx, g, uint32(tpStartHeight)); cErr != nil { //nolint:gosec // bounded
					genErr.Store(cErr)
					return
				}

				parents[i] = g
			}()
		}

		gwg.Wait()

		if e := genErr.Load(); e != nil {
			t.Errorf("genesis create: %v", e.(error))
			cancel()
			driverWG.Wait()

			return nil
		}
	}

	// A worker stops on any error, so the first one is logged: without it a run whose workers
	// all stopped at once reported zero, or a run that lost some of them reported a lower
	// rate, with nothing in the log to say why.
	// THROUGHPUT_SPEND_AND_CREATE=1 writes with SpendAndCreate, as the validator does, in place
	// of the separate Spend and Create the ported harness uses. The plain create batcher
	// dispatches one batch at a time by design, because it serves block application, a single
	// writer; with it the harness measures that queue rather than the validator's path.
	useSpendAndCreate := os.Getenv("THROUGHPUT_SPEND_AND_CREATE") != ""

	var firstErr sync.Once

	logErr := func(where string, err error) {
		firstErr.Do(func() { t.Logf("[worker] first error, at %s; that worker stops: %v", where, err) })
	}

	runPhase := func(dur time.Duration) int64 {
		var (
			ops atomic.Int64
			wg  sync.WaitGroup
		)

		wg.Add(numWorkers)

		deadline := time.Now().Add(dur)

		for w := 0; w < numWorkers; w++ {
			w := w

			go func() {
				defer wg.Done()

				parent := parents[w]
				defer func() { parents[w] = parent }()

				for time.Now().Before(deadline) {
					for gateClosed.Load() {
						gatedPauses.Add(1)

						select {
						case <-driverCtx.Done():
							return
						case <-time.After(5 * time.Millisecond):
						}

						if !time.Now().Before(deadline) {
							return
						}
					}

					h := uint32(curH.Load()) //nolint:gosec // bounded
					child := tpChildTx(parent)
					parentHash := parent.TxIDChainHash()

					// Real transactions arrive un-extended: the input carries only the
					// outpoint. Null the pre-filled fields so the store actually does the
					// decorate read.
					child.Inputs[0].PreviousTxScript = nil
					child.Inputs[0].PreviousTxSatoshis = 0

					if _, err := s.Get(ctx, parentHash, fields.BlockIDs, fields.BlockHeights); err != nil {
						logErr("get", err)

						return
					}

					dreq := tpDecorateReq{tx: child, errCh: make(chan error, 1)}
					decorateBatcher.Put(&dreq)

					if err := <-dreq.errCh; err != nil {
						logErr("decorate", err)

						return
					}

					if useSpendAndCreate {
						// The validator's write path: one call, through the store's concurrent
						// spend-and-create batcher.
						if _, _, err := s.SpendAndCreate(ctx, child, h, utxo.WithLocked(true)); err != nil {
							logErr("spend and create", err)

							return
						}
					} else {
						if _, err := spendOnly(ctx, s, child, h); err != nil {
							logErr("spend", err)

							return
						}

						if _, err := s.Create(ctx, child, h, utxo.WithLocked(true)); err != nil {
							logErr("create", err)

							return
						}
					}

					if err := s.SetLocked(ctx, []chainhash.Hash{*child.TxIDChainHash()}, false); err != nil {
						logErr("unlock", err)

						return
					}

					parent = child

					ops.Add(1)

					select {
					case mineCh <- *child.TxIDChainHash():
					case <-driverCtx.Done():
						return
					}
				}
			}()
		}

		wg.Wait()

		return ops.Load()
	}

	if cfg.warmup > 0 {
		_ = runPhase(cfg.warmup)
	}

	samples := make([]float64, 0, cfg.reps)

	walBefore, err := tpReadWAL(ctx, statPool)
	require.NoError(t, err, "read pg_stat_wal before the measured phase")

	passesBefore := prunePasses.snapshot()

	var measuredOps int64

	for r := 0; r < cfg.reps; r++ {
		if cfg.done != nil {
			select {
			case <-cfg.done:
				r = cfg.reps

				continue
			default:
			}
		}

		start := time.Now()
		ops := runPhase(cfg.measure)
		measuredOps += ops
		elapsed := time.Since(start)

		if elapsed <= 0 {
			continue
		}

		tps := float64(ops) / elapsed.Seconds()
		samples = append(samples, tps)

		if cfg.verbose {
			u, ident, body := tpTableStats(ctx, statPool)
			t.Logf("[rep] %s workers=%d rep=%d/%d tps=%.0f utxo_rows=%d tx_ident_rows=%d tx_body_rows=%d height=%d mined=%d mineCh=%d/%d gatedPauses=%d",
				time.Now().Format("15:04:05"), numWorkers, r+1, cfg.reps, tps, u, ident, body,
				curH.Load(), totalMined.Load(), len(mineCh), cap(mineCh), gatedPauses.Load())
		}
	}

	walAfter, err := tpReadWAL(ctx, statPool)
	require.NoError(t, err, "read pg_stat_wal after the measured phase")

	passes := prunePasses.snapshot().since(passesBefore)

	if measuredOps > 0 {
		n := float64(measuredOps)
		t.Logf("[wal] workers=%d tx=%d records/tx=%.2f fpi/tx=%.3f bytes/tx=%.0f",
			numWorkers, measuredOps, float64(walAfter.records-walBefore.records)/n,
			float64(walAfter.fpi-walBefore.fpi)/n, (walAfter.bytes-walBefore.bytes)/n)
	}

	t.Logf("[prune] passes=%d working=%d reported=%d dropped=%d pass_mean=%s working_mean=%s pass_max=%s",
		passes.n, passes.working, passes.reported, passes.dropped, passes.mean(), passes.workingMean(), passes.max)

	cancel()
	driverWG.Wait()

	u, ident, body := tpTableStats(ctx, statPool)
	t.Logf("[prune] totals: mined=%d prunerReported=%d finalHeight=%d utxo_rows=%d tx_ident_rows=%d tx_body_rows=%d gatedPauses=%d",
		totalMined.Load(), totalPruned.Load(), curH.Load(), u, ident, body, gatedPauses.Load())

	return samples
}

// TestThroughput_UtxosetPruned reports the sustainable balanced throughput of this store
// on the same workload, the same units and the same worker counts as the append-only
// store's TestThroughput_QueueStorePruned.
func TestThroughput_UtxosetPruned(t *testing.T) {
	if os.Getenv("UTXOSET_TEST_DSN") == "" {
		t.Skip("throughput harness needs a real PostgreSQL: set UTXOSET_TEST_DSN")
	}

	cfg := tpDefaultCfg()
	dsn := tpDSN(t)

	statPool, err := pgxpool.New(context.Background(), dsn)
	require.NoError(t, err)

	defer statPool.Close()

	t.Logf("[utxoset pruned] retention=%d heightTick=%dms miners=%d reps=%d warmup=%s measure=%s outputsPerTx=%d workers=%v",
		tpRetention, tpHeightTickMS, tpMiners, cfg.reps, cfg.warmup, cfg.measure, tpTxOutputs, cfg.workers)

	results := make([]string, 0, len(cfg.workers))

	for _, w := range cfg.workers {
		s, stop := tpNewStore(t, dsn)
		samples := tpRunValidator(t, s, w, cfg, statPool)
		stop()

		st := tpSummarize(samples)
		line := fmt.Sprintf("[utxoset pruned] workers=%-6d median=%9.0f mean=%9.0f CV=%5.1f%% range=[%.0f, %.0f] n=%d%s",
			w, st.median, st.mean, st.cv, st.min, st.max, st.n, tpUnstableFlag(st.cv, cfg.unstableCV))
		t.Log(line)

		results = append(results, line)
	}

	for _, line := range results {
		t.Log(line)
	}
}

// tpWAL is a reading of pg_stat_wal. It is server-wide, so the bench's database should be the
// only one writing while it runs.
type tpWAL struct {
	records, fpi int64
	bytes        float64
}

func tpReadWAL(ctx context.Context, pool *pgxpool.Pool) (tpWAL, error) {
	var w tpWAL

	err := pool.QueryRow(ctx, `SELECT wal_records, wal_fpi, wal_bytes::float8 FROM pg_stat_wal`).Scan(&w.records, &w.fpi, &w.bytes)

	return w, err
}

// tpPassStats is the pruner's pass durations, so a change to the write path can show the pruner
// keeps its pace. A working pass is one that reported something reclaimed.
type tpPassStats struct {
	n, working, reported, dropped int64
	total, workingTime            time.Duration
	max                           time.Duration
}

// since is the passes between an earlier reading and this one; max stays the whole run's.
func (p tpPassStats) since(before tpPassStats) tpPassStats {
	return tpPassStats{n: p.n - before.n, working: p.working - before.working,
		reported: p.reported - before.reported, dropped: p.dropped - before.dropped, total: p.total - before.total,
		workingTime: p.workingTime - before.workingTime, max: p.max}
}

func (p tpPassStats) mean() time.Duration {
	if p.n == 0 {
		return 0
	}

	return p.total / time.Duration(p.n)
}

func (p tpPassStats) workingMean() time.Duration {
	if p.working == 0 {
		return 0
	}

	return p.workingTime / time.Duration(p.working)
}

// tpPassTimes is tpPassStats shared by the pruner goroutine and the reader.
type tpPassTimes struct {
	mu    sync.Mutex
	stats tpPassStats
}

// add records one pass: its duration, the records it reported and the partitions it dropped. A
// working pass is one that did either.
func (p *tpPassTimes) add(d time.Duration, reported, dropped int64) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.stats.n++
	p.stats.total += d
	p.stats.reported += reported
	p.stats.dropped += dropped
	p.stats.max = max(p.stats.max, d)

	if reported > 0 || dropped > 0 {
		p.stats.working++
		p.stats.workingTime += d
	}
}

func (p *tpPassTimes) snapshot() tpPassStats {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.stats
}

// tpDropped is the partitions the pruner has dropped, across every store the bench opens.
var tpDropped atomic.Int64

// tpDropLogger counts the partitions the pruner reports dropping. The pruner returns zero records
// processed whatever it drops and logs each drop instead, so its log is where a pass's drops show.
type tpDropLogger struct {
	ulogger.TestLogger
	dropped *atomic.Int64
}

func (l tpDropLogger) Infof(format string, args ...interface{}) {
	if strings.HasPrefix(format, "[utxoset] pruner dropped %d") && len(args) > 0 {
		if n, ok := args[0].(int); ok {
			l.dropped.Add(int64(n))
		}
	}
}

func (l tpDropLogger) New(string, ...ulogger.Option) ulogger.Logger { return l }

func (l tpDropLogger) Duplicate(...ulogger.Option) ulogger.Logger { return l }

// TestScratchDatabaseNamesExcludeALiveNetwork pins the guard that stops the throughput bench from
// dropping a live store's tables: teranode_testnet holds "test" but is not a test database.
func TestScratchDatabaseNamesExcludeALiveNetwork(t *testing.T) {
	for name, want := range map[string]bool{
		"teranode_test": true, "utxoset_bench": true, "teranode-test-3": true, "bench2": true,
		"teranode_testnet": false, "testnet": false, "teranode_mainnet": false, "benchmarks": false,
	} {
		require.Equal(t, want, isScratchDatabaseName(name), name)
	}
}

// tpPreloadBlock creates n unmined transactions through the validator's path, created locked and
// then released by the two-phase commit, as a block's transactions are before the block arrives.
// They are distinct from every load worker's chain (byte 4 of the funding outpoint is 0xEE, the
// workers' is 0xFF).
func tpPreloadBlock(t *testing.T, s *Store, n int, height uint32) []chainhash.Hash {
	t.Helper()

	ctx := context.Background()
	hashes := make([]chainhash.Hash, n)

	var (
		wg      sync.WaitGroup
		loadErr atomic.Value
	)

	sem := make(chan struct{}, 4096)

	for i := 0; i < n; i++ {
		i := i
		sem <- struct{}{}

		wg.Add(1)

		go func() {
			defer wg.Done()
			defer func() { <-sem }()

			tx := bt.NewTx()
			tx.Version = 1

			var h [32]byte

			h[0], h[1], h[2], h[3], h[4] = byte(i), byte(i>>8), byte(i>>16), byte(i>>24), 0xEE

			prev, _ := chainhash.NewHash(h[:])
			_ = tx.From(prev.String(), 0, tpP2PKHScript().String(), 100_000_000)
			tx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x00})
			_ = tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 50_000_000)
			tpPadOutputs(tx)

			if _, err := s.Create(ctx, tx, height, utxo.WithLocked(true)); err != nil {
				loadErr.Store(err)

				return
			}

			hashes[i] = *tx.TxIDChainHash()
		}()
	}

	wg.Wait()

	if e := loadErr.Load(); e != nil {
		t.Fatalf("preload create: %v", e.(error))
	}

	for i := 0; i < n; i += 1024 {
		end := min(i+1024, n)
		require.NoError(t, s.SetLocked(ctx, hashes[i:end], false))
	}

	return hashes
}

// tpMineWaits is one sampled tally of what the database's client backends were doing.
type tpMineWaits struct {
	mu      sync.Mutex
	samples int
	counts  map[string]int
}

func (w *tpMineWaits) sample(ctx context.Context, pool *pgxpool.Pool, mineApp string) {
	rows, err := pool.Query(ctx, `
SELECT CASE WHEN application_name = $1 THEN 'mine' ELSE 'load' END,
       state,
       COALESCE(wait_event_type || ':' || wait_event, 'CPU'),
       count(*)
  FROM pg_stat_activity
 WHERE datname = current_database() AND backend_type = 'client backend' AND pid <> pg_backend_pid()
   AND state <> 'idle'
 GROUP BY 1, 2, 3`, mineApp)
	if err != nil {
		return
	}

	defer rows.Close()

	w.mu.Lock()
	defer w.mu.Unlock()

	w.samples++

	for rows.Next() {
		var (
			who, state, wait string
			c                int
		)

		if rows.Scan(&who, &state, &wait, &c) == nil {
			w.counts[who+" "+state+" "+wait] += c
		}
	}
}

func (w *tpMineWaits) report(t *testing.T) {
	w.mu.Lock()
	defer w.mu.Unlock()

	keys := make([]string, 0, len(w.counts))
	for k := range w.counts {
		keys = append(keys, k)
	}

	sort.Slice(keys, func(i, j int) bool { return w.counts[keys[i]] > w.counts[keys[j]] })

	for _, k := range keys {
		mean := float64(w.counts[k]) / float64(max(w.samples, 1))
		if mean < 0.05 {
			continue
		}

		t.Logf("[waits] %-60s mean=%.2f", k, mean)
	}
}

// tpServerWAL reads the server's WAL counters.
func tpServerWAL(ctx context.Context, pool *pgxpool.Pool) (records, fpi, bytes int64) {
	_ = pool.QueryRow(ctx, `SELECT wal_records, wal_fpi, wal_bytes::bigint FROM pg_stat_wal`).Scan(&records, &fpi, &bytes)

	return records, fpi, bytes
}

// TestThroughput_MineBlockUnderLoad times marking one block mined in block validation's shape
// (one goroutine per subtree, serial SetMinedMulti calls) while the validator's create and spend
// path runs beside it. Skipped without UTXOSET_TEST_DSN; the knobs are the THROUGHPUT_MINE_* reads below.
func TestThroughput_MineBlockUnderLoad(t *testing.T) {
	if os.Getenv("UTXOSET_TEST_DSN") == "" {
		t.Skip("throughput harness needs a real PostgreSQL: set UTXOSET_TEST_DSN")
	}

	const mineApp = "utxoset-mine"

	var (
		subtrees    = tpEnvInt("THROUGHPUT_MINE_SUBTREES", 1)
		subtreeSize = tpEnvInt("THROUGHPUT_MINE_SUBTREE_SIZE", 1<<20)
		batch       = tpEnvInt("THROUGHPUT_MINE_BATCH", 1024)
		streams     = tpEnvInt("THROUGHPUT_MINE_STREAMS", 1)
		minePool    = tpEnvInt("THROUGHPUT_MINE_POOL", 128)
		settle      = time.Duration(tpEnvInt("THROUGHPUT_MINE_SETTLE_MS", 10000)) * time.Millisecond
		loads       = []int{0}
	)

	if v := os.Getenv("THROUGHPUT_MINE_LOAD_WORKERS"); v != "" {
		loads = loads[:0]

		for _, part := range strings.Split(v, ",") {
			n, err := strconv.Atoi(strings.TrimSpace(part))
			require.NoError(t, err)

			loads = append(loads, n)
		}
	}

	dsn := tpDSN(t)
	ctx := context.Background()

	for _, workers := range loads {
		s, stop := tpNewStore(t, dsn)
		require.NoError(t, s.SetBlockHeight(uint32(tpStartHeight))) //nolint:gosec // bounded

		statPool, err := pgxpool.New(ctx, dsn)
		require.NoError(t, err)

		_, _ = statPool.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS pg_stat_statements`)

		preStart := time.Now()
		hashes := tpPreloadBlock(t, s, subtrees*subtreeSize, uint32(tpStartHeight)) //nolint:gosec // bounded
		t.Logf("[mine] preloaded %d transactions in %s", len(hashes), time.Since(preStart).Round(time.Millisecond))

		_, err = statPool.Exec(ctx, `CHECKPOINT`)
		require.NoError(t, err)

		mineURL, err := url.Parse(dsn)
		require.NoError(t, err)

		q := mineURL.Query()
		q.Set("pool_max_conns", strconv.Itoa(minePool))
		q.Set("application_name", mineApp)
		mineURL.RawQuery = q.Encode()

		tSettings := test.CreateBaseTestSettings(t)
		tSettings.UtxoStore.DBTimeout = 10 * time.Minute
		tSettings.GlobalBlockHeightRetention = tpRetention
		tSettings.UtxoStore.BlockHeightRetentionAdjustment = 0

		mineStore, err := New(ctx, ulogger.TestLogger{}, tSettings, mineURL)
		require.NoError(t, err)

		done := make(chan struct{})

		var (
			loadWG      sync.WaitGroup
			loadSamples []float64
		)

		if workers > 0 {
			cfg := tpDefaultCfg()
			cfg.reps = 1 << 20
			cfg.warmup = 3 * time.Second
			cfg.measure = 5 * time.Second
			cfg.done = done
			cfg.noMiners = true

			loadWG.Add(1)

			go func() {
				defer loadWG.Done()

				loadSamples = tpRunValidator(t, s, workers, cfg, statPool)
			}()

			time.Sleep(settle)
		}

		height := s.GetBlockHeight()
		require.NoError(t, mineStore.SetBlockHeight(height))

		_, _ = statPool.Exec(ctx, `SELECT pg_stat_statements_reset()`)
		r0, f0, b0 := tpServerWAL(ctx, statPool)

		waits := &tpMineWaits{counts: map[string]int{}}
		sampCtx, sampStop := context.WithCancel(ctx)

		var sampWG sync.WaitGroup

		sampWG.Add(1)

		go func() {
			defer sampWG.Done()

			tk := time.NewTicker(200 * time.Millisecond)
			defer tk.Stop()

			for {
				select {
				case <-sampCtx.Done():
					return
				case <-tk.C:
					waits.sample(sampCtx, statPool, mineApp)
				}
			}
		}()

		var (
			latMu   sync.Mutex
			lat     []time.Duration
			gaps    atomic.Int64
			mineErr atomic.Value
			mineWG  sync.WaitGroup
		)

		mineStart := time.Now()

		for job := 0; job < subtrees*streams; job++ {
			st, k := job/streams, job%streams

			mineWG.Add(1)

			go func() {
				defer mineWG.Done()

				info := utxo.MinedBlockInfo{BlockID: 2, BlockHeight: height, SubtreeIdx: st, OnLongestChain: true}
				each := (subtreeSize + streams - 1) / streams
				hi := min(st*subtreeSize+(k+1)*each, (st+1)*subtreeSize)
				lo := min(st*subtreeSize+k*each, hi) // the last streams can be empty when streams does not divide the subtree
				part := hashes[lo:hi]
				local := make([]time.Duration, 0, len(part)/batch+1)
				buf := make([]*chainhash.Hash, 0, batch)

				for i := 0; i < len(part); i += batch {
					buf = buf[:0]
					for j := i; j < min(i+batch, len(part)); j++ {
						buf = append(buf, &part[j])
					}

					c0 := time.Now()

					out, err := mineStore.SetMinedMulti(ctx, buf, info)
					if err != nil {
						mineErr.Store(err)

						return
					}

					local = append(local, time.Since(c0))

					for _, h := range buf {
						if !slices.Contains(out[*h], info.BlockID) {
							gaps.Add(1)
						}
					}
				}

				latMu.Lock()
				lat = append(lat, local...)
				latMu.Unlock()
			}()
		}

		mineWG.Wait()

		mineDur := time.Since(mineStart)

		sampStop()
		sampWG.Wait()

		r1, f1, b1 := tpServerWAL(ctx, statPool)

		close(done)
		loadWG.Wait()

		if e := mineErr.Load(); e != nil {
			t.Fatalf("mine: %v", e.(error))
		}

		sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })

		pct := func(p float64) time.Duration {
			if len(lat) == 0 {
				return 0
			}

			return lat[min(int(p*float64(len(lat))), len(lat)-1)]
		}

		ld := tpSummarize(loadSamples)
		n := float64(len(hashes))

		t.Logf("[mine] load_workers=%d load_tps_median=%.0f subtrees=%d streams=%d subtree_size=%d batch=%d calls=%d wall=%s per_million=%s call_p50=%s p90=%s p99=%s max=%s gaps=%d",
			workers, ld.median, subtrees, streams, subtreeSize, batch, len(lat), mineDur.Round(time.Millisecond),
			time.Duration(float64(mineDur)/n*1e6).Round(time.Millisecond),
			pct(0.5).Round(time.Microsecond), pct(0.9).Round(time.Microsecond), pct(0.99).Round(time.Microsecond), pct(1).Round(time.Microsecond), gaps.Load())
		t.Logf("[mine-wal] server-wide over the mine window: records=%d fpi=%d bytes=%d records_per_mined_tx=%.2f",
			r1-r0, f1-f0, b1-b0, float64(r1-r0)/n)

		waits.report(t)

		rows, err := statPool.Query(ctx, `
SELECT calls, round(total_exec_time)::bigint, round(mean_exec_time::numeric, 3)::float8, rows,
       wal_records, wal_fpi, shared_blks_hit, shared_blks_read, shared_blks_dirtied,
       left(regexp_replace(query, '\s+', ' ', 'g'), 120)
  FROM pg_stat_statements
 WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
 ORDER BY total_exec_time DESC LIMIT 30`)
		if err == nil {
			for rows.Next() {
				var (
					calls, totalMS, nrows, walRec, walFPI, hit, read, dirtied int64
					meanMS                                                    float64
					query                                                     string
				)

				if rows.Scan(&calls, &totalMS, &meanMS, &nrows, &walRec, &walFPI, &hit, &read, &dirtied, &query) == nil {
					t.Logf("[stmt] calls=%-7d total_ms=%-8d mean_ms=%-8.3f rows=%-9d wal_rec=%-9d fpi=%-7d hit=%-10d read=%-8d dirtied=%-8d %s",
						calls, totalMS, meanMS, nrows, walRec, walFPI, hit, read, dirtied, query)
				}
			}

			rows.Close()
		} else {
			t.Logf("[stmt] pg_stat_statements unavailable: %v", err)
		}

		_ = mineStore.Close(ctx)

		statPool.Close()
		stop()
	}
}
