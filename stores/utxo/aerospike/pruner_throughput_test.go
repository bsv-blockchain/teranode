package aerospike_test

import (
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	astore "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	apruner "github.com/bsv-blockchain/teranode/stores/utxo/aerospike/pruner"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// TestPrunerThroughput measures one Aerospike prune pass against a real
// container, so the same file can be run on upstream main and on a branch and
// the numbers compared. It drives only the store and pruner API both share.
//
// It is skipped unless TERANODE_PRUNER_BENCH=1. TERANODE_PRUNER_BENCH_CHILDREN
// sets the prunable children per workload (default 5000) and
// TERANODE_PRUNER_BENCH_RUNS the passes per workload (default 3).
// TERANODE_PRUNER_BENCH_CHUNK overrides pruner_utxoChunkSize, so a pass can be
// given many chunks per partition worker without seeding millions of records.
// TERANODE_PRUNER_BENCH_DELAY (for example "1ms") adds that one-way delay to
// the Aerospike container's network after seeding, through a sidecar running
// tc netem in the container's network namespace; it needs the docker CLI and
// the alpine image.
//
// Each workload seeds chains of parent, child and grandchild, mined, so that
// only the children are fully spent and due for deletion. The parents keep an
// unspent output and so survive, which is what makes the pruner write a replay
// marker on them. Per pass it reports wall time, children deleted per second,
// and the server's own batch counters, which count every branch's calls the
// same way.
//
// Without a delay the container's round trip is well under a millisecond,
// which hides exactly the cost of extra serial batches, so compare wall times
// with a delay set. The batch counts compare the same either way.
//
// TERANODE_PRUNER_BENCH_LANES (off or shadow) runs the lane_shapes workload
// instead, at that utxostore_laneMigration with retention 10, as on the scale
// environment: children of one to three outputs, every 50th paged, each fully
// spent by one grandchild, with lane positions on every create and spend at
// shadow. It also reports the bytes the server sent, the test process's CPU
// time and the lane rule's own time, per child deleted.
func TestPrunerThroughput(t *testing.T) {
	t.Parallel()

	if os.Getenv("TERANODE_PRUNER_BENCH") != "1" {
		t.Skip("set TERANODE_PRUNER_BENCH=1 to run the pruner throughput benchmark")
	}

	children := pruneEnvInt(t, "TERANODE_PRUNER_BENCH_CHILDREN", 5000)
	runs := pruneEnvInt(t, "TERANODE_PRUNER_BENCH_RUNS", 3)

	workloads := []pruneWorkload{
		// Every child spends one output of its own parent.
		{name: "one_parent", parentsPerChild: 1, inputsPerParent: 1},
		// Every child spends one output of each of four parents.
		{name: "four_parents", parentsPerChild: 4, inputsPerParent: 1},
		// Every child spends eight outputs of one parent, a consolidation.
		{name: "consolidation", parentsPerChild: 1, inputsPerParent: 8},
	}

	if lanes := os.Getenv("TERANODE_PRUNER_BENCH_LANES"); lanes != "" {
		workloads = []pruneWorkload{{name: "lane_shapes_" + lanes, parentsPerChild: 1, inputsPerParent: 1, lanes: lanes}}
	}

	for _, w := range workloads {
		t.Run(w.name, func(t *testing.T) {
			results := make([]pruneResult, 0, runs)

			for run := 0; run < runs; run++ {
				results = append(results, runPruneWorkload(t, w, children))
			}

			reportPruneResults(t, w, results)
		})
	}
}

type pruneWorkload struct {
	name            string
	parentsPerChild int
	inputsPerParent int
	// lanes is the lane_shapes workload's utxostore_laneMigration, empty for the others.
	lanes string
}

type pruneResult struct {
	deleted  int64
	elapsed  time.Duration
	counters map[string]int64
	// The lane_shapes workload's extras: bytes the container sent, the test process's CPU time,
	// the lane rule's time, the records it judged and those it judged settled, which shows the
	// spends carried their positions and each was looked up.
	sentBytes int64
	cpu       time.Duration
	judge     time.Duration
	judged    float64
	settled   float64
}

// pruneCounters are the server statistics read around a pass: batch requests
// from the node statistics, batch sub-transactions from the namespace.
var pruneCounters = []string{
	"batch_index_initiate",
	"batch_sub_read_success",
	"batch_sub_write_success",
	"batch_sub_delete_success",
	"batch_sub_udf_complete",
	"batch_sub_read_not_found",
	"batch_sub_write_filtered_out",
}

func runPruneWorkload(t *testing.T, w pruneWorkload, children int) pruneResult {
	t.Helper()

	logger := ulogger.New("pruner-throughput")
	s := test.CreateBaseTestSettings(t)
	s.UtxoStore.DisableDAHCleaner = false

	if chunk := pruneEnvInt(t, "TERANODE_PRUNER_BENCH_CHUNK", 0); chunk > 0 {
		s.Pruner.UTXOChunkSize = chunk
	}

	if w.lanes != "" {
		s.GlobalBlockHeightRetention = 10
		s.UtxoStore.LaneMigration = settings.LaneMigrationOff

		if w.lanes == "shadow" {
			s.UtxoStore.LaneMigration = settings.LaneMigrationShadow
		}
	}

	client, store, ctx, cleanup := initAerospikeOwnServer(t, s, logger)
	defer cleanup()

	require.NoError(t, store.SetBlockHeight(1000))

	var kids []*chainhash.Hash

	if w.lanes != "" {
		kids = seedLaneShapes(t, ctx, store, children)
		startLaneReader(t, s, w.lanes == "shadow", children)
	} else {
		seedPruneWorkload(t, ctx, store, w, children)
	}

	astore.UsePrunerServiceForTest(t)

	require.NoError(t, store.CreateIndexIfNotExists(ctx, apruner.IndexName, fields.DeleteAtHeight.String(), aerospike.NUMERIC))
	require.NoError(t, store.WaitForIndexReady(ctx, apruner.IndexName))

	svc, err := store.GetPrunerService()
	require.NoError(t, err)

	pruner := svc.(*apruner.Service)
	pruner.Start(ctx)

	// Prune refuses until Start has seen the DAH index ready; height 1 has
	// nothing due, so this only waits for readiness.
	require.Eventually(t, func() bool {
		_, err := pruner.Prune(ctx, 1, "pruner-throughput-ready")
		return err == nil
	}, 30*time.Second, 50*time.Millisecond)

	if delay := os.Getenv("TERANODE_PRUNER_BENCH_DELAY"); delay != "" {
		addNetworkDelay(t, client, delay)
	}

	before := readPruneCounters(t, client, store.GetNamespace())

	var sentBefore int64

	cpuBefore, judgeBefore, judgedBefore, settledBefore := processCPU(t), laneJudgeSeconds(t), laneJudged(t, ""), laneJudged(t, "settled")

	if w.lanes != "" {
		sentBefore = containerSentBytes(t, client)
	}

	start := time.Now()

	deleted, err := pruner.Prune(ctx, 1300, "pruner-throughput")
	require.NoError(t, err)

	elapsed := time.Since(start)
	after := readPruneCounters(t, client, store.GetNamespace())

	result := pruneResult{deleted: deleted, elapsed: elapsed}

	if w.lanes != "" {
		// A paged child's page is deleted with it, and counted as a record of its own.
		pages := 0
		for n := range children {
			if laneShapeOutputs(n, store.GetUtxoBatchSize()) > store.GetUtxoBatchSize() {
				pages++
			}
		}

		// A page the query returns after its master's batch deleted it is not counted again.
		require.GreaterOrEqual(t, deleted, int64(children), "every seeded child must be pruned")
		require.LessOrEqual(t, deleted, int64(children+pages), "nothing but the children and their pages is pruned")

		result.sentBytes = containerSentBytes(t, client) - sentBefore
		result.cpu = processCPU(t) - cpuBefore
		result.judge = time.Duration((laneJudgeSeconds(t) - judgeBefore) * float64(time.Second))
		result.judged = laneJudged(t, "") - judgedBefore
		result.settled = laneJudged(t, "settled") - settledBefore

		if w.lanes == "shadow" {
			// A page another worker deleted first leaves its master unread, so not every verdict settles.
			require.Equal(t, float64(children), result.judged, "every child is judged once")
			require.Greater(t, result.settled, 0.95*float64(children), "the spends carried their positions")
		} else {
			require.Zero(t, result.judged, "nothing is judged at off")
		}

		// Read after the measurements, so the reads are not counted.
		for _, kid := range kids {
			key, kerr := aerospike.NewKey(store.GetNamespace(), store.GetSet(), uaerospike.CalculateKeySourceInternal(kid, 0))
			require.NoError(t, kerr)

			exists, eerr := client.Exists(nil, key)
			require.NoError(t, eerr)
			require.False(t, exists, "every seeded child is pruned")
		}
	} else {
		require.Equal(t, int64(children), deleted, "every seeded child must be pruned and nothing else")
	}

	result.counters = make(map[string]int64, len(pruneCounters))
	for _, name := range pruneCounters {
		result.counters[name] = after[name] - before[name]
	}

	return result
}

// laneShapeOutputs is the lane_shapes child's output count by its number: one to three, and every
// 50th a paged child, one output past a record.
func laneShapeOutputs(n, batch int) int {
	if n%50 == 49 {
		return batch + 1
	}

	return 1 + n%3
}

// laneShapePosition is the lane position of child n (spender false) or its grandchild, all in lane 9.
func laneShapePosition(n int, spender bool) uint64 {
	p := uint64(2*n + 1) //nolint:gosec // a small test index
	if spender {
		p++
	}

	return lane.Pack(9, p)
}

// seedLaneShapes writes children parents, each child spending its parent's first output, with one to
// three outputs of its own (laneShapeOutputs), all spent by one grandchild (a paged child by several). Parents keep an unspent
// output and survive; parents and children are mined at 1000, grandchildren at 1001, so only the
// children become due. At shadow every create and spend carries a lane position.
func seedLaneShapes(t *testing.T, ctx context.Context, store *astore.Store, children int) []*chainhash.Hash {
	t.Helper()

	const workers = 32

	batch := store.GetUtxoBatchSize()

	var (
		mu       sync.Mutex
		mined    []*chainhash.Hash
		minedTop []*chainhash.Hash
		kids     []*chainhash.Hash
		wg       sync.WaitGroup
	)

	jobs := make(chan int)
	errs := make(chan error, workers)

	seed := func(n int) error {
		parent := bt.NewTx()

		seed := chainhash.HashH([]byte(fmt.Sprintf("pruner-lane-shapes-%d", n)))
		if err := parent.From(seed.String(), 0, "51", 1_000_000); err != nil {
			return err
		}

		for range 2 {
			if err := parent.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 400_000); err != nil {
				return err
			}
		}

		if _, err := store.Create(ctx, parent, 1000); err != nil {
			return err
		}

		child := bt.NewTx()
		if err := child.From(parent.TxID(), 0, parent.Outputs[0].LockingScript.String(), parent.Outputs[0].Satoshis); err != nil {
			return err
		}

		outputs := laneShapeOutputs(n, batch)
		for range outputs {
			if err := child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1_000); err != nil {
				return err
			}
		}

		if _, _, err := store.SpendAndCreate(ctx, child, 1000, utxo.WithLanePosition(laneShapePosition(n, false))); err != nil {
			return err
		}

		// A paged child is spent eight outputs a grandchild: one spend of every output would send
		// them all to one record at once, which the server refuses as a hot key.
		var grandchildren []*chainhash.Hash

		for first := 0; first < outputs; first += 8 {
			grandchild := bt.NewTx()

			for o := first; o < min(first+8, outputs); o++ {
				if err := grandchild.From(child.TxID(), uint32(o), child.Outputs[o].LockingScript.String(), child.Outputs[o].Satoshis); err != nil { //nolint:gosec // a small test index
					return err
				}
			}

			if err := grandchild.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 500); err != nil {
				return err
			}

			if _, _, err := store.SpendAndCreate(ctx, grandchild, 1001, utxo.WithLanePosition(laneShapePosition(n, true))); err != nil {
				return err
			}

			grandchildren = append(grandchildren, grandchild.TxIDChainHash())
		}

		mu.Lock()
		mined = append(mined, parent.TxIDChainHash(), child.TxIDChainHash())
		kids = append(kids, child.TxIDChainHash())
		minedTop = append(minedTop, grandchildren...)
		mu.Unlock()

		return nil
	}

	for range workers {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for n := range jobs {
				if err := seed(n); err != nil {
					errs <- err
					return
				}
			}
		}()
	}

	for n := 0; n < children; n++ {
		select {
		case jobs <- n:
		case err := <-errs:
			close(jobs)
			wg.Wait()
			require.NoError(t, err)
		}
	}

	close(jobs)
	wg.Wait()

	select {
	case err := <-errs:
		require.NoError(t, err)
	default:
	}

	setMinedInBatches(t, ctx, store, mined, 1000)
	setMinedInBatches(t, ctx, store, minedTop, 1001)

	return kids
}

// startLaneReader gives the process the lane reader shadow needs: an index of a main chain of heights
// 1 to 300, built at the settings' lane depth (10 for this workload, as on scale), in which block 250
// took every child's and grandchild's position, 50 blocks deep, so each is settled. At off it leaves
// the process without a reader.
func startLaneReader(t *testing.T, s *settings.Settings, shadow bool, children int) {
	t.Helper()

	t.Cleanup(func() { lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil) })

	if !shadow {
		lanereader.Start(context.Background(), nil, s, nil)
		require.Nil(t, lanereader.Current())

		return
	}

	hash := func(id uint32) chainhash.Hash {
		var h chainhash.Hash
		binary.LittleEndian.PutUint32(h[:], id)
		h[31] = 7

		return h
	}

	idx := lane.NewIndex(s.LaneDepth())

	for h := uint32(1); h <= 300; h++ {
		taken := roaring64.BitmapOf(uint64(h))
		laneID := uint8(250)

		if h == 250 {
			taken = roaring64.New()
			taken.AddRange(1, uint64(2*children+1)) //nolint:gosec // a small test count
			laneID = 9
		}

		rows, err := lane.BuildMapRows(laneID, taken)
		require.NoError(t, err)

		require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: h, Height: h, Hash: hash(h), Parent: hash(h - 1)}, rows))
	}

	require.NoError(t, idx.SetTip(hash(300)))

	lanereader.InstallIndex(ulogger.TestLogger{}, idx)
	require.NotNil(t, lanereader.Current())
}

// containerSentBytes is the bytes the Aerospike container has sent on its interface.
func containerSentBytes(t *testing.T, client *uaerospike.Client) int64 {
	t.Helper()

	port := client.GetNodes()[0].GetHost().Port

	id, err := exec.Command("docker", "ps", "-q", "--filter", fmt.Sprintf("publish=%d", port)).Output()
	require.NoError(t, err)

	out, err := exec.Command("docker", "exec", strings.TrimSpace(string(id)), "cat", "/sys/class/net/eth0/statistics/tx_bytes").Output()
	require.NoError(t, err)

	n, err := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
	require.NoError(t, err)

	return n
}

// processCPU is the test process's user and system CPU time so far.
func processCPU(t *testing.T) time.Duration {
	t.Helper()

	var ru syscall.Rusage
	require.NoError(t, syscall.Getrusage(syscall.RUSAGE_SELF, &ru))

	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

// laneJudgeSeconds and laneJudged read the Aerospike pruner's lane rule time and verdict count.
func laneJudgeSeconds(t *testing.T) float64 {
	return laneCounterSum(t, "teranode_lane_pruner_judge_seconds_total", "")
}

// laneJudged is the verdicts counted with reason, every reason when empty.
func laneJudged(t *testing.T, reason string) float64 {
	return laneCounterSum(t, "teranode_lane_pruner_verdicts_total", reason)
}

func laneCounterSum(t *testing.T, name, reason string) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	var sum float64

	for _, f := range families {
		if f.GetName() != name {
			continue
		}

		for _, m := range f.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}

			if labels["store"] == lanereader.PruneStoreAerospike && (reason == "" || labels["reason"] == reason) {
				sum += m.GetCounter().GetValue()
			}
		}
	}

	return sum
}

// seedPruneWorkload writes `children` chains. For each child it creates its
// parents with one output more than the child spends, so every parent keeps
// an unspent output and survives; the child has one output, spent by a
// grandchild that also survives. Parents and children are mined at 1000, the
// grandchildren at 1001, so only the children become due.
func seedPruneWorkload(t *testing.T, ctx context.Context, store *astore.Store, w pruneWorkload, children int) {
	t.Helper()

	const workers = 32

	var (
		mu       sync.Mutex
		mined    []*chainhash.Hash
		minedTop []*chainhash.Hash
	)

	jobs := make(chan int)
	errs := make(chan error, workers)

	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for n := range jobs {
				hashes, grandchild, err := seedChain(ctx, store, w, n)
				if err != nil {
					errs <- err
					return
				}

				mu.Lock()
				mined = append(mined, hashes...)
				minedTop = append(minedTop, grandchild)
				mu.Unlock()
			}
		}()
	}

	for n := 0; n < children; n++ {
		select {
		case jobs <- n:
		case err := <-errs:
			close(jobs)
			wg.Wait()
			require.NoError(t, err)
		}
	}

	close(jobs)
	wg.Wait()

	select {
	case err := <-errs:
		require.NoError(t, err)
	default:
	}

	setMinedInBatches(t, ctx, store, mined, 1000)
	setMinedInBatches(t, ctx, store, minedTop, 1001)
}

func seedChain(ctx context.Context, store *astore.Store, w pruneWorkload, n int) ([]*chainhash.Hash, *chainhash.Hash, error) {
	child := bt.NewTx()
	hashes := make([]*chainhash.Hash, 0, w.parentsPerChild+1)

	for p := 0; p < w.parentsPerChild; p++ {
		parent := bt.NewTx()

		seed := chainhash.HashH([]byte(fmt.Sprintf("pruner-throughput-%d-%d", n, p)))
		if err := parent.From(seed.String(), 0, "51", 1_000_000); err != nil {
			return nil, nil, err
		}

		for o := 0; o <= w.inputsPerParent; o++ {
			if err := parent.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 4000); err != nil {
				return nil, nil, err
			}
		}

		if _, err := store.Create(ctx, parent, 1000); err != nil {
			return nil, nil, err
		}

		hashes = append(hashes, parent.TxIDChainHash())

		for o := 0; o < w.inputsPerParent; o++ {
			if err := child.From(parent.TxID(), uint32(o), parent.Outputs[o].LockingScript.String(), parent.Outputs[o].Satoshis); err != nil {
				return nil, nil, err
			}
		}
	}

	if err := child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 3000); err != nil {
		return nil, nil, err
	}

	if _, _, err := store.SpendAndCreate(ctx, child, 1000); err != nil {
		return nil, nil, err
	}

	hashes = append(hashes, child.TxIDChainHash())

	grandchild := bt.NewTx()
	if err := grandchild.From(child.TxID(), 0, child.Outputs[0].LockingScript.String(), child.Outputs[0].Satoshis); err != nil {
		return nil, nil, err
	}

	if err := grandchild.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 2000); err != nil {
		return nil, nil, err
	}

	if _, _, err := store.SpendAndCreate(ctx, grandchild, 1001); err != nil {
		return nil, nil, err
	}

	return hashes, grandchild.TxIDChainHash(), nil
}

func setMinedInBatches(t *testing.T, ctx context.Context, store *astore.Store, hashes []*chainhash.Hash, height uint32) {
	t.Helper()

	const batch = 500

	for i := 0; i < len(hashes); i += batch {
		end := min(i+batch, len(hashes))

		_, err := store.SetMinedMulti(ctx, hashes[i:end], utxo.MinedBlockInfo{BlockID: height, BlockHeight: height, OnLongestChain: true})
		require.NoError(t, err)
	}
}

// readPruneCounters sums the named statistics over every node, from the node
// statistics and the namespace statistics.
func readPruneCounters(t *testing.T, client *uaerospike.Client, namespace string) map[string]int64 {
	t.Helper()

	totals := make(map[string]int64, len(pruneCounters))
	policy := aerospike.NewInfoPolicy()

	for _, node := range client.GetNodes() {
		info, err := node.RequestInfo(policy, "statistics", "namespace/"+namespace)
		require.NoError(t, err)

		for _, section := range info {
			for _, pair := range strings.Split(section, ";") {
				name, value, ok := strings.Cut(pair, "=")
				if !ok {
					continue
				}

				for _, want := range pruneCounters {
					if name == want {
						if v, err := strconv.ParseInt(value, 10, 64); err == nil {
							totals[name] += v
						}
					}
				}
			}
		}
	}

	return totals
}

func reportPruneResults(t *testing.T, w pruneWorkload, results []pruneResult) {
	t.Helper()

	elapsed := make([]time.Duration, 0, len(results))
	for _, r := range results {
		elapsed = append(elapsed, r.elapsed)
	}

	sort.Slice(elapsed, func(i, j int) bool { return elapsed[i] < elapsed[j] })

	median := elapsed[len(elapsed)/2]
	deleted := results[0].deleted

	var b strings.Builder

	fmt.Fprintf(&b, "PRUNEBENCH delay=%s chunk=%s workload=%s children=%d parents_per_child=%d inputs_per_parent=%d runs=%d", os.Getenv("TERANODE_PRUNER_BENCH_DELAY"), os.Getenv("TERANODE_PRUNER_BENCH_CHUNK"), w.name, deleted, w.parentsPerChild, w.inputsPerParent, len(results))
	fmt.Fprintf(&b, " median=%s min=%s max=%s children_per_s=%.0f", median.Round(time.Millisecond), elapsed[0].Round(time.Millisecond), elapsed[len(elapsed)-1].Round(time.Millisecond), float64(deleted)/median.Seconds())

	for _, name := range pruneCounters {
		v := results[0].counters[name]
		fmt.Fprintf(&b, " %s=%d", name, v)
	}

	fmt.Fprintf(&b, " batches_per_1000_children=%.1f", 1000*float64(results[0].counters["batch_index_initiate"])/float64(deleted))

	if w.lanes != "" {
		var sent, cpu, judge, judged, settled float64

		for _, r := range results {
			per := float64(r.deleted) * float64(len(results))
			sent += float64(r.sentBytes) / per
			cpu += float64(r.cpu.Nanoseconds()) / per
			judge += float64(r.judge.Nanoseconds()) / per
			judged += r.judged / float64(len(results))
			settled += r.settled / float64(len(results))
		}

		fmt.Fprintf(&b, " sent_bytes_per_record=%.0f cpu_ns_per_record=%.0f judge_ns_per_record=%.0f judged_per_pass=%.0f settled_per_pass=%.0f", sent, cpu, judge, judged, settled)
	}

	t.Log(b.String())
}

// addNetworkDelay finds the Aerospike container by its published port and adds
// a netem delay to its interface from a sidecar sharing its network namespace.
func addNetworkDelay(t *testing.T, client *uaerospike.Client, delay string) {
	t.Helper()

	nodes := client.GetNodes()
	require.NotEmpty(t, nodes)

	port := nodes[0].GetHost().Port

	out, err := exec.Command("docker", "ps", "-q", "--filter", fmt.Sprintf("publish=%d", port)).Output()
	require.NoError(t, err)

	id := strings.TrimSpace(string(out))
	require.NotEmpty(t, id, "no container publishes port %d", port)

	cmd := exec.Command("docker", "run", "--rm", "--net", "container:"+id, "--cap-add", "NET_ADMIN", "alpine:latest",
		"sh", "-c", "apk add -q iproute2 >/dev/null 2>&1 && tc qdisc add dev eth0 root netem delay "+delay)

	combined, err := cmd.CombinedOutput()
	require.NoError(t, err, string(combined))
}

func pruneEnvInt(t *testing.T, name string, fallback int) int {
	t.Helper()

	raw := os.Getenv(name)
	if raw == "" {
		return fallback
	}

	v, err := strconv.Atoi(raw)
	require.NoError(t, err, name)

	return v
}
