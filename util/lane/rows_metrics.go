package lane

import (
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	dto "github.com/prometheus/client_model/go"
)

// The Phase 1 measurements of the block gate, at utxostore_laneMigration shadow. They live here,
// not in each service, because the subtree writers, block validation and the blockchain store all
// report into the same series.

// GateStageBuild is the gate stage observed: the mined step merging a block's lane bitmaps files
// into rows, for every block, this node's own included, under peer.
const GateStageBuild = "build"

// Why a block's rows were not built.
const (
	// MissingBitmapsAbsent: a subtree of a block has no lane bitmaps file when the mined step reads
	// it.
	MissingBitmapsAbsent = "absent"
	// MissingBitmapsUnreadable: a subtree's lane bitmaps file could not be read or decoded, for any
	// block the mined step reads, this node's own included.
	MissingBitmapsUnreadable = "unreadable"
	// MissingBitmapsTimedOut: reading a block's lane bitmaps files ran past its deadline or was
	// cancelled, for any block the mined step reads, this node's own included.
	MissingBitmapsTimedOut = "timed_out"
	// MissingBitmapsWriteFailed: a subtree's lane bitmaps file could not be encoded or written, by
	// subtree validation or by quick validation before it stores the block (block peer), or by
	// block assembly (block own), or block assembly had no bitmaps kept to write.
	MissingBitmapsWriteFailed = "write_failed"
)

// Whose block the measurement is of, the block label of every series here. Block validation's mined
// step builds and inserts the rows of every block, this node's own included, under peer; block
// assembly counts only its lane bitmaps file writes, under own.
const (
	BlockPeer = "peer"
	BlockOwn  = "own"
)

// knownBlock reports whether block is BlockPeer or BlockOwn. The helpers below record nothing for
// any other value, so a wrong label never starts a third series a dashboard does not expect.
func knownBlock(block string) bool {
	return block == BlockPeer || block == BlockOwn
}

// The files a reorg undoes a block from, the file label of teranode_lane_reorg_file_failures_total.
const (
	ReorgFilePositions = "positions"
	ReorgFileMeta      = "meta"
)

// What went wrong with one of those files, the reason label.
const (
	// ReorgFileBuildFailed: the file could not be built from what the service holds.
	ReorgFileBuildFailed = "build_failed"
	// ReorgFileWriteFailed: the subtree store did not take the file, or its delete-at update.
	ReorgFileWriteFailed = "write_failed"
	// ReorgFileMissing, ReorgFileReadFailed and ReorgFileDamaged: a reorg found no file, could not
	// read it, or read one that failed its checks. A reorg counts a file twice when its fast path
	// declines on it and its slow path reads it again.
	ReorgFileMissing    = "missing"
	ReorgFileReadFailed = "read_failed"
	ReorgFileDamaged    = "damaged"
	// ReorgFileNotExtended: the mined step found no file whose deletion height it could move.
	ReorgFileNotExtended = "not_extended"
)

// CountReorgFileFailure counts a failure on a subtree's file, ReorgFilePositions or ReorgFileMeta,
// for reason.
func CountReorgFileFailure(file, reason string) {
	initRowsMetrics()
	prometheusLaneReorgFileFailure.WithLabelValues(file, reason).Inc()
}

// CountParentOnNoBlock counts a parent outside its block whose lane position no block took.
func CountParentOnNoBlock() {
	initRowsMetrics()
	prometheusLaneParentOnNoBlock.Inc()
}

// Directions of a count mismatch: the rows hold fewer members than the block has transactions with
// a record, its coinbase included, or more.
const (
	MismatchFewer = "fewer"
	MismatchMore  = "more"
)

var (
	prometheusLaneGateSeconds      *prometheus.HistogramVec
	prometheusLaneRowBytes         *prometheus.HistogramVec
	prometheusLaneRowHoles         *prometheus.HistogramVec
	prometheusLaneRowMismatches    *prometheus.CounterVec
	prometheusLaneMissingBitmaps   *prometheus.CounterVec
	prometheusLaneTxsNoPosition    *prometheus.CounterVec
	prometheusLaneRowInsertFailure *prometheus.CounterVec
	prometheusLaneCoinbaseNoID     *prometheus.CounterVec
	prometheusLaneProofFileFailure *prometheus.CounterVec
	prometheusLaneReorgFileFailure *prometheus.CounterVec
	prometheusLaneParentOnNoBlock  prometheus.Counter

	rowsMetricsInitOnce sync.Once
)

func initRowsMetrics() {
	rowsMetricsInitOnce.Do(func() {
		prometheusLaneGateSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "lane",
			Name:      "gate_seconds",
			Help:      "Time per block of the lane gate at utxostore_laneMigration shadow, by stage: build, merging the subtrees' lane bitmaps into rows in block validation's mined step after reading them from the subtree store, for every block, this node's own included, under block peer. The insert that follows is not timed",
			Buckets:   prometheus.ExponentialBuckets(0.0001, 4, 12),
		}, []string{"block", "stage"})
		prometheusLaneRowBytes = promauto.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "lane",
			Name:      "row_bytes",
			Help:      "Bytes one block's map rows of one lane store, 36 per row plus its hole data, by lane; block is peer or own",
			Buckets:   prometheus.ExponentialBuckets(32, 4, 13),
		}, []string{"block", "lane"})
		prometheusLaneRowHoles = promauto.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "lane",
			Name:      "row_holes",
			Help:      "Positions between a map row's first and last that its block did not take, one observation per row; block is peer or own",
			Buckets:   append([]float64{0}, prometheus.ExponentialBuckets(1, 4, 15)...),
		}, []string{"block"})
		prometheusLaneRowMismatches = promauto.NewCounterVec(prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "lane",
			Name:      "row_count_mismatches_total",
			Help:      "Blocks whose map rows hold fewer or more members than the block's transaction count less the transactions stored without a record; the coinbase counts, since the mined step adds its coinbase-lane position to the rows, except for a block with ID 0, whose coinbase has none and is left out of both. Counted and logged, and the rows still go in. A block whose bitmaps hold no position has only its coinbase's row and, with transactions besides its coinbase, counts as fewer. A block with any subtree's bitmaps not read in time builds no rows and is not counted here. The bitmaps are the block's subtrees' lane bitmaps files, for a block this node mined too, which counts under peer. block is peer or own",
		}, []string{"block", "direction"})
		prometheusLaneMissingBitmaps = promauto.NewCounterVec(prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "lane",
			Name:      "missing_bitmaps_total",
			Help:      "Subtrees without usable lane bitmaps, by reason; block is peer or own. The bitmaps are a block's subtrees' lane bitmaps files, read by block validation's mined step for every block, this node's own included, under peer: absent or unreadable, after which the file is rewritten from the subtree's records, or timed_out when not read by the deadline, which leaves the block not yet mined for the retry. write_failed is counted when a subtree's lane bitmaps file could not be encoded or written, by subtree validation or by quick validation before it stores the block (block peer) or by block assembly (block own), or block assembly had no bitmaps kept to write",
		}, []string{"block", "reason"})
		prometheusLaneTxsNoPosition = promauto.NewCounterVec(prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "lane",
			Name:      "txs_without_position_total",
			Help:      "Transactions a subtree's lane bitmaps leave out because no valid lane position was known for them, by the service that built the bitmaps; counted each time a subtree is validated (subtreevalidation), by blockvalidation, per quick-validation attempt that reaches row building, once for each record it created without a valid position and each existing record read back without one or not found, including an attempt that then stores nothing because a read failed, so a retried block counts again, and by blockassembly once for each subtree it keeps bitmaps for: each sealed subtree, each subtree rebuilt after a block, and each copy of the open subtree taken for an announcement or a mining candidate. So a transaction in several subtrees, as peers announce the same unmined transactions again or block assembly rebuilds its subtrees after a block, counts once for each, and one waiting in the open subtree counts once for each copy too. The coinbase placeholder is not counted",
		}, []string{"service"})
		prometheusLaneRowInsertFailure = promauto.NewCounterVec(prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "lane",
			Name:      "row_insert_failures_total",
			Help:      "Blocks whose lane map rows were not stored, under block peer. Block validation's mined step counts each block whose rows it could not build or insert: the block stays not yet mined and the step runs again, which counts again. A quick-validation attempt counts one when it could not read every existing record's position, and then does not store the block",
		}, []string{"block"})
		prometheusLaneCoinbaseNoID = promauto.NewCounterVec(prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "lane",
			Name:      "coinbase_without_block_id_total",
			Help:      "Coinbases left without a coinbase-lane position because their block's ID is 0, which is no position, by service: blockassembly when it creates the coinbase record, which then takes an ordinary position as it did before the coinbase lane, and blockvalidation when the mined step builds the block's rows, which then leave the coinbase out. Only the genesis block has ID 0, and its coinbase is never stored, so any count here is unexpected",
		}, []string{"service"})
		prometheusLaneProofFileFailure = promauto.NewCounterVec(prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "lane",
			Name:      "proof_file_failures_total",
			Help:      "Blocks whose proof file block validation's mined step could not build, write or keep as long as the block's subtree files, under block peer, for every block, this node's own included. At strict lane input teranode_lane_strict_refusals_total also counts it, with reason proof_file",
		}, []string{"block"})
		prometheusLaneReorgFileFailure = promauto.NewCounterVec(prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "lane",
			Name:      "reorg_file_failures_total",
			Help:      "Failures to store, keep or read the subtree positions and meta files a reorg undoes a block from, at utxostore_laneMigration lanes, by file and reason",
		}, []string{"file", "reason"})
		prometheusLaneParentOnNoBlock = promauto.NewCounter(prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "lane",
			Name:      "parent_on_no_block_total",
			Help:      "Parents outside their block that block validation's parent check found taken by no block, at utxostore_laneMigration lanes",
		})
	})
}

// ObserveGate records one block's time in a gate stage; block is BlockPeer or BlockOwn.
func ObserveGate(block, stage string, d time.Duration) {
	if !knownBlock(block) {
		return
	}

	initRowsMetrics()
	prometheusLaneGateSeconds.WithLabelValues(block, stage).Observe(d.Seconds())
}

// ObserveBlockRows records the size and holes of one block's rows; block is BlockPeer or BlockOwn.
func ObserveBlockRows(block string, rows BlockRows) {
	if !knownBlock(block) {
		return
	}

	initRowsMetrics()

	holes := prometheusLaneRowHoles.WithLabelValues(block)

	for _, s := range rows.Lanes {
		prometheusLaneRowBytes.WithLabelValues(block, strconv.Itoa(int(s.Lane))).Observe(float64(s.Bytes))

		for _, h := range s.Holes {
			holes.Observe(float64(h))
		}
	}
}

// CountRowMismatch counts a block whose rows hold members other than its transactions with a
// record, in direction MismatchFewer or MismatchMore; block is BlockPeer or BlockOwn.
func CountRowMismatch(block, direction string) {
	if !knownBlock(block) {
		return
	}

	initRowsMetrics()
	prometheusLaneRowMismatches.WithLabelValues(block, direction).Inc()
}

// CountMissingBitmaps counts n subtrees of a block without usable lane bitmaps, for reason; block
// is BlockPeer or BlockOwn.
func CountMissingBitmaps(block, reason string, n int) {
	if n <= 0 || !knownBlock(block) {
		return
	}

	initRowsMetrics()
	prometheusLaneMissingBitmaps.WithLabelValues(block, reason).Add(float64(n))
}

// CountTxsWithoutPosition counts n transactions left out of lane bitmaps or rows by service.
// Subtree validation and block assembly call it once per subtree, so a transaction counts again in
// every subtree it is in. Block validation calls it once per quick-validation attempt that reaches
// row building.
func CountTxsWithoutPosition(service string, n int) {
	if n <= 0 {
		return
	}

	initRowsMetrics()
	prometheusLaneTxsNoPosition.WithLabelValues(service).Add(float64(n))
}

// CountCoinbaseWithoutBlockID counts a coinbase that got no coinbase-lane position, in service,
// because its block's ID is 0.
func CountCoinbaseWithoutBlockID(service string) {
	initRowsMetrics()
	prometheusLaneCoinbaseNoID.WithLabelValues(service).Inc()
}

// CountRowInsertFailure counts a block whose lane map rows were not stored. Block validation's
// mined step calls it, under BlockPeer, for a block whose rows it could not build or insert, again
// at each retry; quick validation for an attempt that could not read every existing record's
// position, and then stores nothing. block is BlockPeer or BlockOwn.
func CountRowInsertFailure(block string) {
	if !knownBlock(block) {
		return
	}

	initRowsMetrics()
	prometheusLaneRowInsertFailure.WithLabelValues(block).Inc()
}

// CountProofFileFailure counts a block whose proof file the mined step could not build, write or
// keep; block is BlockPeer or BlockOwn.
func CountProofFileFailure(block string) {
	if !knownBlock(block) {
		return
	}

	initRowsMetrics()
	prometheusLaneProofFileFailure.WithLabelValues(block).Inc()
}

// ProofFileFailures is how many blocks this process has counted under block whose proof file the
// mined step could not build, write or keep.
func ProofFileFailures(block string) float64 {
	initRowsMetrics()

	var m dto.Metric
	if err := prometheusLaneProofFileFailure.WithLabelValues(block).Write(&m); err != nil {
		return 0
	}

	return m.GetCounter().GetValue()
}
