package lanereader

import (
	"sync"

	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	prometheusLaneReaderAnswers            *prometheus.CounterVec
	prometheusLaneReaderLookupSeconds      prometheus.Histogram
	prometheusLaneReaderIndexBytes         prometheus.Gauge
	prometheusLaneReaderIndexRows          prometheus.Gauge
	prometheusLaneReaderIndexBlocks        prometheus.Gauge
	prometheusLaneReaderIndexListed        prometheus.Gauge
	prometheusLaneReaderTipHeight          prometheus.Gauge
	prometheusLaneReaderAnchorHeight       prometheus.Gauge
	prometheusLaneReaderLoads              *prometheus.CounterVec
	prometheusLaneReaderRebuilds           *prometheus.CounterVec
	prometheusLaneReaderFollowErrors       prometheus.Counter
	prometheusLaneReaderLateRows           prometheus.Counter
	prometheusLaneReaderOverflowReads      *prometheus.CounterVec
	prometheusLaneReaderMismatches         prometheus.Counter
	prometheusLaneReaderOverflowCacheBytes prometheus.GaugeFunc
	prometheusLaneReaderOverflowDropped    prometheus.Counter
	prometheusLaneReaderSpilledRows        prometheus.Gauge
	prometheusLaneReaderHoleBytes          prometheus.Gauge

	prometheusLaneReaderPrepareFailures *prometheus.CounterVec

	// answerCounters holds every reader, kind and via's counter, resolved once, so counting an
	// answer is an atomic add rather than a label lookup.
	answerCounters map[string]map[string][4]prometheus.Counter

	metricsInitOnce sync.Once
)

func initMetrics() {
	metricsInitOnce.Do(func() {
		prometheusLaneReaderAnswers = promauto.NewCounterVec(prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "lane_reader",
			Name:      "answers_total",
			Help:      "Mined-state checks answered from the lane index beside today's answer, at utxostore_laneMigration shadow, by reader (validator, subtree_prefetch, subtree_already_mined, block_parent, block_duplicate), kind (agree, lanes_only, today_only, different_block, no_position, no_rows, not_loaded, not_ready, off_chain, coinbase, mined_pending: a lanes_only answer from the row of the best block at the follower's last poll while its mined write is unfinished, for at most a minute after the block was stored, seeded: a row the seeder wrote answers mined while today's block list names only the seeder's stand-in block ID 0) and what answered on the lanes side (row, floor, none; unread, a row spilled past the index's budget whose hole data was not in memory (its read queued or failed), counted not_loaded). Nothing acts on the lanes answer",
		}, []string{"reader", "kind", "via"})
		prometheusLaneReaderLookupSeconds = promauto.NewHistogram(prometheus.HistogramOpts{
			Namespace: "teranode",
			Subsystem: "lane_reader",
			Name:      "lookup_seconds",
			Help:      "Time of one lookup in the lane index, one lookup in 64 timed",
			Buckets:   prometheus.ExponentialBuckets(10e-9, 2, 14),
		})
		prometheusLaneReaderIndexBytes = promauto.NewGauge(prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "lane_reader",
			Name:      "index_bytes",
			Help:      "Memory the lane index's rows and floors hold, as Roaring reports its bitmaps plus each entry; the Go heap behind them is somewhat larger",
		})
		prometheusLaneReaderIndexRows = promauto.NewGauge(prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "lane_reader",
			Name:      "index_rows",
			Help:      "Rows the lane index holds, those of blocks not yet folded into the floors",
		})
		prometheusLaneReaderIndexBlocks = promauto.NewGauge(prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "lane_reader",
			Name:      "index_blocks",
			Help:      "Blocks the lane index knows, folded ones included",
		})
		prometheusLaneReaderIndexListed = promauto.NewGauge(prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "lane_reader",
			Name:      "index_listed_positions",
			Help:      "Positions below each lane's floor that no folded row took, over every lane: holes, unmined and burnt positions. A lane whose floor started from a stored floor or from genesis counts them from position 1; one that started at the first row the index folded counts them from there",
		})
		prometheusLaneReaderTipHeight = promauto.NewGauge(prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "lane_reader",
			Name:      "tip_height",
			Help:      "Height of the main chain's tip as the lane index holds it",
		})
		prometheusLaneReaderAnchorHeight = promauto.NewGauge(prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "lane_reader",
			Name:      "anchor_height",
			Help:      "Height of the newest block folded into the lane floors",
		})
		prometheusLaneReaderLoads = promauto.NewCounterVec(prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "lane_reader",
			Name:      "block_loads_total",
			Help:      "Reads of a block's lane map rows by the lane index, by outcome (ok, error; error also counts a failed read of the metadata of a block read again for its rows). outcome mined_without_rows counts blocks instead: a block loaded without rows whose read again found none after its mined step finished, which the index stops reading again. That read also counts ok",
		}, []string{"outcome"})
		prometheusLaneReaderRebuilds = promauto.NewCounterVec(prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "lane_reader",
			Name:      "rebuilds_total",
			Help:      "Times the lane index was built again, by reason: start and deep_reorg (a reorg past rows already folded) from the stored floors, gap (no held block within 1,024 of the tip) from the index's own floors when the new chain holds its anchor, fork_fallback, a side index for a fork that joins the main chain below the anchor, and late_rows (a lane map row inserted for a block at least 100 below the highest stored block) from the stored floors",
		}, []string{"reason"})
		prometheusLaneReaderFollowErrors = promauto.NewCounter(prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "lane_reader",
			Name:      "follow_errors_total",
			Help:      "Failed steps of the lane index following the main chain, and failed reads of the best block's mined_set flag; each is retried",
		})

		prometheusLaneReaderLateRows = promauto.NewCounter(prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "lane_reader",
			Name:      "late_rows_total",
			Help:      "Blocks the lane index loaded without rows, before their mined step, that got rows when the follower read them again once the best block was mined",
		})

		prometheusLaneReaderPrepareFailures = promauto.NewCounterVec(prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "lane_reader",
			Name:      "prepare_failures_total",
			Help:      "Failed loads of a block's ancestry for block validation's lanes shadow, by reason: read_error (a header or row read failed) and no_held_ancestor (no block the index holds within 1,024 blocks back; the block's checks count not_loaded until the tip moves)",
		}, []string{"reason"})

		prometheusLaneReaderOverflowReads = promauto.NewCounterVec(prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "lane_reader",
			Name:      "overflow_reads_total",
			Help:      "Reads of a block's lane map rows for the hole data of a row the lane index spilled past utxostore_laneReaderHoleBudget, by outcome (ok, error). A lookup that needs a spilled row not in memory answers not_loaded and queues its block; one background read offers every spilled row of the block to a cache of a quarter of the budget, and a fold reads its block itself. A row whose read the blockchain service refused or did not answer in time answers not_loaded without a read for up to 5 s",
		}, []string{"outcome"})
		prometheusLaneReaderMismatches = promauto.NewCounter(prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "lane_reader",
			Name:      "overflow_mismatched_rows_total",
			Help:      "Spilled rows a read of their block, for a lookup or a fold, returned with a different range, first hole or tag from the lane index's entry, or not at all. Such a row answers not_loaded, and each one is logged at error level",
		})
		prometheusLaneReaderOverflowCacheBytes = promauto.NewGaugeFunc(prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "lane_reader",
			Name:      "overflow_cache_bytes",
			Help:      "Hole data of spilled rows the overflow's cache holds, a quarter of utxostore_laneReaderHoleBudget, and past that the rows the newest lookup needs",
		}, func() float64 { return float64(overflowStats().CachedBytes) })
		prometheusLaneReaderOverflowDropped = promauto.NewCounter(prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "lane_reader",
			Name:      "overflow_dropped_requests_total",
			Help:      "Reads of a spilled row's block a lookup asked for while 64 blocks already waited; the lookup answers not_loaded, and a later one asks again",
		})
		prometheusLaneReaderSpilledRows = promauto.NewGauge(prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "lane_reader",
			Name:      "index_spilled_rows",
			Help:      "Rows the lane index holds without their hole data, spilled past utxostore_laneReaderHoleBudget; a lookup in one answers from the overflow's cache, or not_loaded while the block's read is queued",
		})
		prometheusLaneReaderHoleBytes = promauto.NewGauge(prometheus.GaugeOpts{
			Namespace: "teranode",
			Subsystem: "lane_reader",
			Name:      "index_hole_bytes",
			Help:      "Hole data the lane index's held rows keep in memory, at most utxostore_laneReaderHoleBudget, as Roaring reports its bitmaps; part of index_bytes",
		})

		answerCounters = make(map[string]map[string][4]prometheus.Counter, len(readers))

		for _, reader := range readers {
			byKind := make(map[string][4]prometheus.Counter, len(kinds))

			for _, kind := range kinds {
				var c [4]prometheus.Counter

				for _, via := range []lane.Via{lane.ViaNone, lane.ViaRow, lane.ViaFloor, lane.ViaUnread} {
					c[via] = prometheusLaneReaderAnswers.WithLabelValues(reader, kind, via.String())
				}

				byKind[kind] = c
			}

			answerCounters[reader] = byKind
		}
	})
}

// count counts one answer.
func count(reader, kind string, via lane.Via) {
	answerCounters[reader][kind][via].Inc()
}
