package utxo

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Lane position coverage, for the Phase 1 soak at utxostore_laneMigration shadow: how much of what a
// store writes carries the lane positions the later readers will need. A record or spend without one
// is counted, never refused. Both counters split on carried, "yes" or "no", so the share carried is
// yes over the sum.
const (
	// LaneCoverageOwn counts created records by whether they carry their own lane position.
	LaneCoverageOwn = "own"
	// LaneCoverageParents counts created records that spend at least one parent by whether they
	// carry a lane position for every distinct parent.
	LaneCoverageParents = "parents"
)

var (
	prometheusLaneRecordPositions = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "lane",
			Name:      "record_positions_total",
			Help:      "Records a UTXO store created at utxostore_laneMigration shadow, by store, kind (own: the record's own lane position; parents: a lane position for every distinct parent, records with parents only) and carried (yes or no)",
		},
		[]string{"store", "kind", "carried"},
	)

	prometheusLaneSpendParentPositions = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "lane",
			Name:      "spend_parent_positions_total",
			Help:      "Spent outputs a UTXO store answered at utxostore_laneMigration shadow, by store, reported (yes when the spend's answer carried the lane position of the spent output's own transaction, which the spender stores as its copy of its parents' positions) and reason, empty for yes. For no, reason page is an output on an Aerospike page record whose spend asked a server that reports positions and got none, as for a page written before page records carried the position or finished by a create that did not write its master; server is a spend on a route whose server the start-up probe found not reporting it; unasked is a spend that sent no spender position, which the Lua and native routes need before they report it; record is a parent record with no position, written before lane positions were on",
		},
		[]string{"store", "reported", "reason"},
	)

	prometheusLaneParentCopyRepairs = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "teranode",
		Subsystem: "lane",
		Name:      "parent_copy_repairs_total",
		Help:      "Repair writes of a child's copy of its parents' lane positions, at utxostore_laneMigration shadow, by store and result (written, failed). A below-checkpoint list creates a chained child before its spends from the positions it took for its parents; it rewrites the copy when the child's spends answered different positions, and removes it when they answered none and a parent was not written by that attempt",
	}, []string{"store", "result"})
	prometheusLaneListStoredReads = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "teranode",
		Subsystem: "lane",
		Name:      "list_stored_reads_total",
		Help:      "Records a below-checkpoint list found already stored and read back for their own lane position, at utxostore_laneMigration shadow, by result (read, failed). A failed one is spent without its own position and its copy of its parents' positions is left as it is",
	}, []string{"result"})
	prometheusLaneSpendPositions = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "lane",
			Name:      "spend_positions_total",
			Help:      "Spent outputs a UTXO store recorded at utxostore_laneMigration shadow, by store and carried. The label means different things on the two stores. On utxoset, yes when the spend's journal row copies a lane_position from the spent output's coin row, the position of the transaction that created the output; no means that output was created before lane positions were on, or this database lacks the lane_position columns on utxo and spend_journal (teranode-cli prepare-lane-schema adds them), in which case every spend counts no. The spender's own position is not what it counts there: utxoset keeps it on the spender's record, reached through the journal row's spending_txid, and teranode_lane_record_positions_total with kind own counts it. On Aerospike, yes when the spend sent the spender's lane position on the Lua or native route of a server the start-up probe found recording it (a same-spender repeat writes nothing and still counts yes), and checkpoint when it sent lane.CheckpointSpender instead, for a transaction quick validation stores no record for in a checkpointed block. It covers spends that leave a spent record, a spend-journal row on utxoset or a parent slot on Aerospike; a below-checkpoint netted list on utxoset deletes its spent coins outright, writes neither, and is not counted",
		},
		[]string{"store", "carried"},
	)
)

func carriedLabel(carried bool) string {
	if carried {
		return "yes"
	}

	return "no"
}

// CountLaneRecord counts one created record's lane position coverage for store. hasParents is
// whether the record spends any parent; a record with none is left out of the parents kind.
func CountLaneRecord(store string, own bool, hasParents, parents bool) {
	prometheusLaneRecordPositions.WithLabelValues(store, LaneCoverageOwn, carriedLabel(own)).Inc()

	if hasParents {
		prometheusLaneRecordPositions.WithLabelValues(store, LaneCoverageParents, carriedLabel(parents)).Inc()
	}
}

// Reasons a spend's answer carried no lane position for the spent output's transaction; see
// teranode_lane_spend_parent_positions_total.
const (
	LaneParentPositionPage    = "page"
	LaneParentPositionServer  = "server"
	LaneParentPositionUnasked = "unasked"
	LaneParentPositionRecord  = "record"
)

// CountLaneSpendParentPositions counts n spent outputs of store whose answer carried the spent
// output's transaction's lane position, with reason "", or did not, with the reason why.
func CountLaneSpendParentPositions(store, reason string, n int) {
	if n <= 0 {
		return
	}

	if reason == "" {
		prometheusLaneSpendParentPositions.WithLabelValues(store, "yes", "").Add(float64(n))
		return
	}

	prometheusLaneSpendParentPositions.WithLabelValues(store, "no", reason).Add(float64(n))
}

// CountLaneParentCopyRepairs counts the repair writes of a child's copy of its parents' lane
// positions (ParentLanePositionsRepairer), written and failed.
func CountLaneParentCopyRepairs(store string, written, failed int) {
	if written > 0 {
		prometheusLaneParentCopyRepairs.WithLabelValues(store, "written").Add(float64(written))
	}

	if failed > 0 {
		prometheusLaneParentCopyRepairs.WithLabelValues(store, "failed").Add(float64(failed))
	}
}

// CountLaneListStoredReads counts the stored records a below-checkpoint list read back, by result.
func CountLaneListStoredReads(read, failed int) {
	if read > 0 {
		prometheusLaneListStoredReads.WithLabelValues("read").Add(float64(read))
	}

	if failed > 0 {
		prometheusLaneListStoredReads.WithLabelValues("failed").Add(float64(failed))
	}
}

// CountLaneCheckpointSpends counts n spent outputs of a successful spend that sent
// lane.CheckpointSpender, as carried=checkpoint. A same-spender repeat counts too, though it writes
// nothing to the slot.
func CountLaneCheckpointSpends(store string, n int) {
	if n > 0 {
		prometheusLaneSpendPositions.WithLabelValues(store, "checkpoint").Add(float64(n))
	}
}

// CountLaneSpends counts spent outputs that carried the position (carried) and those that did not
// (missing), with each store's meaning of carried as the spend_positions_total help states it.
func CountLaneSpends(store string, carried, missing int) {
	if carried > 0 {
		prometheusLaneSpendPositions.WithLabelValues(store, "yes").Add(float64(carried))
	}

	if missing > 0 {
		prometheusLaneSpendPositions.WithLabelValues(store, "no").Add(float64(missing))
	}
}
