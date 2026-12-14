package lane

import (
	"sync"

	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	dto "github.com/prometheus/client_model/go"
)

// Strict lane input (settings.UtxoStoreSettings.LaneStrict): at rows and lanes, and at shadow once
// the historical conversion has finished, input that lacks a required lane position is refused,
// never repaired.
// CountStrictRefusal counts each refusal by where it happened and why.

// Where strict input was refused: the boundary label.
const (
	// StrictTxMetaReceived: a txmeta entry a consumer received from Kafka.
	StrictTxMetaReceived = "txmeta_received"
	// StrictTxMetaSent: a txmeta entry the validator would have published, for itself or for
	// subtree validation's batched path.
	StrictTxMetaSent = "txmeta_sent"
	// StrictCacheAdmit: a value offered to the txmeta cache.
	StrictCacheAdmit = "cache_admit"
	// StrictCacheRead: an entry already in the txmeta cache.
	StrictCacheRead = "cache_read"
	// StrictStoreRead: an authoritative read of a record, a parent or a create's result.
	StrictStoreRead = "store_read"
	// StrictHandoffReceived: a transaction block assembly was handed for its pool.
	StrictHandoffReceived = "handoff_received"
	// StrictMinedStep: block validation's mined step, which leaves a block not yet mined when its
	// lane rows cannot be proven complete.
	StrictMinedStep = "mined_step"
)

// Why strict input was refused: the reason label.
const (
	// StrictReasonPlain: a txmeta entry in the plain encoding, which carries no lane position.
	StrictReasonPlain = "plain_format"
	// StrictReasonOwnOnly: a txmeta entry carrying the own position but not the parents'.
	StrictReasonOwnOnly = "own_only_format"
	// StrictReasonMalformed: an entry that does not decode or encode, or whose positions do not
	// check out.
	StrictReasonMalformed = "malformed"
	// StrictReasonOwnMissing: a record or entry without a valid lane position of its own.
	StrictReasonOwnMissing = "own_missing"
	// StrictReasonParentMissing: a parent without a valid lane position.
	StrictReasonParentMissing = "parent_missing"
	// StrictReasonParentsNotRead: a txmeta entry whose sender read no parent positions, as a
	// below-checkpoint outpoint-only spend on the SQL store does not.
	StrictReasonParentsNotRead = "parents_not_read"
	// StrictReasonBitmapsAbsent: a subtree of the block has no lane bitmaps file.
	StrictReasonBitmapsAbsent = "bitmaps_absent"
	// StrictReasonBitmapsUnreadable: a subtree's lane bitmaps file could not be read or decoded.
	StrictReasonBitmapsUnreadable = "bitmaps_unreadable"
	// StrictReasonBitmapsForeign: a subtree's lane bitmaps file names another subtree.
	StrictReasonBitmapsForeign = "bitmaps_foreign"
	// StrictReasonBitmapsTimedOut: a subtree's lane bitmaps file was not read in time.
	StrictReasonBitmapsTimedOut = "bitmaps_timed_out"
	// StrictReasonCountMismatch: the rows hold more or fewer members than the block has
	// transactions with a record.
	StrictReasonCountMismatch = "count_mismatch"
	// StrictReasonMembershipMismatch: the rows and the positions the block's mined write returned
	// disagree.
	StrictReasonMembershipMismatch = "membership_mismatch"
	// StrictReasonMembershipUnread: a route of the block's mined write could not say a member's own
	// lane position, so the rows could not be checked against it.
	StrictReasonMembershipUnread = "membership_unread"
	// StrictReasonHeal: the setMined worker would write a block's missing records again, the heal of a
	// quick validation that stopped part way, which deletes the block's lane bitmaps files first.
	StrictReasonHeal = "heal"
	// StrictReasonProofFile: the block's proof file could not be built, written or kept as long as
	// its subtree files.
	StrictReasonProofFile = "proof_file"
)

// TxMetaRefusals counts one Kafka message's txmeta entries refused under strict lane input, by
// reason, so a message logs one line however many entries it refused.
type TxMetaRefusals struct {
	plain, ownOnly, malformed int
}

// Add counts one refused entry for reason: StrictReasonPlain, StrictReasonOwnOnly or, for any
// other value, StrictReasonMalformed.
func (r *TxMetaRefusals) Add(reason string) {
	switch reason {
	case StrictReasonPlain:
		r.plain++
	case StrictReasonOwnOnly:
		r.ownOnly++
	default:
		r.malformed++
	}
}

// Total is how many entries were refused.
func (r *TxMetaRefusals) Total() int {
	return r.plain + r.ownOnly + r.malformed
}

// Report counts the refusals under service at StrictTxMetaReceived and logs them in one line at
// error level. A refusal comes from malformed or incomplete input, or from a producer that opened
// its store before the conversion finished and stays lenient until it restarts.
func (r *TxMetaRefusals) Report(logger ulogger.Logger, service string) {
	if r.Total() == 0 {
		return
	}

	CountStrictRefusal(service, StrictTxMetaReceived, StrictReasonPlain, r.plain)
	CountStrictRefusal(service, StrictTxMetaReceived, StrictReasonOwnOnly, r.ownOnly)
	CountStrictRefusal(service, StrictTxMetaReceived, StrictReasonMalformed, r.malformed)

	logger.Errorf("[lane][%s] strict lane input refused %d txmeta entries without a valid lane encoding: plain %d, own position only %d, malformed %d", service, r.Total(), r.plain, r.ownOnly, r.malformed)
}

var (
	prometheusLaneStrictRefusals     *prometheus.CounterVec
	prometheusLaneStrictRefusalsOnce sync.Once
)

// CountStrictRefusal counts n inputs refused under strict lane input by service at boundary, for
// reason.
func CountStrictRefusal(service, boundary, reason string, n int) {
	if n <= 0 {
		return
	}

	strictRefusals().WithLabelValues(service, boundary, reason).Add(float64(n))
}

// StrictRefusals is how many inputs this process has counted refused by service at boundary, for
// reason. Reading a series that was never counted adds it at zero.
func StrictRefusals(service, boundary, reason string) float64 {
	var m dto.Metric
	if err := strictRefusals().WithLabelValues(service, boundary, reason).Write(&m); err != nil {
		return 0
	}

	return m.GetCounter().GetValue()
}

func strictRefusals() *prometheus.CounterVec {
	prometheusLaneStrictRefusalsOnce.Do(func() {
		prometheusLaneStrictRefusals = promauto.NewCounterVec(prometheus.CounterOpts{
			Namespace: "teranode",
			Subsystem: "lane",
			Name:      "strict_refusals_total",
			Help:      "Inputs refused because a required lane position was missing or invalid, while lane input is strict: at utxostore_laneMigration rows and lanes, and at shadow once the historical conversion has finished. By service, boundary (txmeta_received, txmeta_sent, cache_admit, cache_read, store_read, handoff_received, mined_step) and reason (plain_format, own_only_format, malformed, own_missing, parent_missing, parents_not_read; at mined_step bitmaps_absent, bitmaps_unreadable, bitmaps_foreign and bitmaps_timed_out per subtree, and count_mismatch, membership_mismatch, membership_unread, heal and proof_file per block). A mined_step refusal leaves the block not yet mined, and the setMined retry runs the step again. The txmeta consumers also log one error line per message. Where it would otherwise publish txmeta, the validator skips, without an error or a log line, the entries it cannot carry positions for by design: at txmeta_sent, parents_not_read for a transaction whose parent positions it did not read (a below-checkpoint outpoint-only spend on the SQL store, whose spends answer no parent positions) and own_missing for one it created no record for. Any other txmeta_sent refusal fails the send: the validator logs it and keeps the transaction it has already stored. At store_read, parent_missing also counts a spend the utxoset or Aerospike store refused for a parent without a lane position",
		}, []string{"service", "boundary", "reason"})
	})

	return prometheusLaneStrictRefusals
}
