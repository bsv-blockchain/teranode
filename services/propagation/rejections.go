package propagation

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/validator"
	"github.com/bsv-blockchain/teranode/ulogger"
)

// The reason label of teranode_propagation_rejected_transactions_total. It is
// a closed set, so the series count does not grow with traffic.
const (
	rejectionReasonMissingParent = "missing_parent"
	rejectionReasonInvalid       = "invalid"
	rejectionReasonConflict      = "conflict"
	rejectionReasonFrozen        = "frozen"
	rejectionReasonUnavailable   = "unavailable"
	rejectionReasonError         = "error"
)

var rejectionReasons = []string{
	rejectionReasonMissingParent,
	rejectionReasonInvalid,
	rejectionReasonConflict,
	rejectionReasonFrozen,
	rejectionReasonUnavailable,
	rejectionReasonError,
}

// missingParentLogBurst and missingParentLogInterval bound the missing-parent
// log line: up to the burst at once, then one line per interval. A client
// replaying old transactions can draw thousands of these an hour.
const (
	missingParentLogBurst    = 5
	missingParentLogInterval = 10 * time.Second
)

// rejectionReason classifies a validator verdict by the HTTP status the client
// is given for it, so the counter cannot disagree with the response. It returns
// "" for an outcome that is not a rejection, such as a duplicate submission.
func rejectionReason(err error) string {
	if err == nil {
		return ""
	}

	switch status := httpStatusForTxError(err); {
	case status < http.StatusBadRequest:
		return ""
	case status == http.StatusUnprocessableEntity:
		return rejectionReasonMissingParent
	case status == http.StatusBadRequest:
		return rejectionReasonInvalid
	case status == http.StatusConflict:
		return rejectionReasonConflict
	case status == http.StatusForbidden:
		return rejectionReasonFrozen
	case status == http.StatusServiceUnavailable:
		return rejectionReasonUnavailable
	default:
		return rejectionReasonError
	}
}

// isPlainMissingParent reports a missing-parent rejection that wraps no node
// fault, which recordRejection logs at a bounded rate. A DAH-grace fault is a
// missing parent over SERVICE_UNAVAILABLE or STORAGE_ERROR and keeps its ERROR line.
func isPlainMissingParent(err error) bool {
	return errors.Is(err, errors.ErrTxMissingParent) &&
		!errors.Is(err, errors.ErrServiceUnavailable) &&
		!errors.Is(err, errors.ErrStorageError)
}

// recordRejection counts a validator verdict propagation waited for and, for a
// missing parent, writes a bounded log line naming the transaction and the
// parent. Only the two synchronous paths call it: a transaction published to
// Kafka is answered before validation, and the validator counts it there.
func (ps *PropagationServer) recordRejection(ctx context.Context, btTx *bt.Tx, err error) {
	reason := rejectionReason(err)
	if reason == "" {
		return
	}

	prometheusRejectedTransactions.WithLabelValues(reason).Inc()

	if reason != rejectionReasonMissingParent {
		return
	}

	allowed, suppressed := ps.missingParentLog.allow(time.Now())
	if !allowed {
		return
	}

	logMissingParent(ps.logger.WithTraceContext(ctx), btTx, err, suppressed)
}

// logMissingParent writes the missing-parent line. When the validator's message
// is not in the shape MissingParentTxID reads (a validator of another version),
// the public message is logged in place of the parent.
func logMissingParent(logger ulogger.Logger, btTx *bt.Tx, err error, suppressed uint64) {
	if parent := validator.MissingParentTxID(err); parent != "" {
		logger.Infof("[ProcessTransaction][%s] rejected, parent %s not found (%d more missing-parent rejections not logged since the previous line)", btTx.TxID(), parent, suppressed)

		return
	}

	logger.Infof("[ProcessTransaction][%s] rejected, missing parent: %s (%d more missing-parent rejections not logged since the previous line)", btTx.TxID(), errors.UserMessage(err), suppressed)
}

// missingParentLog is a token bucket over the missing-parent log line. The
// zero value is ready to use, with a full bucket.
type missingParentLog struct {
	mu         sync.Mutex
	started    bool
	tokens     int
	refilledAt time.Time
	suppressed uint64
}

// allow takes a token at now. It reports whether a line may be written and, if
// so, how many rejections went unlogged since the previous line. That count is
// only reported with the next line, so after a flood ends the last interval's
// count waits for the next rejection; the counter has the exact total.
func (l *missingParentLog) allow(now time.Time) (bool, uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()

	switch elapsed := now.Sub(l.refilledAt); {
	case !l.started:
		l.started = true
		l.tokens = missingParentLogBurst
		l.refilledAt = now
	case elapsed >= missingParentLogInterval:
		gained := elapsed / missingParentLogInterval
		l.tokens = min(missingParentLogBurst, l.tokens+int(gained))
		l.refilledAt = l.refilledAt.Add(gained * missingParentLogInterval)
	}

	if l.tokens == 0 {
		l.suppressed++

		return false, 0
	}

	l.tokens--
	suppressed := l.suppressed
	l.suppressed = 0

	return true, suppressed
}
