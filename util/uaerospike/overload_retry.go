package uaerospike

import (
	"math/rand/v2"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/retry"
	"github.com/ordishs/gocore"
)

const (
	// defaultOverloadRetryMaxElapsed bounds the total time a single wrapper
	// call may spend retrying overload rejections before the error is
	// returned to the caller. Sized to survive the multi-minute sustained
	// overloads seen during big-output mainnet eras: once the budget is spent
	// the overload error propagates and the failure path this layer exists to
	// avoid (mass spend failures → block-validation retry loops) reappears.
	defaultOverloadRetryMaxElapsed = 2 * time.Minute

	// defaultOverloadRetryBaseBackoff is the first wait between overload
	// retries; it grows exponentially up to defaultOverloadRetryMaxBackoff.
	defaultOverloadRetryBaseBackoff = 50 * time.Millisecond

	// defaultOverloadRetryMaxBackoff caps the exponential backoff growth.
	defaultOverloadRetryMaxBackoff = 5 * time.Second

	// overloadRetryBackoffFactor is the exponential growth factor applied
	// between overload retries.
	overloadRetryBackoffFactor = 2.0

	// overloadRetryJitter is the fraction (±25%) by which each backoff sleep
	// is randomly perturbed. Under overload many operations fail at the same
	// instant and would otherwise retry in lockstep against an already
	// struggling server; jitter decorrelates the herd.
	overloadRetryJitter = 0.25
)

// overloadResultCodes are the result codes treated as "server overloaded":
// DEVICE_OVERLOAD is the server rejecting a write because the storage device
// cannot keep up; MAX_ERROR_RATE is the client's own per-node error-rate
// breaker tripping as a consequence of those rejections. Both are safe to
// re-issue: a DEVICE_OVERLOAD write was rejected before being applied and a
// MAX_ERROR_RATE call was never sent. TIMEOUT is deliberately excluded —
// timed-out writes may have been applied (in-doubt). A write refused with one of
// these codes is still held back when an earlier attempt may have reached the
// server (see neverApplied).
var overloadResultCodes = []types.ResultCode{types.DEVICE_OVERLOAD, types.MAX_ERROR_RATE}

// overloadRetryConfig holds the bounded-backoff parameters for overload
// retries. maxElapsed <= 0 disables the retry layer entirely.
type overloadRetryConfig struct {
	maxElapsed  time.Duration
	baseBackoff time.Duration
	maxBackoff  time.Duration
}

func (cfg overloadRetryConfig) enabled() bool {
	return cfg.maxElapsed > 0
}

// WithOverloadRetry configures the bounded retry the Client performs when the
// Aerospike server reports overload (DEVICE_OVERLOAD) or the client's local
// error-rate breaker rejects calls (MAX_ERROR_RATE).
//
//	maxElapsed   total retry budget per wrapper call; <= 0 disables the
//	             retry layer (errors propagate immediately, the prior
//	             behaviour).
//	baseBackoff  first wait between attempts; <= 0 falls back to the default.
//	maxBackoff   cap on the exponentially growing wait; raised to baseBackoff
//	             when smaller.
func WithOverloadRetry(maxElapsed, baseBackoff, maxBackoff time.Duration) ClientOption {
	return func(c *clientConfig) {
		if baseBackoff <= 0 {
			baseBackoff = defaultOverloadRetryBaseBackoff
		}

		if maxBackoff < baseBackoff {
			maxBackoff = baseBackoff
		}

		c.overloadRetry = overloadRetryConfig{
			maxElapsed:  maxElapsed,
			baseBackoff: baseBackoff,
			maxBackoff:  maxBackoff,
		}
	}
}

// WithLogger sets the logger used to report overload retries. When unset the
// retry layer is silent (stats are still recorded).
func WithLogger(logger ulogger.Logger) ClientOption {
	return func(c *clientConfig) {
		c.logger = logger
	}
}

// jitteredBackoff returns d scaled by a uniform random factor in
// [1-overloadRetryJitter, 1+overloadRetryJitter]. Non-positive d is returned
// unchanged. Callers must still clamp the result to any remaining budget.
func jitteredBackoff(d time.Duration) time.Duration {
	if d <= 0 {
		return d
	}

	factor := 1 - overloadRetryJitter + rand.Float64()*(2*overloadRetryJitter)

	return time.Duration(float64(d) * factor)
}

// isOverloadError reports whether err (or any error wrapped inside it) is one
// of the overload result codes. nil-safe.
func isOverloadError(err aerospike.Error) bool {
	return err != nil && err.Matches(overloadResultCodes...)
}

// retryOnOverload runs do, retrying with capped exponential backoff while it
// keeps failing with an overload result code, until the configured maxElapsed
// budget is spent. Any other outcome — success or a non-overload error — is
// returned immediately, and so is a write that may have reached the server in an
// earlier attempt (see writeMayHaveApplied), since resending it could apply it
// twice. The connection-semaphore permit is released during
// each backoff sleep and re-acquired before the retry: the server isn't
// seeing the op while we sleep, so holding the slot would only starve other
// callers (see the loop body and reacquirePermit).
// sleepOrAbort waits for d, or returns true early if the client is being closed.
// A true return tells the overload-retry loop to stop retrying so shutdown is not
// stalled for the remaining retry budget. A nil closed channel (zero-value Client
// that is never Close()d) makes the select fall through to the full wait.
func (c *Client) sleepOrAbort(d time.Duration) bool {
	select {
	case <-time.After(d):
		return false
	case <-c.closed:
		return true
	}
}

func (c *Client) retryOnOverload(write bool, do func() aerospike.Error) aerospike.Error {
	err := do()
	if err == nil || !isOverloadError(err) || !c.overloadRetry.enabled() || (write && writeMayHaveApplied(err)) {
		return err
	}

	deadline := time.Now().Add(c.overloadRetry.maxElapsed)
	backoff := c.overloadRetry.baseBackoff

	for attempt := 1; ; attempt++ {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			c.logOverloadGiveUp(attempt, err)
			return err
		}

		// Jitter first to decorrelate retrying callers, then clamp: a wait
		// longer than the time left would push the next attempt beyond
		// maxElapsed, so it must never exceed the remaining budget.
		wait := jitteredBackoff(backoff)
		if wait > remaining {
			wait = remaining
		}

		c.logOverloadRetry(attempt, wait, err)

		start := gocore.CurrentTime()

		// Release the connection permit while we back off: the server isn't
		// seeing this op during the sleep, so holding the slot only starves
		// other callers (turning sustained overload into an ErrTimeout storm).
		// Re-take it (blocking, never timing out) before the retry.
		c.releasePermit()
		aborted := c.sleepOrAbort(wait)
		c.reacquirePermit()

		// Stop retrying if Close fired during the backoff: keep the permit
		// balanced (release/reacquire stay paired) and surface the last error.
		if aborted {
			c.logOverloadGiveUp(attempt, err)
			return err
		}

		backoff = retry.CappedExponentialBackoff(backoff, overloadRetryBackoffFactor, c.overloadRetry.maxBackoff)

		err = do()

		c.stats.overloadRetryStat.AddTime(start)

		if err == nil || !isOverloadError(err) || (write && writeMayHaveApplied(err)) {
			return err
		}
	}
}

// retryBatchOnOverload runs do over records and, while individual records (or
// the whole call) keep failing with overload result codes, resubmits only the
// still-overloaded records with capped exponential backoff until the
// configured maxElapsed budget is spent.
//
// Contract: only overload failures are converted into successes. Non-overload
// per-record errors (KEY_NOT_FOUND_ERROR etc.) are never resubmitted and stay
// on their records exactly as the underlying client set them; non-overload
// top-level errors are returned unchanged. An overloaded write that may have been
// applied is not resubmitted either; when it is unfinished it gets an in-doubt
// NO_RESPONSE error (see overloadedRecords).
func (c *Client) retryBatchOnOverload(records []aerospike.BatchRecordIfc, do func([]aerospike.BatchRecordIfc) aerospike.Error) aerospike.Error {
	err := do(records)
	if !c.overloadRetry.enabled() {
		return err
	}

	// Only overload (or BATCH_FAILED, which may be carrying per-record
	// overload failures) outcomes are this layer's concern.
	if err != nil && !isOverloadError(err) && !err.Matches(types.BATCH_FAILED) {
		return err
	}

	// The initial top-level outcome. A BATCH_FAILED here may carry a mix of
	// overload and non-overload per-record failures; only the overload subset
	// is retried, so this is preserved to re-surface the signal if a
	// non-overload failure outlives the retries (see the success exit below).
	firstErr := err

	failed := overloadedRecords(records, err)
	if len(failed) == 0 {
		return err
	}

	deadline := time.Now().Add(c.overloadRetry.maxElapsed)
	backoff := c.overloadRetry.baseBackoff

	for attempt := 1; ; attempt++ {
		// In the partial-overload path the top-level err is nil while the
		// failed records carry the overload code, so log a representative
		// error rather than <nil>.
		logErr := batchOverloadError(err, failed)

		remaining := time.Until(deadline)
		if remaining <= 0 {
			c.logOverloadGiveUp(attempt, logErr)
			return batchOverloadError(err, failed)
		}

		// Jitter first to decorrelate retrying callers, then clamp: a wait
		// longer than the time left would push the next attempt beyond
		// maxElapsed, so it must never exceed the remaining budget.
		wait := jitteredBackoff(backoff)
		if wait > remaining {
			wait = remaining
		}

		c.logOverloadRetry(attempt, wait, logErr)

		start := gocore.CurrentTime()

		// Release the connection permit while we back off (see retryOnOverload):
		// holding it during the sleep only starves other callers. Re-take it
		// (blocking, never timing out) before the retry.
		c.releasePermit()
		aborted := c.sleepOrAbort(wait)
		c.reacquirePermit()

		// Stop retrying if Close fired during the backoff: keep the permit
		// balanced (release/reacquire stay paired) and surface the last error.
		if aborted {
			c.logOverloadGiveUp(attempt, logErr)
			return batchOverloadError(err, failed)
		}

		backoff = retry.CappedExponentialBackoff(backoff, overloadRetryBackoffFactor, c.overloadRetry.maxBackoff)

		err = do(failed)

		c.stats.overloadRetryStat.AddTime(start)

		if err != nil && !isOverloadError(err) && !err.Matches(types.BATCH_FAILED) {
			return err
		}

		failed = overloadedRecords(failed, err)
		if len(failed) == 0 {
			// Nothing is left to resend. An error from the last attempt still
			// stands: a BATCH_FAILED for a record failure inside the retried
			// subset, or an overload whose records were held back because
			// their writes may have been applied.
			if err != nil {
				return err
			}

			// The retried subset is clean, but if the initial call reported
			// BATCH_FAILED and a per-record failure still remains — on a record
			// that was never resent, held-back writes included — that top-level
			// signal must be preserved, or callers that check only the top-level
			// error would read the partial success as a full success.
			if firstErr != nil && firstErr.Matches(types.BATCH_FAILED) && hasResidualFailure(records) {
				return firstErr
			}

			return nil
		}
	}
}

// overloadedRecords returns the subset of records that must be resubmitted.
// When the call failed as a whole with an overload code (for example the MAX_ERROR_RATE
// breaker), unprocessed records still carry their initial NO_RESPONSE result code and are
// included. A record sent on its own to its node carries the error of a single command, where
// the overload code can sit under MAX_RETRIES_EXCEEDED, so its error chain is checked too. No
// record is resent when its write may have been applied by an earlier attempt: resending a write
// that is not idempotent could apply it twice. The client's InDoubt flag alone cannot decide this,
// because it also marks writes the breaker refused before sending, so a write flagged in doubt is
// still resent when its error chain shows that no attempt reached the server (see neverApplied).
// An unfinished record has no error of its own; the call's error stands for it. A batch read is
// always resent, as Get is.
func overloadedRecords(records []aerospike.BatchRecordIfc, callErr aerospike.Error) []aerospike.BatchRecordIfc {
	includeUnfinished := isOverloadError(callErr)

	var failed []aerospike.BatchRecordIfc

	for _, rec := range records {
		br := rec.BatchRec()

		switch br.ResultCode {
		case types.DEVICE_OVERLOAD, types.MAX_ERROR_RATE:
			if !mayHaveApplied(rec, callErr) {
				failed = append(failed, rec)
			}
		case types.NO_RESPONSE:
			if !includeUnfinished {
				continue
			}

			if !mayHaveApplied(rec, callErr) {
				failed = append(failed, rec)
				continue
			}

			// The client leaves an unfinished write with no error of its own; once the
			// retries can make the call succeed, the record must still read as undecided.
			if br.Err == nil {
				br.InDoubt = true
				br.Err = &aerospike.AerospikeError{ResultCode: types.NO_RESPONSE, InDoubt: true}
			}
		default:
			// Only a client code (negative, such as MAX_RETRIES_EXCEEDED) can carry an overload that
			// is still resent. A server code on top (FILTERED_OUT, KEY_NOT_FOUND_ERROR) is the server's
			// answer to a later attempt, so there is nothing to retry, even over an earlier breaker
			// refusal; a TIMEOUT on top is held back anyway. Server codes are common on the hot paths
			// and are skipped before Matches, which allocates when the code is not in its list.
			if br.ResultCode < 0 && br.Err != nil && isOverloadError(br.Err) && !mayHaveApplied(rec, callErr) {
				failed = append(failed, rec)
			}
		}
	}

	return failed
}

// timeoutResultCodes is passed to Matches as a slice, so the call allocates nothing.
var timeoutResultCodes = []types.ResultCode{types.TIMEOUT}

// writeMayHaveApplied reports whether a single command's write may have reached the server in an
// earlier attempt: the client flagged it in doubt or it timed out, and its error chain does not show
// every attempt refused. It asks the same as mayHaveApplied does of a batch record, so an attempt
// the client never sent (an empty connection pool) does not hold back a write the server refused.
func writeMayHaveApplied(err aerospike.Error) bool {
	if !err.IsInDoubt() && !err.Matches(timeoutResultCodes...) {
		return false
	}

	return !neverApplied(err)
}

// mayHaveApplied reports whether an earlier attempt of the record's write may have reached the
// server: the client flagged it in doubt or it timed out, and its error chain (the call's, when the
// record has none) does not show every attempt refused. The timeout is looked for in the call's error
// too, because the client leaves a node's unfinished writes unflagged when the last record of its
// batch is a read. It is only asked of overloaded records, so the many records that fail for other
// reasons pay nothing for it.
func mayHaveApplied(rec aerospike.BatchRecordIfc, callErr aerospike.Error) bool {
	if _, read := rec.(*aerospike.BatchRead); read {
		return false
	}

	br := rec.BatchRec()

	chain := br.Err
	if chain == nil {
		chain = callErr
	}

	if !br.InDoubt && (chain == nil || !chain.Matches(timeoutResultCodes...)) {
		return false
	}

	return !neverApplied(chain)
}

// neverApplied reports whether err's chain shows that no attempt can have applied the write.
// Every link must be a refusal that leaves the write unapplied: DEVICE_OVERLOAD (the server
// refused it), MAX_ERROR_RATE (the breaker refused it before sending) or MAX_RETRIES_EXCEEDED
// (the client stopped after such refusals). The links of each node must also cover every attempt
// from the first, because a failed batch keeps only the last error of all but one node, and an
// attempt missing from the chain may have timed out after sending. Anything else, including a
// timeout, a network error or an error that is not the client's, counts as may have applied.
// One gap remains: when the client splits a batch retry onto a replica, it keeps only the top link
// of the replica's error, so a MAX_RETRIES_EXCEEDED there can hide a timeout on the replica.
func neverApplied(err error) bool {
	if err == nil {
		return false
	}

	attempts := map[*aerospike.Node]map[int]bool{}

	for link := err; link != nil; {
		ae, ok := link.(*aerospike.AerospikeError)
		if !ok {
			return false
		}

		switch ae.ResultCode {
		case types.DEVICE_OVERLOAD:
			// A batch record's server answer is one link, flagged in doubt when an earlier attempt
			// was sent; that attempt is not in the chain, so the link cannot vouch for it.
			if ae.InDoubt && ae.Unwrap() == nil {
				return false
			}
		case types.MAX_ERROR_RATE, types.MAX_RETRIES_EXCEEDED:
		default:
			return false
		}

		if attempts[ae.Node] == nil {
			attempts[ae.Node] = map[int]bool{}
		}

		attempts[ae.Node][ae.Iteration] = true

		link = ae.Unwrap()
	}

	for _, seen := range attempts {
		for i := 0; i < len(seen); i++ {
			if !seen[i] {
				return false
			}
		}
	}

	return true
}

// hasResidualFailure reports whether any record still carries an error. Used at
// the batch success exit to detect a per-record failure that outlived the
// overload retries: the client clears a record's error when it is resent, so it
// is on a record that was not resent, or that failed again for another reason.
func hasResidualFailure(records []aerospike.BatchRecordIfc) bool {
	for _, rec := range records {
		if rec.BatchRec().Err != nil {
			return true
		}
	}

	return false
}

// batchOverloadError picks the error to return when the retry budget is
// exhausted: the last overload-matching top-level error, else the first
// still-failed record's error, so the result always Matches an overload code
// and callers can still recognise the outcome as overload. Note the spend
// circuit breaker no longer treats DEVICE_OVERLOAD as an infrastructure
// failure (it is owned by this retry layer), so an exhausted-budget overload
// no longer trips the breaker.
func batchOverloadError(lastErr aerospike.Error, failed []aerospike.BatchRecordIfc) aerospike.Error {
	if isOverloadError(lastErr) {
		return lastErr
	}

	for _, rec := range failed {
		if recErr := rec.BatchRec().Err; recErr != nil {
			return recErr
		}
	}

	if lastErr != nil {
		return lastErr
	}

	return &aerospike.AerospikeError{ResultCode: types.DEVICE_OVERLOAD}
}

func (c *Client) logOverloadRetry(attempt int, wait time.Duration, err aerospike.Error) {
	if c.logger == nil {
		return
	}

	// DEBUG for the first attempts to keep brief overload blips quiet, WARN
	// once the condition persists — same convention as util/retry.
	if attempt < 5 {
		c.logger.Debugf("aerospike overloaded (attempt %d): %v, retrying in %.3fs", attempt, err, wait.Seconds())
	} else {
		c.logger.Warnf("aerospike overloaded (attempt %d): %v, retrying in %.3fs", attempt, err, wait.Seconds())
	}
}

func (c *Client) logOverloadGiveUp(attempt int, err aerospike.Error) {
	if c.logger == nil {
		return
	}

	c.logger.Errorf("aerospike still overloaded after %v (attempt %d), giving up: %v", c.overloadRetry.maxElapsed, attempt, err)
}
