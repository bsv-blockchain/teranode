package uaerospike

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/teranode/util/test"
	aerospike2 "github.com/bsv-blockchain/testcontainers-aerospike-go"
	"github.com/stretchr/testify/require"
)

func newOverloadTestClient(maxElapsed, baseBackoff, maxBackoff time.Duration) *Client {
	return &Client{
		stats: NewClientStats(),
		overloadRetry: overloadRetryConfig{
			maxElapsed:  maxElapsed,
			baseBackoff: baseBackoff,
			maxBackoff:  maxBackoff,
		},
	}
}

func overloadErr(code types.ResultCode) aerospike.Error {
	return &aerospike.AerospikeError{ResultCode: code}
}

// breakerRefusalErr stands in for the client's chained error, whose wrapped field cannot be set
// from outside the client: the outer code is the embedded error's, and the breaker's code sits
// inside the chain.
type breakerRefusalErr struct {
	outerErr
}

// outerErr names the embedded error, so its field does not shadow the Error method.
type outerErr = aerospike.Error

func (e breakerRefusalErr) Matches(rcs ...types.ResultCode) bool {
	return e.outerErr.Matches(rcs...) || slices.Contains(rcs, types.MAX_ERROR_RATE)
}

// timeoutRefusalErr is a breaker refusal whose chain also holds an earlier attempt's timeout.
type timeoutRefusalErr struct {
	breakerRefusalErr
}

func (e timeoutRefusalErr) Matches(rcs ...types.ResultCode) bool {
	return e.breakerRefusalErr.Matches(rcs...) || slices.Contains(rcs, types.TIMEOUT)
}

// nonRefusalChainErr stands in for a chain holding a link that is not a refusal, such as an attempt
// that found the connection pool empty; its in-doubt flag and codes are the embedded error's.
type nonRefusalChainErr struct {
	outerErr
}

func newTestBatchRecords(t *testing.T, n int) []aerospike.BatchRecordIfc {
	t.Helper()

	records := make([]aerospike.BatchRecordIfc, n)

	for i := 0; i < n; i++ {
		key, err := aerospike.NewKey("test", "test", i)
		require.NoError(t, err)

		records[i] = aerospike.NewBatchWrite(nil, key, aerospike.PutOp(aerospike.NewBin("bin", i)))
	}

	return records
}

func TestIsOverloadError(t *testing.T) {
	t.Run("nil error is not overload", func(t *testing.T) {
		require.False(t, isOverloadError(nil))
	})

	t.Run("DEVICE_OVERLOAD is overload", func(t *testing.T) {
		require.True(t, isOverloadError(overloadErr(types.DEVICE_OVERLOAD)))
	})

	t.Run("MAX_ERROR_RATE is overload", func(t *testing.T) {
		require.True(t, isOverloadError(overloadErr(types.MAX_ERROR_RATE)))
	})

	t.Run("other codes are not overload", func(t *testing.T) {
		require.False(t, isOverloadError(overloadErr(types.KEY_NOT_FOUND_ERROR)))
		require.False(t, isOverloadError(overloadErr(types.TIMEOUT)))
		require.False(t, isOverloadError(overloadErr(types.KEY_BUSY)))
	})
}

func TestOverloadRetryDefaults(t *testing.T) {
	t.Run("defaults applied when no option given", func(t *testing.T) {
		cfg := newClientConfig(nil)
		require.Equal(t, defaultOverloadRetryMaxElapsed, cfg.overloadRetry.maxElapsed)
		require.Equal(t, defaultOverloadRetryBaseBackoff, cfg.overloadRetry.baseBackoff)
		require.Equal(t, defaultOverloadRetryMaxBackoff, cfg.overloadRetry.maxBackoff)
	})

	t.Run("WithOverloadRetry overrides defaults", func(t *testing.T) {
		cfg := newClientConfig([]ClientOption{WithOverloadRetry(time.Second, time.Millisecond, 10*time.Millisecond)})
		require.Equal(t, time.Second, cfg.overloadRetry.maxElapsed)
		require.Equal(t, time.Millisecond, cfg.overloadRetry.baseBackoff)
		require.Equal(t, 10*time.Millisecond, cfg.overloadRetry.maxBackoff)
	})
}

func TestJitteredBackoff(t *testing.T) {
	t.Run("non-positive durations are returned unchanged", func(t *testing.T) {
		require.Equal(t, time.Duration(0), jitteredBackoff(0))
		require.Equal(t, -time.Second, jitteredBackoff(-time.Second))
	})

	t.Run("stays within the jitter band and actually varies", func(t *testing.T) {
		const base = time.Second

		minWait := time.Duration(float64(base) * (1 - overloadRetryJitter))
		maxWait := time.Duration(float64(base) * (1 + overloadRetryJitter))

		seen := make(map[time.Duration]struct{})

		for i := 0; i < 1000; i++ {
			got := jitteredBackoff(base)
			require.GreaterOrEqual(t, got, minWait)
			require.LessOrEqual(t, got, maxWait)
			seen[got] = struct{}{}
		}

		require.Greater(t, len(seen), 1, "jitter must decorrelate retries, not return a constant")
	})
}

func TestRetryOnOverload(t *testing.T) {
	t.Run("success first try calls once", func(t *testing.T) {
		c := newOverloadTestClient(50*time.Millisecond, time.Millisecond, 4*time.Millisecond)

		calls := 0
		err := c.retryOnOverload(true, func() aerospike.Error {
			calls++
			return nil
		})

		require.Nil(t, err)
		require.Equal(t, 1, calls)
	})

	t.Run("overload twice then success", func(t *testing.T) {
		c := newOverloadTestClient(time.Second, time.Millisecond, 4*time.Millisecond)

		calls := 0
		err := c.retryOnOverload(true, func() aerospike.Error {
			calls++
			if calls <= 2 {
				return overloadErr(types.DEVICE_OVERLOAD)
			}
			return nil
		})

		require.Nil(t, err)
		require.Equal(t, 3, calls)
	})

	// A write is not resent when an attempt may have reached the server; a read always may be. An
	// attempt the client never sent (an empty connection pool) does not count.
	for _, tc := range []struct {
		name      string
		write     bool
		refused   aerospike.Error
		wantCalls int
	}{
		{"a write refused after a timeout is not retried", true, timeoutRefusalErr{breakerRefusalErr{overloadErr(types.MAX_RETRIES_EXCEEDED)}}, 1},
		{"a read refused after a timeout is retried", false, timeoutRefusalErr{breakerRefusalErr{overloadErr(types.MAX_RETRIES_EXCEEDED)}}, 2},
		{"a write refused after an attempt that found the pool empty is retried", true, nonRefusalChainErr{overloadErr(types.DEVICE_OVERLOAD)}, 2},
		{"a write in doubt after an attempt that was not a refusal is not retried", true, nonRefusalChainErr{&aerospike.AerospikeError{ResultCode: types.DEVICE_OVERLOAD, InDoubt: true}}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newOverloadTestClient(time.Second, time.Millisecond, 4*time.Millisecond)

			calls := 0
			err := c.retryOnOverload(tc.write, func() aerospike.Error {
				calls++
				if calls == 1 {
					return tc.refused
				}
				return nil
			})

			require.Equal(t, tc.wantCalls, calls)
			require.Equal(t, tc.wantCalls == 1, err != nil, "a write that was not retried keeps its error")
		})
	}

	// After a first refusal, a retry that may have reached the server stops a write, never a read; a
	// retry whose attempt was never sent (an empty pool) before the server refused it goes on.
	for _, tc := range []struct {
		name      string
		write     bool
		second    aerospike.Error
		wantCalls int
	}{
		{"a write that may have been applied on a retry is not resent again", true, timeoutRefusalErr{breakerRefusalErr{overloadErr(types.MAX_RETRIES_EXCEEDED)}}, 2},
		{"a read that timed out on a retry is retried again", false, timeoutRefusalErr{breakerRefusalErr{overloadErr(types.MAX_RETRIES_EXCEEDED)}}, 3},
		{"a retry that found the pool empty before the server refused it is retried again", true, nonRefusalChainErr{overloadErr(types.DEVICE_OVERLOAD)}, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newOverloadTestClient(time.Second, time.Millisecond, 4*time.Millisecond)

			calls := 0
			err := c.retryOnOverload(tc.write, func() aerospike.Error {
				calls++
				switch calls {
				case 1:
					return overloadErr(types.DEVICE_OVERLOAD)
				case 2:
					return tc.second
				default:
					return nil
				}
			})

			require.Equal(t, tc.wantCalls, calls)
			require.Equal(t, tc.wantCalls == 2, err != nil, "a write that was not resent keeps its error")
		})
	}

	t.Run("non-overload error returned immediately", func(t *testing.T) {
		c := newOverloadTestClient(time.Second, time.Millisecond, 4*time.Millisecond)

		calls := 0
		err := c.retryOnOverload(true, func() aerospike.Error {
			calls++
			return overloadErr(types.KEY_NOT_FOUND_ERROR)
		})

		require.NotNil(t, err)
		require.True(t, err.Matches(types.KEY_NOT_FOUND_ERROR))
		require.Equal(t, 1, calls)
	})

	t.Run("overload turning into non-overload error stops retrying", func(t *testing.T) {
		c := newOverloadTestClient(time.Second, time.Millisecond, 4*time.Millisecond)

		calls := 0
		err := c.retryOnOverload(true, func() aerospike.Error {
			calls++
			if calls == 1 {
				return overloadErr(types.MAX_ERROR_RATE)
			}
			return overloadErr(types.PARAMETER_ERROR)
		})

		require.NotNil(t, err)
		require.True(t, err.Matches(types.PARAMETER_ERROR))
		require.Equal(t, 2, calls)
	})

	t.Run("permanent overload returns overload error after budget", func(t *testing.T) {
		c := newOverloadTestClient(20*time.Millisecond, time.Millisecond, 4*time.Millisecond)

		calls := 0
		start := time.Now()
		err := c.retryOnOverload(true, func() aerospike.Error {
			calls++
			return overloadErr(types.DEVICE_OVERLOAD)
		})
		elapsed := time.Since(start)

		require.NotNil(t, err)
		require.True(t, err.Matches(types.DEVICE_OVERLOAD))
		require.Greater(t, calls, 1, "should have retried at least once")
		require.GreaterOrEqual(t, elapsed, 20*time.Millisecond, "should have kept retrying until the budget elapsed")
	})

	t.Run("sleep is capped to the remaining budget", func(t *testing.T) {
		// baseBackoff far exceeds maxElapsed: without capping, the first sleep
		// alone overshoots the budget by the full backoff. The sleep must be
		// clamped to the time remaining so maxElapsed is a real ceiling on the
		// wall time spent retrying.
		c := newOverloadTestClient(20*time.Millisecond, 500*time.Millisecond, 500*time.Millisecond)

		calls := 0
		start := time.Now()
		err := c.retryOnOverload(true, func() aerospike.Error {
			calls++
			return overloadErr(types.DEVICE_OVERLOAD)
		})
		elapsed := time.Since(start)

		require.NotNil(t, err)
		require.True(t, err.Matches(types.DEVICE_OVERLOAD))
		require.Greater(t, calls, 1, "should have retried at least once")
		require.Less(t, elapsed, 250*time.Millisecond, "sleep must be capped to the remaining budget, not the full backoff")
	})

	t.Run("permit is released during the backoff sleep", func(t *testing.T) {
		// With a real capacity-1 semaphore, the retry loop must not hold the
		// permit across its backoff sleep — otherwise sustained overload starves
		// every other caller into ErrTimeout. do() always reports overload so
		// the loop runs for the whole budget; a second caller must still be able
		// to take the permit while the retrier sleeps.
		c := newOverloadTestClient(600*time.Millisecond, 100*time.Millisecond, 100*time.Millisecond)
		c.connSemaphore = make(chan struct{}, 1)

		firstCall := make(chan struct{}, 1)
		done := make(chan struct{})

		go func() {
			defer close(done)

			// Mirror the wrapper methods: hold a permit for the whole call.
			_ = c.acquirePermit(nil)
			defer c.releasePermit()

			_ = c.retryOnOverload(true, func() aerospike.Error {
				select {
				case firstCall <- struct{}{}:
				default:
				}
				return overloadErr(types.DEVICE_OVERLOAD)
			})
		}()

		<-firstCall // first attempt done; the loop is now backing off

		select {
		case c.connSemaphore <- struct{}{}:
			<-c.connSemaphore // hand it back so the retrier can re-acquire
		case <-time.After(300 * time.Millisecond):
			t.Fatal("permit was not released during the backoff sleep (held across retries)")
		}

		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("retry did not complete")
		}
	})

	t.Run("maxElapsed zero disables retry", func(t *testing.T) {
		c := newOverloadTestClient(0, time.Millisecond, 4*time.Millisecond)

		calls := 0
		err := c.retryOnOverload(true, func() aerospike.Error {
			calls++
			return overloadErr(types.DEVICE_OVERLOAD)
		})

		require.NotNil(t, err)
		require.True(t, err.Matches(types.DEVICE_OVERLOAD))
		require.Equal(t, 1, calls)
	})
}

func TestRetryBatchOnOverload(t *testing.T) {
	setResult := func(rec aerospike.BatchRecordIfc, code types.ResultCode) {
		br := rec.BatchRec()
		br.ResultCode = code

		if code == types.OK {
			br.Err = nil
		} else {
			br.Err = overloadErr(code)
		}
	}

	t.Run("all OK first try calls once", func(t *testing.T) {
		c := newOverloadTestClient(50*time.Millisecond, time.Millisecond, 4*time.Millisecond)
		records := newTestBatchRecords(t, 3)

		calls := 0
		err := c.retryBatchOnOverload(records, func(recs []aerospike.BatchRecordIfc) aerospike.Error {
			calls++
			for _, rec := range recs {
				setResult(rec, types.OK)
			}
			return nil
		})

		require.Nil(t, err)
		require.Equal(t, 1, calls)
	})

	t.Run("overloaded subset retried until success", func(t *testing.T) {
		c := newOverloadTestClient(time.Second, time.Millisecond, 4*time.Millisecond)
		records := newTestBatchRecords(t, 5)

		var callSizes []int
		err := c.retryBatchOnOverload(records, func(recs []aerospike.BatchRecordIfc) aerospike.Error {
			callSizes = append(callSizes, len(recs))

			for i, rec := range recs {
				if len(callSizes) == 1 && (i == 0 || i == 2) {
					setResult(rec, types.DEVICE_OVERLOAD)
				} else {
					setResult(rec, types.OK)
				}
			}
			return nil
		})

		require.Nil(t, err)
		require.Equal(t, []int{5, 2}, callSizes, "second call must resubmit exactly the overloaded records")

		for _, rec := range records {
			require.Equal(t, types.OK, rec.BatchRec().ResultCode)
		}
	})

	// A one-key share of a batch goes out as a single command, which stamps the record with
	// MAX_RETRIES_EXCEEDED and keeps the breaker's MAX_ERROR_RATE inside the error chain. The client
	// flags a breaker refusal in doubt although nothing was sent.
	for _, tc := range []struct {
		name    string
		code    types.ResultCode
		refused aerospike.Error
		inDoubt bool
	}{
		{"a record refused alone on its node is resubmitted", types.MAX_RETRIES_EXCEEDED, breakerRefusalErr{overloadErr(types.MAX_RETRIES_EXCEEDED)}, false},
		{"a breaker refusal flagged in doubt is resubmitted", types.MAX_ERROR_RATE, &aerospike.AerospikeError{ResultCode: types.MAX_ERROR_RATE, InDoubt: true}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newOverloadTestClient(time.Second, time.Millisecond, 4*time.Millisecond)
			records := newTestBatchRecords(t, 3)

			var callSizes []int
			err := c.retryBatchOnOverload(records, func(recs []aerospike.BatchRecordIfc) aerospike.Error {
				callSizes = append(callSizes, len(recs))

				for _, rec := range recs {
					if len(callSizes) == 1 && rec == records[1] {
						rec.BatchRec().ResultCode = tc.code
						rec.BatchRec().Err = tc.refused
						rec.BatchRec().InDoubt = tc.inDoubt
					} else {
						setResult(rec, types.OK)
					}
				}

				if len(callSizes) == 1 {
					return tc.refused
				}

				return nil
			})

			require.Nil(t, err)
			require.Equal(t, []int{3, 1}, callSizes, "the refused record must be resent")
			require.Nil(t, records[1].BatchRec().Err)
		})
	}

	// A write that may have been applied by an earlier attempt is not resent: resending a write
	// that is not idempotent could apply it twice.
	for _, tc := range []struct {
		name    string
		code    types.ResultCode
		refused aerospike.Error
		inDoubt bool
	}{
		{"an in-doubt record whose chain the client did not build is not resubmitted", types.MAX_RETRIES_EXCEEDED, breakerRefusalErr{overloadErr(types.MAX_RETRIES_EXCEEDED)}, true},
		{"a record refused alone after a timeout is not resubmitted", types.MAX_RETRIES_EXCEEDED, timeoutRefusalErr{breakerRefusalErr{overloadErr(types.MAX_RETRIES_EXCEEDED)}}, false},
		{"an in-doubt refusal with an earlier attempt missing from its chain is not resubmitted", types.MAX_ERROR_RATE, &aerospike.AerospikeError{ResultCode: types.MAX_ERROR_RATE, Iteration: 2, InDoubt: true}, true},
		{"a breaker-refused record after a timeout is not resubmitted", types.MAX_ERROR_RATE, timeoutRefusalErr{breakerRefusalErr{overloadErr(types.MAX_ERROR_RATE)}}, false},
		{"an in-doubt record the device refused on a retry is not resubmitted", types.DEVICE_OVERLOAD, &aerospike.AerospikeError{ResultCode: types.DEVICE_OVERLOAD, InDoubt: true}, true},
		{"a refused record whose error is a timeout is not resubmitted", types.DEVICE_OVERLOAD, &aerospike.AerospikeError{ResultCode: types.TIMEOUT}, false},
		{"an in-doubt refused record with no error is not resubmitted", types.DEVICE_OVERLOAD, nil, true},
		{"a server answer over an earlier breaker refusal is not resubmitted", types.KEY_NOT_FOUND_ERROR, breakerRefusalErr{overloadErr(types.KEY_NOT_FOUND_ERROR)}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newOverloadTestClient(time.Second, time.Millisecond, 4*time.Millisecond)
			records := newTestBatchRecords(t, 3)

			refused := tc.refused

			var callSizes []int
			err := c.retryBatchOnOverload(records, func(recs []aerospike.BatchRecordIfc) aerospike.Error {
				callSizes = append(callSizes, len(recs))

				for _, rec := range recs {
					if rec == records[1] {
						rec.BatchRec().ResultCode = tc.code
						rec.BatchRec().Err = refused
						rec.BatchRec().InDoubt = tc.inDoubt
					} else {
						setResult(rec, types.OK)
					}
				}

				return nil
			})

			// The client reports such a record on the record with a nil batch error, so the call
			// does too; callers read records one by one, and the held-back one keeps its error.
			require.NoError(t, err)
			require.Equal(t, []int{3}, callSizes, "a write that may have been applied must not be resent")
			require.Equal(t, refused, records[1].BatchRec().Err)
		})
	}

	// An unfinished record has no error of its own, so the call's error decides. A node that timed
	// out after receiving its writes leaves them unfinished and in doubt, and its timeout is in the
	// call's chain; a node the breaker refused before sending leaves only refusals there.
	for _, tc := range []struct {
		name      string
		callErr   aerospike.Error
		recordErr aerospike.Error // the unfinished record's own error, which decides over the call's
		unflagged bool            // the client did not flag the record in doubt
		wantSizes []int
		wantCode  types.ResultCode
	}{
		{"an unfinished in-doubt record is not resubmitted and keeps an error", timeoutRefusalErr{breakerRefusalErr{overloadErr(types.MAX_ERROR_RATE)}}, nil, false, []int{3, 1}, types.NO_RESPONSE},
		{"an unfinished record of a call that timed out is held back without the flag", timeoutRefusalErr{breakerRefusalErr{overloadErr(types.MAX_ERROR_RATE)}}, nil, true, []int{3, 1}, types.NO_RESPONSE},
		{"an unfinished record of a breaker-refused call is resubmitted", &aerospike.AerospikeError{ResultCode: types.MAX_ERROR_RATE, InDoubt: true}, nil, false, []int{3, 2}, types.NO_RESPONSE},
		{"an unfinished record that timed out is held back with its own error", &aerospike.AerospikeError{ResultCode: types.MAX_ERROR_RATE, InDoubt: true}, &aerospike.AerospikeError{ResultCode: types.TIMEOUT, InDoubt: true}, false, []int{3, 1}, types.TIMEOUT},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newOverloadTestClient(time.Second, time.Millisecond, 4*time.Millisecond)
			records := newTestBatchRecords(t, 3)

			var callSizes []int
			err := c.retryBatchOnOverload(records, func(recs []aerospike.BatchRecordIfc) aerospike.Error {
				callSizes = append(callSizes, len(recs))

				if len(callSizes) > 1 {
					for _, rec := range recs {
						setResult(rec, types.OK)
					}

					return nil
				}

				records[0].BatchRec().ResultCode = types.NO_RESPONSE
				records[0].BatchRec().InDoubt = !tc.unflagged
				records[0].BatchRec().Err = tc.recordErr
				setResult(records[1], types.MAX_ERROR_RATE)
				setResult(records[2], types.OK)

				return tc.callErr
			})

			require.Equal(t, tc.wantSizes, callSizes)
			require.NoError(t, err, "the resent records succeeded on the retry")

			undecided := records[0].BatchRec()
			if len(tc.wantSizes) > 1 && tc.wantSizes[1] == 2 {
				require.Nil(t, undecided.Err, "the resent record was written")
				return
			}

			require.NotNil(t, undecided.Err, "the in-doubt record must not read as written")
			require.True(t, undecided.Err.Matches(tc.wantCode))
			require.True(t, undecided.Err.IsInDoubt(), "the error says the write may have been applied")
			require.True(t, undecided.InDoubt)
		})
	}

	// A read changes nothing, so a timeout in its chain, or in the call's, does not hold it back.
	for _, tc := range []struct {
		name    string
		code    types.ResultCode
		readErr aerospike.Error
		callErr aerospike.Error
	}{
		{"a read refused after a timeout is resubmitted", types.MAX_RETRIES_EXCEEDED, timeoutRefusalErr{breakerRefusalErr{overloadErr(types.MAX_RETRIES_EXCEEDED)}}, nil},
		{"an unfinished read of a call that timed out is resubmitted", types.NO_RESPONSE, nil, timeoutRefusalErr{breakerRefusalErr{overloadErr(types.MAX_ERROR_RATE)}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newOverloadTestClient(time.Second, time.Millisecond, 4*time.Millisecond)
			records := []aerospike.BatchRecordIfc{aerospike.NewBatchRead(nil, newTestBatchRecords(t, 1)[0].BatchRec().Key, nil)}

			calls := 0
			err := c.retryBatchOnOverload(records, func(recs []aerospike.BatchRecordIfc) aerospike.Error {
				calls++

				if calls > 1 {
					setResult(recs[0], types.OK)
					return nil
				}

				recs[0].BatchRec().ResultCode = tc.code
				recs[0].BatchRec().Err = tc.readErr

				return tc.callErr
			})

			require.NoError(t, err)
			require.Equal(t, 2, calls)
			require.Nil(t, records[0].BatchRec().Err)
		})
	}

	t.Run("a retry that fails with its record held back returns its error", func(t *testing.T) {
		c := newOverloadTestClient(time.Second, time.Millisecond, 4*time.Millisecond)
		records := newTestBatchRecords(t, 2)

		calls := 0
		err := c.retryBatchOnOverload(records, func(recs []aerospike.BatchRecordIfc) aerospike.Error {
			calls++

			if calls == 1 {
				setResult(records[0], types.OK)
				setResult(records[1], types.DEVICE_OVERLOAD)

				return nil
			}

			recs[0].BatchRec().ResultCode = types.NO_RESPONSE
			recs[0].BatchRec().Err = nil
			recs[0].BatchRec().InDoubt = true

			return timeoutRefusalErr{breakerRefusalErr{overloadErr(types.MAX_RETRIES_EXCEEDED)}}
		})

		require.Equal(t, 2, calls)
		require.NotNil(t, err, "the failed retry must not read as a success")
		require.True(t, err.Matches(types.MAX_RETRIES_EXCEEDED))
	})

	t.Run("non-overload per-record errors are preserved and not resubmitted", func(t *testing.T) {
		c := newOverloadTestClient(time.Second, time.Millisecond, 4*time.Millisecond)
		records := newTestBatchRecords(t, 3)

		var calls [][]aerospike.BatchRecordIfc
		err := c.retryBatchOnOverload(records, func(recs []aerospike.BatchRecordIfc) aerospike.Error {
			calls = append(calls, recs)

			for _, rec := range recs {
				if len(calls) == 1 {
					switch rec {
					case records[0]:
						setResult(rec, types.MAX_ERROR_RATE)
					case records[1]:
						setResult(rec, types.KEY_NOT_FOUND_ERROR)
					default:
						setResult(rec, types.OK)
					}
				} else {
					setResult(rec, types.OK)
				}
			}
			return nil
		})

		require.Nil(t, err)
		require.Len(t, calls, 2)
		require.Len(t, calls[1], 1)
		require.Same(t, records[0], calls[1][0])

		require.Equal(t, types.OK, records[0].BatchRec().ResultCode)
		require.Equal(t, types.KEY_NOT_FOUND_ERROR, records[1].BatchRec().ResultCode)
		require.NotNil(t, records[1].BatchRec().Err)
		require.Equal(t, types.OK, records[2].BatchRec().ResultCode)
	})

	t.Run("non-overload top-level error returned unchanged without retry", func(t *testing.T) {
		c := newOverloadTestClient(time.Second, time.Millisecond, 4*time.Millisecond)
		records := newTestBatchRecords(t, 2)

		calls := 0
		err := c.retryBatchOnOverload(records, func(recs []aerospike.BatchRecordIfc) aerospike.Error {
			calls++
			return overloadErr(types.NETWORK_ERROR)
		})

		require.NotNil(t, err)
		require.True(t, err.Matches(types.NETWORK_ERROR))
		require.Equal(t, 1, calls)
	})

	t.Run("top-level overload error retries unfinished records", func(t *testing.T) {
		c := newOverloadTestClient(time.Second, time.Millisecond, 4*time.Millisecond)
		records := newTestBatchRecords(t, 4)

		var callSizes []int
		err := c.retryBatchOnOverload(records, func(recs []aerospike.BatchRecordIfc) aerospike.Error {
			callSizes = append(callSizes, len(recs))

			if len(callSizes) == 1 {
				// Client-side rejection (e.g. MAX_ERROR_RATE breaker): records keep
				// their initial NO_RESPONSE result code.
				return overloadErr(types.MAX_ERROR_RATE)
			}

			for _, rec := range recs {
				setResult(rec, types.OK)
			}
			return nil
		})

		require.Nil(t, err)
		require.Equal(t, []int{4, 4}, callSizes, "all unfinished records must be resubmitted")
	})

	t.Run("exhaustion returns overload error", func(t *testing.T) {
		c := newOverloadTestClient(20*time.Millisecond, time.Millisecond, 4*time.Millisecond)
		records := newTestBatchRecords(t, 2)

		calls := 0
		err := c.retryBatchOnOverload(records, func(recs []aerospike.BatchRecordIfc) aerospike.Error {
			calls++
			for _, rec := range recs {
				setResult(rec, types.DEVICE_OVERLOAD)
			}
			return nil
		})

		require.NotNil(t, err)
		require.True(t, err.Matches(types.DEVICE_OVERLOAD))
		require.Greater(t, calls, 1, "should have retried at least once")
	})

	t.Run("sleep is capped to the remaining budget", func(t *testing.T) {
		// baseBackoff far exceeds maxElapsed: the per-attempt sleep must be
		// clamped to the remaining budget so maxElapsed bounds the batch retry
		// wall time too.
		c := newOverloadTestClient(20*time.Millisecond, 500*time.Millisecond, 500*time.Millisecond)
		records := newTestBatchRecords(t, 2)

		calls := 0
		start := time.Now()
		err := c.retryBatchOnOverload(records, func(recs []aerospike.BatchRecordIfc) aerospike.Error {
			calls++
			for _, rec := range recs {
				setResult(rec, types.DEVICE_OVERLOAD)
			}
			return nil
		})
		elapsed := time.Since(start)

		require.NotNil(t, err)
		require.True(t, err.Matches(types.DEVICE_OVERLOAD))
		require.Greater(t, calls, 1, "should have retried at least once")
		require.Less(t, elapsed, 250*time.Millisecond, "sleep must be capped to the remaining budget, not the full backoff")
	})

	// A BATCH_FAILED call with one overloaded record, resent to success, and one record that is not
	// resent and stays failed: BATCH_FAILED must be kept, or callers that read only the call's error
	// would take it for a success.
	for _, tc := range []struct {
		name string
		left *aerospike.AerospikeError
	}{
		{"mixed batch preserves BATCH_FAILED when a non-overload record stays failed", &aerospike.AerospikeError{ResultCode: types.FILTERED_OUT}},
		{"mixed batch preserves BATCH_FAILED when a write is held back", &aerospike.AerospikeError{ResultCode: types.DEVICE_OVERLOAD, InDoubt: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newOverloadTestClient(time.Second, time.Millisecond, 4*time.Millisecond)
			records := newTestBatchRecords(t, 3)

			calls := 0
			err := c.retryBatchOnOverload(records, func(recs []aerospike.BatchRecordIfc) aerospike.Error {
				calls++

				if calls == 1 {
					setResult(records[0], types.DEVICE_OVERLOAD)
					records[1].BatchRec().ResultCode = tc.left.ResultCode
					records[1].BatchRec().Err = tc.left
					records[1].BatchRec().InDoubt = tc.left.InDoubt
					setResult(records[2], types.OK)

					return overloadErr(types.BATCH_FAILED)
				}

				require.Equal(t, records[:1], recs, "only the overloaded record is resent")
				setResult(recs[0], types.OK)

				return nil
			})

			require.NotNil(t, err, "must not swallow BATCH_FAILED while a record is still failed")
			require.True(t, err.Matches(types.BATCH_FAILED))
			require.Equal(t, 2, calls)
			require.Equal(t, types.OK, records[0].BatchRec().ResultCode, "overloaded record retried to success")
			require.Equal(t, tc.left.ResultCode, records[1].BatchRec().ResultCode, "the failure is preserved on the record")
		})
	}

	t.Run("maxElapsed zero disables batch retry", func(t *testing.T) {
		c := newOverloadTestClient(0, time.Millisecond, 4*time.Millisecond)
		records := newTestBatchRecords(t, 2)

		calls := 0
		err := c.retryBatchOnOverload(records, func(recs []aerospike.BatchRecordIfc) aerospike.Error {
			calls++
			for _, rec := range recs {
				setResult(rec, types.DEVICE_OVERLOAD)
			}
			return nil
		})

		require.Nil(t, err, "disabled retry must return the original outcome unchanged")
		require.Equal(t, 1, calls)
	})
}

// TestRetryOnOverload_AbortsOnClose is the regression guard for issue 1270: a
// retry loop parked in overload backoff must return promptly when Close signals
// shutdown, rather than running out the full maxElapsed budget.
func TestRetryOnOverload_AbortsOnClose(t *testing.T) {
	t.Run("single-record retry aborts", func(t *testing.T) {
		// Long budget so a non-cancellable loop would run for ~2 minutes.
		c := newOverloadTestClient(2*time.Minute, 100*time.Millisecond, 500*time.Millisecond)
		c.closed = make(chan struct{})

		done := make(chan aerospike.Error, 1)
		start := time.Now()

		go func() {
			done <- c.retryOnOverload(true, func() aerospike.Error {
				return overloadErr(types.DEVICE_OVERLOAD) // never recovers
			})
		}()

		time.Sleep(30 * time.Millisecond) // let it enter backoff
		c.Close()

		select {
		case err := <-done:
			require.True(t, err.Matches(types.DEVICE_OVERLOAD))
			require.Less(t, time.Since(start), 5*time.Second,
				"retry must abort on Close, not run the full maxElapsed budget")
		case <-time.After(10 * time.Second):
			t.Fatal("retryOnOverload did not return after Close")
		}
	})

	t.Run("batch retry aborts", func(t *testing.T) {
		c := newOverloadTestClient(2*time.Minute, 100*time.Millisecond, 500*time.Millisecond)
		c.closed = make(chan struct{})

		records := newTestBatchRecords(t, 2)
		done := make(chan aerospike.Error, 1)
		start := time.Now()

		go func() {
			done <- c.retryBatchOnOverload(records, func(recs []aerospike.BatchRecordIfc) aerospike.Error {
				for _, rec := range recs {
					// Mark every record overloaded so the loop never converges.
					br := rec.BatchRec()
					br.ResultCode = types.DEVICE_OVERLOAD
					br.Err = overloadErr(types.DEVICE_OVERLOAD)
				}
				return overloadErr(types.DEVICE_OVERLOAD)
			})
		}()

		time.Sleep(30 * time.Millisecond)
		c.Close()

		select {
		case <-done:
			require.Less(t, time.Since(start), 5*time.Second,
				"batch retry must abort on Close, not run the full maxElapsed budget")
		case <-time.After(10 * time.Second):
			t.Fatal("retryBatchOnOverload did not return after Close")
		}
	})
}

// With the breaker on, the client flags a write it refused before sending as in doubt. Such a
// write must still be resent once the breaker's window resets, alone on its node or in a batch.
func TestRetryOnOverload_BreakerRefusalIsResent(t *testing.T) {
	ctx := context.Background()

	container, err := aerospike2.RunContainer(ctx, aerospike2.WithImage(test.AerospikeImage))
	test.SkipIfContainerUnavailable(t, err)
	t.Cleanup(func() { _ = container.Terminate(context.Background()) })

	host, err := container.Host(ctx)
	require.NoError(t, err)
	port, err := container.ServicePort(ctx)
	require.NoError(t, err)

	policy := aerospike.NewClientPolicy()
	policy.MaxErrorRate = 1
	policy.ErrorRateWindow = 1

	c, aerr := NewClientWithPolicyAndHostOpts(policy, []*aerospike.Host{aerospike.NewHost(host, port)},
		[]ClientOption{WithOverloadRetry(20*time.Second, 50*time.Millisecond, 500*time.Millisecond)})
	require.Nil(t, aerr)
	t.Cleanup(c.Close)

	task, aerr := c.Client.RegisterUDF(nil, []byte("function slow(rec) local x=0 for i=1,50000000 do x=x+i end return x end"), "slow.lua", aerospike.LUA)
	require.Nil(t, aerr)
	require.Nil(t, <-task.OnComplete())

	// Timed-out UDF calls count as node errors; the breaker then refuses everything until the
	// next tend. A write through the raw client confirms it refuses before the wrapped call.
	trip := func(t *testing.T) {
		slow := aerospike.NewWritePolicy(0, 0)
		slow.SocketTimeout = 5 * time.Millisecond
		slow.TotalTimeout = 30 * time.Millisecond

		probe, _ := aerospike.NewKey("test", "breaker", "probe")

		for range 50 {
			key, _ := aerospike.NewKey("test", "breaker", "slow")
			_, _ = c.Client.Execute(slow, key, "slow", "slow")

			if perr := c.Client.Put(nil, probe, aerospike.BinMap{"v": 1}); perr != nil && perr.Matches(types.MAX_ERROR_RATE) {
				return
			}
		}

		t.Fatal("the breaker never refused a write")
	}

	writes := func(t *testing.T, prefix string, n int) []aerospike.BatchRecordIfc {
		records := make([]aerospike.BatchRecordIfc, n)

		for i := range records {
			key, kerr := aerospike.NewKey("test", "breaker", prefix+string(rune('a'+i)))
			require.NoError(t, kerr)

			records[i] = aerospike.NewBatchWrite(nil, key, aerospike.PutOp(aerospike.NewBin("v", i+1)))
		}

		return records
	}

	for _, tc := range []struct {
		name string
		n    int
	}{
		{"a write batch", 3},
		{"a lone write", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			records := writes(t, tc.name, tc.n)

			trip(t)

			start := time.Now()
			err := c.BatchOperate(aerospike.NewBatchPolicy(), records)
			elapsed := time.Since(start)

			require.Nil(t, err)
			require.Greater(t, elapsed, 100*time.Millisecond, "the first attempt was refused and waited out")

			for i, r := range records {
				require.Nil(t, r.BatchRec().Err)

				rec, gerr := c.Client.Get(nil, r.BatchRec().Key)
				require.Nil(t, gerr)
				require.Equal(t, i+1, rec.Bins["v"])
			}
		})
	}

	t.Run("a single put", func(t *testing.T) {
		key, kerr := aerospike.NewKey("test", "breaker", "put")
		require.NoError(t, kerr)

		trip(t)

		start := time.Now()
		require.Nil(t, c.Put(nil, key, aerospike.BinMap{"v": 7}))
		require.Greater(t, time.Since(start), 100*time.Millisecond, "the first attempt was refused and waited out")

		rec, gerr := c.Client.Get(nil, key)
		require.Nil(t, gerr)
		require.Equal(t, 7, rec.Bins["v"])
	})
}
