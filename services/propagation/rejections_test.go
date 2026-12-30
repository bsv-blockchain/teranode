package propagation

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	bec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/test/utils/transactions"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/tracing"
	"github.com/labstack/echo/v4"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// rejectionCounts reads every series of the rejected-transactions counter.
func rejectionCounts(t *testing.T) map[string]float64 {
	t.Helper()

	counts := make(map[string]float64, len(rejectionReasons))
	for _, reason := range rejectionReasons {
		counts[reason] = testutil.ToFloat64(prometheusRejectedTransactions.WithLabelValues(reason))
	}

	return counts
}

// requireRejectionDelta asserts that between before and now exactly want were
// counted under reason and nothing under any other reason.
func requireRejectionDelta(t *testing.T, before map[string]float64, reason string, want float64) {
	t.Helper()

	after := rejectionCounts(t)
	for _, r := range rejectionReasons {
		expected := 0.0
		if r == reason {
			expected = want
		}

		require.InDelta(t, expected, after[r]-before[r], 0, "reason %q", r)
	}
}

// The bucket lets a burst through, then one line per interval, and the line
// that gets through reports how many were dropped before it.
func TestMissingParentLogWrite(t *testing.T) {
	var l missingParentLog

	// write reports whether a line was emitted and the count it carried.
	write := func(now time.Time) (bool, uint64) {
		emitted, carried := false, uint64(0)
		l.write(now, func(suppressed uint64) { emitted, carried = true, suppressed })

		return emitted, carried
	}

	start := time.Unix(1_700_000_000, 0)

	for i := 0; i < missingParentLogBurst; i++ {
		emitted, suppressed := write(start)
		require.True(t, emitted, "burst line %d", i)
		require.Zero(t, suppressed)
	}

	for i := 0; i < 1000; i++ {
		emitted, _ := write(start.Add(missingParentLogInterval - time.Nanosecond))
		require.False(t, emitted, "line %d inside the first interval", i)
	}

	emitted, suppressed := write(start.Add(missingParentLogInterval))
	require.True(t, emitted)
	require.Equal(t, uint64(1000), suppressed)

	emitted, _ = write(start.Add(missingParentLogInterval))
	require.False(t, emitted, "one interval earns one line")

	// A long quiet spell refills the bucket only up to the burst.
	later := start.Add(1000 * missingParentLogInterval)
	for i := 0; i < missingParentLogBurst; i++ {
		emitted, _ = write(later)
		require.True(t, emitted, "refilled burst line %d", i)
	}

	emitted, _ = write(later)
	require.False(t, emitted)
}

// A rejection racing a line that has its token waits until that line is out,
// so the count it adds goes on the next line, not one written before it.
func TestMissingParentLogWriteHoldsTheCountUntilTheLineIsOut(t *testing.T) {
	var l missingParentLog

	now := time.Unix(1_700_000_000, 0)
	for i := 0; i < missingParentLogBurst-1; i++ {
		l.write(now, func(uint64) {})
	}

	inEmit, release, raced := make(chan struct{}), make(chan struct{}), make(chan struct{})

	go func() {
		l.write(now, func(uint64) {
			close(inEmit)
			<-release
		})
	}()

	<-inEmit

	go func() {
		l.write(now, func(uint64) { t.Error("the bucket is empty; nothing may be emitted") })
		close(raced)
	}()

	select {
	case <-raced:
		t.Fatal("a rejection was counted while the previous line was still being written")
	case <-time.After(50 * time.Millisecond):
	}

	close(release)
	<-raced

	var carried uint64

	l.write(now.Add(missingParentLogInterval), func(suppressed uint64) { carried = suppressed })
	require.Equal(t, uint64(1), carried)
}

// Every reason's series is on a fresh scrape at zero, before any rejection.
func TestRejectedTransactionsSeriesExistAtStartup(t *testing.T) {
	reg := prometheus.NewRegistry()
	newRejectedTransactionsCounter(reg)

	families, err := reg.Gather()
	require.NoError(t, err)
	require.Len(t, families, 1)

	got := make(map[string]float64)
	for _, m := range families[0].GetMetric() {
		require.Len(t, m.GetLabel(), 1)
		got[m.GetLabel()[0].GetValue()] = m.GetCounter().GetValue()
	}

	want := make(map[string]float64, len(rejectionReasons))
	for _, reason := range rejectionReasons {
		want[reason] = 0
	}

	require.Equal(t, want, got)
}

func TestRejectionReason(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"missing parent", errors.NewTxMissingParentError("parent gone"), rejectionReasonMissingParent},
		// The DAH grace's fault shape: a node fault under missing-parent keeps its 422.
		{"missing parent over a node fault", errors.NewTxMissingParentError("grace undecided", errors.NewServiceUnavailableError("blockchain down")), rejectionReasonMissingParent},
		{"wrapped missing parent", errors.NewProcessingError("wrap", errors.NewTxMissingParentError("parent gone")), rejectionReasonMissingParent},
		{"invalid", errors.NewTxInvalidError("bad script"), rejectionReasonInvalid},
		{"policy", errors.NewTxPolicyError("fee too low"), rejectionReasonInvalid},
		{"double spend", errors.NewTxInvalidDoubleSpendError("spent"), rejectionReasonConflict},
		{"frozen", errors.NewUtxoFrozenError("frozen"), rejectionReasonFrozen},
		{"unavailable", errors.NewServiceUnavailableError("syncing"), rejectionReasonUnavailable},
		{"storage fault", errors.NewStorageError("disk"), rejectionReasonError},
		{"duplicate is not a rejection", errors.NewTxExistsError("already have it"), ""},
		{"no error", nil, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, rejectionReason(tc.err))
		})
	}
}

// A batch of children of a parent this node never saw, through /txs and a real
// in-process validator: each child is counted, and the log carries at most a
// burst of lines, each naming the child and the parent.
func TestHandleMultipleTx_MissingParentCountedAndLogBounded(t *testing.T) {
	tracing.SetupMockTracer()
	initPrometheusMetrics()

	ps, _ := newLocallyValidatingServer(t, ulogger.TestLogger{}, "missing_parent")
	logger := &lineLogger{}
	ps.logger = logger

	const children = 3 * missingParentLogBurst

	privKey, pubKey := bec.PrivateKeyFromBytes([]byte("THIS_IS_A_DETERMINISTIC_PRIVATE_KEY"))

	// The parent is never written to the UTXO store.
	parent := transactions.Create(t,
		transactions.WithCoinbaseData(100, "/Test miner/"),
		transactions.WithP2PKHOutputs(children, 50e6, pubKey),
	)

	body := make([]byte, 0, 1024)
	childIDs := make(map[string]bool, children)

	for i := uint32(0); i < children; i++ {
		child := transactions.Create(t,
			transactions.WithPrivateKey(privKey),
			transactions.WithInput(parent, i),
			transactions.WithP2PKHOutputs(1, 1000),
		)
		childIDs[child.TxID()] = true
		body = append(body, child.ExtendedBytes()...)
	}

	before := rejectionCounts(t)

	rec := httptest.NewRecorder()
	c := echo.New().NewContext(httptest.NewRequest(http.MethodPost, "/txs", bytes.NewReader(body)), rec)
	require.NoError(t, ps.handleMultipleTx(t.Context())(c))
	require.Equal(t, http.StatusUnprocessableEntity, rec.Code, rec.Body.String())

	requireRejectionDelta(t, before, rejectionReasonMissingParent, children)

	var lines []string

	for _, line := range logger.captured() {
		if strings.Contains(line, "more missing-parent rejections not logged") {
			lines = append(lines, line)
		}
	}

	require.Len(t, lines, missingParentLogBurst)

	for _, line := range lines {
		require.Contains(t, line, "parent "+parent.TxID()+" not found", "the line must name the parent the validator could not find")

		named := false
		for id := range childIDs {
			named = named || strings.Contains(line, "["+id+"]")
		}

		require.True(t, named, "the line must name a child in the batch: %s", line)
	}
}
