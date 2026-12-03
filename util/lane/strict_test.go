package lane

import (
	"testing"

	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func strictRefusals(service, boundary, reason string) float64 {
	CountStrictRefusal(service, boundary, reason, 0) // makes sure the counter exists; adds nothing

	return testutil.ToFloat64(prometheusLaneStrictRefusals.WithLabelValues(service, boundary, reason))
}

type recordingLogger struct {
	ulogger.TestLogger
	errors []string
}

func (l *recordingLogger) Errorf(format string, args ...interface{}) {
	l.errors = append(l.errors, format)
}

// CountStrictRefusal adds n under its own service, boundary and reason, and ignores n of 0 or less.
func TestCountStrictRefusalCountsByLabelsAndIgnoresNonPositive(t *testing.T) {
	const service = "strict_test_count"

	CountStrictRefusal(service, StrictCacheAdmit, StrictReasonOwnMissing, 3)
	CountStrictRefusal(service, StrictCacheAdmit, StrictReasonOwnMissing, 2)
	CountStrictRefusal(service, StrictCacheRead, StrictReasonOwnMissing, 1)
	CountStrictRefusal(service, StrictCacheAdmit, StrictReasonMalformed, 4)
	CountStrictRefusal(service, StrictCacheAdmit, StrictReasonOwnMissing, 0)
	CountStrictRefusal(service, StrictCacheAdmit, StrictReasonOwnMissing, -7)

	require.Equal(t, 5.0, strictRefusals(service, StrictCacheAdmit, StrictReasonOwnMissing))
	require.Equal(t, 1.0, strictRefusals(service, StrictCacheRead, StrictReasonOwnMissing))
	require.Equal(t, 4.0, strictRefusals(service, StrictCacheAdmit, StrictReasonMalformed))
	require.Equal(t, 0.0, strictRefusals(service, StrictStoreRead, StrictReasonParentMissing))

	CountStrictRefusal(service, StrictTxMetaSent, StrictReasonOwnMissing, 0)
	require.False(t, prometheusLaneStrictRefusals.DeleteLabelValues(service, StrictTxMetaSent, StrictReasonOwnMissing), "a zero count adds no series")
}

// TxMetaRefusals sorts each refusal by reason, counts them under the service and logs one error line
// per message; a message with no refusal logs and counts nothing.
func TestTxMetaRefusalsAddTotalAndReport(t *testing.T) {
	const service = "strict_test_refusals"

	var r TxMetaRefusals

	logger := &recordingLogger{}

	r.Report(logger, service)
	require.Zero(t, r.Total())
	require.Empty(t, logger.errors, "nothing refused, nothing logged")

	r.Add(StrictReasonPlain)
	r.Add(StrictReasonPlain)
	r.Add(StrictReasonOwnOnly)
	r.Add(StrictReasonMalformed)
	r.Add("some other reason")
	require.Equal(t, 5, r.Total())

	r.Report(logger, service)

	require.Len(t, logger.errors, 1, "one line however many entries were refused")
	require.Equal(t, 2.0, strictRefusals(service, StrictTxMetaReceived, StrictReasonPlain))
	require.Equal(t, 1.0, strictRefusals(service, StrictTxMetaReceived, StrictReasonOwnOnly))
	require.Equal(t, 2.0, strictRefusals(service, StrictTxMetaReceived, StrictReasonMalformed), "an unknown reason counts as malformed")
}
