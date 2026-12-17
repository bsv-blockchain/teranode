//go:build bvgaps

package blockvalidation

import (
	"context"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockvalidation/catchup"
	"github.com/bsv-blockchain/teranode/services/blockvalidation/testhelpers"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

// GAP-BV-036: four registered metrics are never written, so their dashboards stay empty.
func TestKnownDefect_EveryRegisteredMetricIsWritten(t *testing.T) {
	require.Empty(t, unwrittenMetrics(t))
}

// peerIDLabels returns the peer_id label of every series a collector holds.
func peerIDLabels(t *testing.T, collector prometheus.Collector) []string {
	t.Helper()

	ch := make(chan prometheus.Metric, 64)
	collector.Collect(ch)
	close(ch)

	var labels []string

	for metric := range ch {
		var m dto.Metric
		require.NoError(t, metric.Write(&m))

		for _, pair := range m.GetLabel() {
			if pair.GetName() == "peer_id" {
				labels = append(labels, pair.GetValue())
			}
		}
	}

	return labels
}

// GAP-BV-036, BV-OBSERVABILITY-009: the catchup duration and headers-fetched metrics fill their
// peer_id label with the peer's ID, like the catchup error counter, not the URL it serves from.
func TestKnownDefect_CatchupMetricsLabelThePeerByID(t *testing.T) {
	initPrometheusMetrics()

	nBits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)

	ancestor := &model.BlockHeader{Version: 1, HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}, Bits: *nBits, Timestamp: 1}
	testhelpers.MineHeader(ancestor)

	tests := []struct {
		name      string
		collector prometheus.Collector
		record    func(t *testing.T, catchupCtx *CatchupContext)
	}{
		{
			name:      "catchup duration",
			collector: prometheusCatchupDuration,
			record: func(t *testing.T, catchupCtx *CatchupContext) {
				u := &Server{logger: ulogger.TestLogger{}, p2pClient: &catchupReportRecorder{}}

				var noErr error
				u.releaseCatchupLock(catchupCtx, &noErr)
			},
		},
		{
			name:      "headers fetched",
			collector: prometheusCatchupHeadersFetched,
			record: func(t *testing.T, catchupCtx *CatchupContext) {
				u := &Server{
					logger:           ulogger.TestLogger{},
					settings:         test.CreateBaseTestSettings(t),
					headerChainCache: catchup.NewHeaderChainCache(ulogger.TestLogger{}),
				}

				require.NoError(t, u.buildHeaderCache(catchupCtx))
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			headers := forkHeadersFrom(t, ancestor, 3, 1, 0)
			peerID := "peer-" + tc.name

			tc.record(t, &CatchupContext{
				blockUpTo:          &model.Block{Header: headers[len(headers)-1]},
				blockHeaders:       headers,
				commonAncestorHash: ancestor.Hash(),
				baseURL:            "http://peer.example",
				peerID:             peerID,
				startTime:          time.Now(),
			})

			require.Contains(t, peerIDLabels(t, tc.collector), peerID, "the peer_id label does not carry the peer ID")
		})
	}
}

// GAP-BV-036, BV-OBSERVABILITY-008: a revalidation that fails in under a second still adds its
// time to the error histogram's sum; integer division to whole seconds records it as zero.
func TestKnownDefect_RevalidationHistogramsKeepSubSecondDurations(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	bv, _, blockC, _ := newAncestorVerdictFixture(ctx, t, ancestorVerdictFixtureOpts{storeC: false})
	waitForFixtureRevalidateWorkerToExit(t, bv)

	histogram := func() *dto.Histogram {
		var m dto.Metric
		require.NoError(t, prometheusBlockValidationReValidateBlockErr.Write(&m))

		return m.GetHistogram()
	}

	before := histogram()

	bv.processRevalidation(ctx, revalidateBlockData{block: blockC, baseURL: "test"})

	after := histogram()

	require.Equal(t, before.GetSampleCount()+1, after.GetSampleCount(), "the failed revalidation was not observed")
	require.Greater(t, after.GetSampleSum(), before.GetSampleSum(), "a sub-second failure added nothing to the histogram's sum")
}
