package blockvalidation

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// TestSetMinedMetricsAreLabelFree is the regression guard for the unbounded
// Prometheus cardinality issue: the setTxMined retry/drop counters previously
// carried a per-block-hash label, which adds a permanent time series for every
// distinct block that ever retries or is dropped. The offending block hash is
// recorded in the logs instead, so these counters must stay label-free.
func TestSetMinedMetricsAreLabelFree(t *testing.T) {
	initPrometheusMetrics()

	require.NotNil(t, prometheusBlockValidationSetMinedRetries)
	require.NotNil(t, prometheusBlockValidationSetMinedDrops)

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	checked := map[string]bool{
		"teranode_blockvalidation_setmined_retry_total": false,
		"teranode_blockvalidation_setmined_drops_total": false,
	}

	for _, family := range families {
		if _, ok := checked[family.GetName()]; !ok {
			continue
		}

		checked[family.GetName()] = true

		// A label-free counter is a single series whose metric carries no
		// labels. A per-hash label would produce one series per block hash.
		require.Len(t, family.GetMetric(), 1, "%s must be a single series, not one per block hash", family.GetName())
		require.Empty(t, family.GetMetric()[0].GetLabel(), "%s must not carry any variable label", family.GetName())
	}

	for name, found := range checked {
		require.True(t, found, "metric %s should be registered", name)
	}
}

// TestSetMinedMetricsIncrement confirms the label-free counters increment as
// plain counters via Inc().
func TestSetMinedMetricsIncrement(t *testing.T) {
	initPrometheusMetrics()

	retriesBefore := testutil.ToFloat64(prometheusBlockValidationSetMinedRetries)
	dropsBefore := testutil.ToFloat64(prometheusBlockValidationSetMinedDrops)

	prometheusBlockValidationSetMinedRetries.Inc()
	prometheusBlockValidationSetMinedRetries.Inc()
	prometheusBlockValidationSetMinedDrops.Inc()

	require.Equal(t, retriesBefore+2, testutil.ToFloat64(prometheusBlockValidationSetMinedRetries))
	require.Equal(t, dropsBefore+1, testutil.ToFloat64(prometheusBlockValidationSetMinedDrops))
}

// unwrittenMetrics returns the package metrics that _initPrometheusMetrics registers and that no
// production code in the package uses afterwards: no update, and no hand-off to a helper that
// updates it, such as tracing.WithHistogram.
func unwrittenMetrics(t *testing.T) []string {
	t.Helper()

	fset := token.NewFileSet()
	registered := map[string]bool{}
	used := map[string]bool{}

	entries, err := os.ReadDir(".")
	require.NoError(t, err)

	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}

		file, err := parser.ParseFile(fset, filepath.Clean(name), nil, parser.SkipObjectResolution)
		require.NoError(t, err)

		for _, decl := range file.Decls {
			fn, isFunc := decl.(*ast.FuncDecl)
			if !isFunc {
				continue // the var block declares the metrics; it does not use them
			}

			ast.Inspect(decl, func(n ast.Node) bool {
				if fn.Name.Name == "_initPrometheusMetrics" {
					if assign, ok := n.(*ast.AssignStmt); ok {
						for _, lhs := range assign.Lhs {
							if id, ok := lhs.(*ast.Ident); ok && strings.HasPrefix(id.Name, "prometheus") {
								registered[id.Name] = true
							}
						}

						return false
					}
				}

				if id, ok := n.(*ast.Ident); ok && strings.HasPrefix(id.Name, "prometheus") {
					used[id.Name] = true
				}

				return true
			})
		}
	}

	var unwritten []string

	for name := range registered {
		if !used[name] {
			unwritten = append(unwritten, name)
		}
	}

	slices.Sort(unwritten)

	return unwritten
}

// GAP-BV-036: catchup_ch, catchup, catchup_blocks_fetched_total and fork_blocks_processed_total.
var knownUnwrittenMetrics = []string{
	"prometheusBlockValidationCatchup",
	"prometheusBlockValidationCatchupCh",
	"prometheusCatchupBlocksFetched",
	"prometheusForkBlocksProcessed",
}

// BV-OBSERVABILITY-008: every registered metric is used after registration, but the ones
// GAP-BV-036 lists. A new metric nothing writes fails here, and so does a listed one now written.
func TestRegisteredMetricsAreWritten(t *testing.T) {
	require.Equal(t, knownUnwrittenMetrics, unwrittenMetrics(t))
}
