package main

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Benchstat output where a custom-unit table (Mtx/s) follows the sec/op table, as for
// BenchmarkBuildSubtreeMeta. Its rows must keep their own unit, not the previous table's.
const benchstatWithCustomUnit = `pkg: github.com/bsv-blockchain/teranode/services/blockassembly
                              │ main.txt │              pr.txt               │
                              │  sec/op  │  sec/op   vs base                 │
BuildSubtreeMeta/serialized-4   5.026m ± 1%   6.080m ± 1%  +20.97% (p=0.002 n=6)
geomean                         5.026m        6.080m       +20.97%

                              │ main.txt │              pr.txt               │
                              │  Mtx/s   │  Mtx/s    vs base                 │
BuildSubtreeMeta/serialized-4   13.04 ± 1%    10.78 ± 1%  -17.33% (p=0.002 n=6)
geomean                         13.04         10.78       -17.33%

                              │ main.txt │              pr.txt               │
                              │   B/op   │   B/op    vs base                 │
BuildSubtreeMeta/serialized-4   2.758Mi ± 0%  2.758Mi ± 0%       ~ (p=1.000 n=6)
`

func TestParseBenchstatCustomUnitTable(t *testing.T) {
	comparisons := parseBenchstat(benchstatWithCustomUnit, 10.0, 0.05)
	require.Len(t, comparisons, 3)

	byMetric := map[string]comparison{}
	for _, c := range comparisons {
		byMetric[c.Metric] = c
	}

	require.Contains(t, byMetric, secOpUnit)
	require.True(t, byMetric[secOpUnit].Degraded)
	require.Contains(t, byMetric, "Mtx/s")
	require.False(t, byMetric["Mtx/s"].Improved)
	require.Contains(t, byMetric, "B/op")

	report := generateReport(comparisons, 10.0, 0.05, "main", "", "PR", "")
	require.Contains(t, report, "- **Regressions:** 1\n")
	require.Contains(t, report, "- **Improvements:** 0\n")
	require.Contains(t, report, "- **Unchanged:** 0\n")
	require.False(t, strings.Contains(report, "13.04"), "a Mtx/s value must not appear among the sec/op rows")
}
