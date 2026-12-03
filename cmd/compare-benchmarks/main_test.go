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

// The bench job re-measures each flagged row alone, so each pattern must select its own
// row and no other, and unflagged rows and non-sec/op tables must not be listed.
func TestFlaggedRows(t *testing.T) {
	const out = `pkg: github.com/bsv-blockchain/teranode/services/blockvalidation
                              │ main.txt │              pr.txt               │
                              │  sec/op  │  sec/op   vs base                 │
Latency/latency=0s-4            180.0m ± 3%   207.2m ± 9%  +15.10% (p=0.015 n=6)
Latency/latency=20ms-4          1.010 ± 1%    1.020 ± 1%        ~ (p=0.310 n=6)
Pool/size=1.5Mi/workers_8-4     10.00µ ± 1%   8.000µ ± 1%  -20.00% (p=0.002 n=6)
Small-4                         2.000n ± 1%   2.100n ± 1%   +5.00% (p=0.002 n=6)

                              │ main.txt │              pr.txt               │
                              │   B/op   │   B/op    vs base                 │
Latency/latency=0s-4            1.000Mi ± 0%  2.000Mi ± 0%  +100.00% (p=0.002 n=6)
`
	rows := flaggedRows(parseBenchstat(out, 10.0, 0.05))
	require.Equal(t, "Latency/latency=0s-4\t^BenchmarkLatency$/^latency=0s$\n"+
		"Pool/size=1.5Mi/workers_8-4\t^BenchmarkPool$/^size=1\\.5Mi$/^workers_8$\n", rows)
}
