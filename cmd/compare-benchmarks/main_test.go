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

// The bench job re-measures flagged rows with these patterns, so each level must be quoted
// and anchored, and unflagged rows and non-sec/op tables must not be listed.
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
	require.Equal(t, "Latency/latency=0s-4\t^BenchmarkLatency$/^latency=0s$\tregressed\n"+
		"Pool/size=1.5Mi/workers_8-4\t^BenchmarkPool$/^size=1\\.5Mi$/^workers_8$\timproved\n", rows)
	require.Equal(t, map[string]string{"Latency/latency=0s-4": regressed, "Pool/size=1.5Mi/workers_8-4": improved}, parseFlaggedRows(rows))
}

// A second measurement must flag a row in the first one's direction, or the row is not
// flagged; a row the first measurement did not flag keeps its flag.
func TestKeepAgreeingFlags(t *testing.T) {
	tests := []struct {
		name               string
		first              map[string]string
		degraded, improved bool
		wantDeg, wantImp   bool
	}{
		{"regressed twice", map[string]string{"A-4": regressed}, true, false, true, false},
		{"improved then regressed", map[string]string{"A-4": improved}, true, false, false, false},
		{"regressed then improved", map[string]string{"A-4": regressed}, false, true, false, false},
		{"improved twice", map[string]string{"A-4": improved}, false, true, false, true},
		{"not flagged first", map[string]string{}, true, false, true, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := keepAgreeingFlags([]comparison{{Name: "A-4", Metric: secOpUnit, Degraded: tt.degraded, Improved: tt.improved}}, tt.first)
			require.Equal(t, tt.wantDeg, got[0].Degraded)
			require.Equal(t, tt.wantImp, got[0].Improved)
		})
	}
}

// The second measurement replaces only the flagged row: a row nested below it, which its
// pattern also ran, keeps its first samples and gains none.
func TestReplaceRowLines(t *testing.T) {
	const first = "pkg: p\n" +
		"BenchmarkA/x-4 \t 10 \t 100 ns/op\n" +
		"BenchmarkA/x/nested-4 \t 10 \t 300 ns/op\n" +
		"BenchmarkB-4 \t 10 \t 200 ns/op\n" +
		"BenchmarkA/x-4 \t 10 \t 101 ns/op\n"
	const again = "pkg: p\n" +
		"BenchmarkA/x-4 \t 10 \t 150 ns/op\n" +
		"BenchmarkA/x/nested-4 \t 10 \t 350 ns/op\n" +
		"PASS\n"

	got, err := replaceRowLines(first, again, "A/x-4")
	require.NoError(t, err)
	require.Equal(t, "pkg: p\n"+
		"BenchmarkA/x/nested-4 \t 10 \t 300 ns/op\n"+
		"BenchmarkB-4 \t 10 \t 200 ns/op\n"+
		"pkg: p\n"+
		"BenchmarkA/x-4 \t 10 \t 150 ns/op\n"+
		"PASS\n", got)

	_, err = replaceRowLines(first, "pkg: p\nPASS\n", "A/x-4")
	require.Error(t, err)
}
