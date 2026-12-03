package main

import (
	"bufio"
	"flag"
	"fmt"
	"log"
	"math"
	"os"
	"os/exec"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
)

const (
	secOpUnit   = "sec/op"
	vsBaseLabel = "vs base"
)

type comparison struct {
	Name          string
	BaselineValue string
	CurrentValue  string
	PercentChange float64
	PValue        float64
	HasPValue     bool
	Degraded      bool
	Improved      bool
	Metric        string // "sec/op", "B/op", "allocs/op"
}

func main() {
	var (
		baselineFile = flag.String("baseline", "", "Baseline benchmark output file (required)")
		currentFile  = flag.String("current", "", "Current benchmark output file (required)")
		outputFile   = flag.String("output", "benchmark-report.md", "Output markdown file")
		threshold    = flag.Float64("threshold", 10.0, "Degradation threshold percentage (only used when p-value unavailable)")
		alpha        = flag.Float64("alpha", 0.05, "P-value significance level (default 0.05)")
		baselineSHA  = flag.String("baseline-sha", "", "Baseline commit SHA")
		currentSHA   = flag.String("current-sha", "", "Current commit SHA")
		baselineRef  = flag.String("baseline-ref", "main", "Baseline branch/ref name")
		currentRef   = flag.String("current-ref", "PR", "Current branch/ref name")
		flaggedFile  = flag.String("flagged", "", "If set, write each flagged sec/op row to this file, one a line: its name, a -test.bench pattern that selects it and any rows nested below it, and regressed or improved, tab-separated")
		firstFlags   = flag.String("first-flags", "", "A file -flagged wrote from a first measurement; a row listed there keeps a flag only in the direction it lists")
		replaceRow   = flag.String("replace-row", "", "Replace this row's samples in -baseline and -current with those in -baseline-again and -current-again, then exit")
		baseAgain    = flag.String("baseline-again", "", "Second measurement of the -replace-row row on the baseline side")
		currAgain    = flag.String("current-again", "", "Second measurement of the -replace-row row on the current side")
	)

	flag.Parse()

	if *replaceRow != "" {
		if err := replaceRowFiles(*replaceRow, [][2]string{{*baselineFile, *baseAgain}, {*currentFile, *currAgain}}); err != nil {
			log.Fatalf("Failed to replace %s: %v", *replaceRow, err)
		}

		return
	}

	if *baselineFile == "" || *currentFile == "" {
		fmt.Println("Usage: compare-benchmarks -baseline <file> -current <file> [-output <file>]")
		os.Exit(1)
	}

	// Run benchstat
	benchstatOut, err := runBenchstat(*baselineFile, *currentFile)
	if err != nil {
		log.Fatalf("Failed to run benchstat: %v", err)
	}

	// Parse benchstat output
	comparisons := parseBenchstat(benchstatOut, *threshold, *alpha)

	fmt.Printf("Parsed %d comparisons from benchstat\n", len(comparisons))

	if *firstFlags != "" {
		data, err := os.ReadFile(*firstFlags)
		if err != nil {
			log.Fatalf("Failed to read first flags: %v", err)
		}

		comparisons = keepAgreeingFlags(comparisons, parseFlaggedRows(string(data)))
	}

	if *flaggedFile != "" {
		if err := os.WriteFile(*flaggedFile, []byte(flaggedRows(comparisons)), 0o600); err != nil {
			log.Fatalf("Failed to write flagged rows: %v", err)
		}
	}

	// Generate report
	report := generateReport(comparisons, *threshold, *alpha, *baselineRef, *baselineSHA, *currentRef, *currentSHA)

	if err := os.WriteFile(*outputFile, []byte(report), 0o600); err != nil {
		log.Fatalf("Failed to write report: %v", err)
	}

	fmt.Printf("Report written to: %s\n", *outputFile)
	fmt.Println("\n=== Summary ===")

	hasRegressions := false
	for _, c := range comparisons {
		if c.Degraded {
			hasRegressions = true
			fmt.Printf("  REGRESSION: %s %s -> %s (%+.1f%%", c.Name, c.BaselineValue, c.CurrentValue, c.PercentChange)
			if c.HasPValue {
				fmt.Printf(", p=%.3f", c.PValue)
			}
			fmt.Println(")")
		}
	}

	if !hasRegressions {
		fmt.Println("  No statistically significant regressions detected")
	}

	if hasRegressions {
		os.Exit(1)
	}
}

func runBenchstat(baselineFile, currentFile string) (string, error) {
	cmd := exec.Command("benchstat", baselineFile, currentFile)
	out, err := cmd.CombinedOutput()
	if err != nil {
		// benchstat exits non-zero sometimes but still produces output
		if len(out) > 0 {
			return string(out), nil
		}
		e := errors.NewUnknownError("benchstat failed: %s", string(out))
		e.SetWrappedErr(err)
		return "", e
	}
	return string(out), nil
}

// parseBenchstat parses benchstat output format:
//
//	                          │  baseline   │               current               │
//	                          │   sec/op    │   sec/op     vs base                │
//	ErrorAs/shallow_chain-4     2.159n ± 0%   2.130n ± 1%  -1.34% (p=0.043 n=3)
//	ErrorAs/deep_chain-4        2.115n ± 0%   2.200n ± 2%       ~ (p=0.200 n=3)
func parseBenchstat(output string, threshold, alpha float64) []comparison {
	var comparisons []comparison

	// Match p-value patterns in benchstat output
	changeWithPRe := regexp.MustCompile(`([+-]?\d+\.?\d*)%\s+\(p=(\d+\.?\d*)\s+n=\d+\)`)
	noChangeRe := regexp.MustCompile(`~\s+\(p=(\d+\.?\d*)\s+n=\d+\)`)

	scanner := bufio.NewScanner(strings.NewReader(output))
	currentMetric := secOpUnit

	for scanner.Scan() {
		line := scanner.Text()

		// Each table's unit header (sec/op, B/op, allocs/op or a custom unit such as Mtx/s)
		// names the metric of the rows below it, so a custom-unit table is never read as
		// the table before it.
		if strings.Contains(line, vsBaseLabel) {
			currentMetric = headerMetric(line)
			continue
		}

		// Skip lines without p-value (headers, footnotes, blank lines)
		if !strings.Contains(line, "(p=") {
			continue
		}

		// Extract benchmark name (first non-whitespace token)
		fields := strings.Fields(line)
		if len(fields) < 4 {
			continue
		}
		name := fields[0]

		// Skip footnote-only lines or header lines
		if strings.HasPrefix(name, "│") || strings.HasPrefix(name, "¹") || strings.HasPrefix(name, "²") {
			continue
		}

		// Find the two values with ± (baseline and current)
		var baseVal, currVal string
		valCount := 0
		for i, f := range fields[1:] {
			if i+2 < len(fields) && fields[i+2] == "±" {
				if valCount == 0 {
					baseVal = f
				} else if valCount == 1 {
					currVal = f
				}
				valCount++
			}
			_ = f
		}

		// Simpler approach: find values by looking for unit suffixes (n, µ, m, Ki, Mi)
		// Values in benchstat look like: 67.49n, 164.0, 3.000
		if baseVal == "" || currVal == "" {
			// Find all tokens that look like values (contain digits and optional unit suffix)
			valueRe := regexp.MustCompile(`^\d+\.?\d*[nµmkKMGTP]?[i]?$`)
			var values []string
			for _, f := range fields[1:] {
				if valueRe.MatchString(f) {
					values = append(values, f)
				}
			}
			if len(values) >= 2 {
				baseVal = values[0]
				currVal = values[1]
			}
		}

		if baseVal == "" || currVal == "" {
			continue
		}

		comp := comparison{
			Name:          name,
			BaselineValue: baseVal,
			CurrentValue:  currVal,
			Metric:        currentMetric,
		}

		// Parse change from the line
		if m := changeWithPRe.FindStringSubmatch(line); m != nil {
			comp.PercentChange, _ = strconv.ParseFloat(m[1], 64)
			comp.PValue, _ = strconv.ParseFloat(m[2], 64)
			comp.HasPValue = true

			if currentMetric == secOpUnit {
				comp.Degraded = comp.PValue < alpha && comp.PercentChange > threshold
				comp.Improved = comp.PValue < alpha && comp.PercentChange < -threshold
			}
		} else if m := noChangeRe.FindStringSubmatch(line); m != nil {
			comp.PValue, _ = strconv.ParseFloat(m[1], 64)
			comp.HasPValue = true
			comp.PercentChange = 0
		} else {
			// Fallback: look for percentage without p-value
			pctRe := regexp.MustCompile(`([+-]?\d+\.?\d*)%`)
			if m := pctRe.FindStringSubmatch(line); m != nil {
				comp.PercentChange, _ = strconv.ParseFloat(m[1], 64)
				if currentMetric == secOpUnit {
					comp.Degraded = math.Abs(comp.PercentChange) > threshold && comp.PercentChange > 0
					comp.Improved = math.Abs(comp.PercentChange) > threshold && comp.PercentChange < 0
				}
			}
		}

		comparisons = append(comparisons, comp)
	}

	sortComparisons(comparisons)

	return comparisons
}

// sortComparisons puts regressions first (worst first), then improvements, then unchanged.
func sortComparisons(comparisons []comparison) {
	sort.Slice(comparisons, func(i, j int) bool {
		if comparisons[i].Degraded != comparisons[j].Degraded {
			return comparisons[i].Degraded
		}
		if comparisons[i].Improved != comparisons[j].Improved {
			return comparisons[i].Improved
		}
		return comparisons[i].PercentChange > comparisons[j].PercentChange
	})
}

func generateReport(comparisons []comparison, threshold, alpha float64, baselineRef, baselineSHA, currentRef, currentSHA string) string {
	var sb strings.Builder

	sb.WriteString("## Benchmark Comparison Report\n\n")

	if baselineSHA != "" {
		shortSHA := baselineSHA
		if len(shortSHA) > 8 {
			shortSHA = shortSHA[:8]
		}
		sb.WriteString(fmt.Sprintf("**Baseline:** `%s` (%s)\n\n", baselineRef, shortSHA))
	}
	if currentSHA != "" {
		shortSHA := currentSHA
		if len(shortSHA) > 8 {
			shortSHA = shortSHA[:8]
		}
		sb.WriteString(fmt.Sprintf("**Current:** `%s` (%s)\n\n", currentRef, shortSHA))
	}

	// Filter to sec/op only for summary
	var secComps []comparison
	for _, c := range comparisons {
		if c.Metric == secOpUnit {
			secComps = append(secComps, c)
		}
	}

	regressions, improvements, unchanged := 0, 0, 0
	for _, c := range secComps {
		if c.Degraded {
			regressions++
		} else if c.Improved {
			improvements++
		} else {
			unchanged++
		}
	}

	sb.WriteString("### Summary\n\n")
	sb.WriteString(fmt.Sprintf("- **Regressions:** %d\n", regressions))
	sb.WriteString(fmt.Sprintf("- **Improvements:** %d\n", improvements))
	sb.WriteString(fmt.Sprintf("- **Unchanged:** %d\n", unchanged))
	sb.WriteString(fmt.Sprintf("- **Significance level:** p < %.2f\n\n", alpha))

	if regressions > 0 {
		sb.WriteString("### Regressions\n\n")
		sb.WriteString("| Benchmark | Baseline | Current | Change | p-value | Status |\n")
		sb.WriteString("|-----------|----------|---------|--------|---------|--------|\n")
		for _, c := range secComps {
			if !c.Degraded {
				continue
			}
			pStr := "n/a"
			if c.HasPValue {
				pStr = fmt.Sprintf("%.3f", c.PValue)
			}
			sb.WriteString(fmt.Sprintf("| %s | %s | %s | %+.1f%% | %s | REGRESSED |\n",
				formatName(c.Name), c.BaselineValue, c.CurrentValue, c.PercentChange, pStr))
		}
		sb.WriteString("\n")
	}

	if improvements > 0 {
		sb.WriteString("### Improvements\n\n")
		sb.WriteString("| Benchmark | Baseline | Current | Change | p-value |\n")
		sb.WriteString("|-----------|----------|---------|--------|--------|\n")
		for _, c := range secComps {
			if !c.Improved {
				continue
			}
			pStr := "n/a"
			if c.HasPValue {
				pStr = fmt.Sprintf("%.3f", c.PValue)
			}
			sb.WriteString(fmt.Sprintf("| %s | %s | %s | %+.1f%% | %s |\n",
				formatName(c.Name), c.BaselineValue, c.CurrentValue, c.PercentChange, pStr))
		}
		sb.WriteString("\n")
	}

	// All results (sec/op only, collapsed)
	sb.WriteString("<details>\n<summary>All benchmark results (sec/op)</summary>\n\n")
	sb.WriteString("| Benchmark | Baseline | Current | Change | p-value |\n")
	sb.WriteString("|-----------|----------|---------|--------|--------|\n")
	for _, c := range secComps {
		pStr := "n/a"
		if c.HasPValue {
			pStr = fmt.Sprintf("%.3f", c.PValue)
		}
		changeStr := "~"
		if c.PercentChange != 0 {
			changeStr = fmt.Sprintf("%+.1f%%", c.PercentChange)
		}
		sb.WriteString(fmt.Sprintf("| %s | %s | %s | %s | %s |\n",
			formatName(c.Name), c.BaselineValue, c.CurrentValue, changeStr, pStr))
	}
	sb.WriteString("\n</details>\n\n")

	sb.WriteString("---\n")
	sb.WriteString(fmt.Sprintf("*Threshold: >%.0f%% with p < %.2f | Generated: %s*\n",
		threshold, alpha, time.Now().UTC().Format("2006-01-02 15:04 UTC")))

	return sb.String()
}

// headerMetric returns the unit a benchstat table header names, such as
// "│  sec/op  │  sec/op  vs base  │".
func headerMetric(line string) string {
	fields := strings.Fields(strings.ReplaceAll(line, "│", " "))
	if len(fields) == 0 {
		return ""
	}

	return fields[0]
}

// procsSuffixRe matches the -GOMAXPROCS suffix go test adds to every benchmark name.
var procsSuffixRe = regexp.MustCompile(`-\d+$`)

const (
	regressed = "regressed"
	improved  = "improved"
)

// flaggedRows lists the sec/op rows the report flags, one a line: the name as benchstat
// prints it, the row's benchPattern, and regressed or improved, tab-separated.
func flaggedRows(comparisons []comparison) string {
	var sb strings.Builder

	for _, c := range comparisons {
		switch {
		case c.Metric != secOpUnit:
		case c.Degraded:
			sb.WriteString(c.Name + "\t" + benchPattern(c.Name) + "\t" + regressed + "\n")
		case c.Improved:
			sb.WriteString(c.Name + "\t" + benchPattern(c.Name) + "\t" + improved + "\n")
		}
	}

	return sb.String()
}

// parseFlaggedRows reads flaggedRows output into a map from row name to direction.
func parseFlaggedRows(text string) map[string]string {
	directions := map[string]string{}

	for _, line := range strings.Split(text, "\n") {
		if fields := strings.Split(line, "\t"); len(fields) == 3 {
			directions[fields[0]] = fields[2]
		}
	}

	return directions
}

// keepAgreeingFlags clears the flag of a row the first measurement flagged the other
// way, so a row is flagged only when both measurements flag it in the same direction.
func keepAgreeingFlags(comparisons []comparison, first map[string]string) []comparison {
	for i := range comparisons {
		c := &comparisons[i]

		direction, listed := first[c.Name]
		if !listed || c.Metric != secOpUnit {
			continue
		}

		c.Degraded = c.Degraded && direction == regressed
		c.Improved = c.Improved && direction == improved
	}

	sortComparisons(comparisons)

	return comparisons
}

// replaceRowFiles replaces row's samples in each pair's first file with those in its
// second, and writes nothing unless every second file has the row.
func replaceRowFiles(row string, pairs [][2]string) error {
	replaced := make([]string, len(pairs))

	for i, pair := range pairs {
		first, err := os.ReadFile(pair[0])
		if err != nil {
			return err
		}

		again, err := os.ReadFile(pair[1])
		if err != nil {
			return err
		}

		if replaced[i], err = replaceRowLines(string(first), string(again), row); err != nil {
			return err
		}
	}

	for i, pair := range pairs {
		if err := os.WriteFile(pair[0], []byte(replaced[i]), 0o600); err != nil {
			return err
		}
	}

	return nil
}

// replaceRowLines drops row's result lines from first and appends again's other lines
// except results of other rows: a -test.bench pattern also runs rows nested below the
// named one, and their extra samples must not reach benchstat.
func replaceRowLines(first, again, row string) (string, error) {
	name := "Benchmark" + row
	isRow := func(line string) bool {
		fields := strings.Fields(line)
		return len(fields) > 0 && fields[0] == name
	}

	var sb strings.Builder

	for _, line := range strings.SplitAfter(first, "\n") {
		if !isRow(line) {
			sb.WriteString(line)
		}
	}

	if sb.Len() > 0 && !strings.HasSuffix(sb.String(), "\n") {
		sb.WriteString("\n")
	}

	found := false

	for _, line := range strings.SplitAfter(again, "\n") {
		switch {
		case isRow(line):
			found = true
		case strings.HasPrefix(line, "Benchmark"):
			continue
		}

		sb.WriteString(line)
	}

	if !found {
		return "", errors.NewProcessingError("the second measurement has no %s line", name)
	}

	return sb.String(), nil
}

// benchPattern turns a benchstat row name such as "Foo/size=1.5-4" into the -test.bench
// pattern "^BenchmarkFoo$/^size=1\.5$". go test matches each level of a name on its own,
// so each level is quoted and anchored by itself. Levels below the last are not constrained,
// so the pattern also runs any rows nested below the named one.
func benchPattern(name string) string {
	levels := strings.Split(procsSuffixRe.ReplaceAllString(name, ""), "/")
	levels[0] = "Benchmark" + levels[0]

	for i, level := range levels {
		levels[i] = "^" + regexp.QuoteMeta(level) + "$"
	}

	return strings.Join(levels, "/")
}

func formatName(name string) string {
	name = strings.TrimPrefix(name, "Benchmark")
	if len(name) > 60 {
		return name[:57] + "..."
	}
	return name
}
