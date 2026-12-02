#!/bin/bash

set -euo pipefail

# Parse command line arguments
DB_FILTER=""
RETRY_COUNT=${TEST_RETRY_COUNT:-3}
RETRY_DELAY=${TEST_RETRY_DELAY:-2}
SHARD=""
TOTAL=""
LIST_ONLY=false

while [[ $# -gt 0 ]]; do
    case $1 in
        --db)
            DB_FILTER="$2"
            shift 2
            ;;
        --retry)
            RETRY_COUNT="$2"
            shift 2
            ;;
        --retry-delay)
            RETRY_DELAY="$2"
            shift 2
            ;;
        --shard)
            SHARD="$2"; shift 2 ;;
        --total)
            TOTAL="$2"; shift 2 ;;
        --list-only)
            LIST_ONLY=true; shift ;;
        *)
            echo "Unknown option: $1"
            echo "Usage: $0 [--db sqlite|postgres|aerospike] [--retry COUNT] [--retry-delay SECONDS] [--shard N] [--total M] [--list-only]"
            exit 1
            ;;
    esac
done

# --shard and --total are only meaningful together, and shard must be in range.
if { [ -n "$SHARD" ] && [ -z "$TOTAL" ]; } || { [ -n "$TOTAL" ] && [ -z "$SHARD" ]; }; then
    echo "Error: --shard and --total must be used together" >&2
    exit 1
fi
if [ -n "$TOTAL" ]; then
    if ! [ "$TOTAL" -gt 0 ] 2>/dev/null; then
        echo "Error: --total must be a positive integer (got '$TOTAL')" >&2
        exit 1
    fi
    if ! { [ "$SHARD" -ge 0 ] && [ "$SHARD" -lt "$TOTAL" ]; } 2>/dev/null; then
        echo "Error: --shard must be an integer in [0, $TOTAL) (got '$SHARD')" >&2
        exit 1
    fi
fi

# --db (legacy name-substring filter) and --shard must not be combined: the shard
# index spans the full list and --db is applied afterward, which would leave shards
# uneven. They are mutually exclusive.
if [ -n "$DB_FILTER" ] && [ -n "$TOTAL" ]; then
    echo "Error: --db cannot be combined with --shard/--total" >&2
    exit 1
fi

# Common test flags
TEST_FLAGS="-timeout 120 -tags aerospike,native,functional,test_sequentially,test_all,memory,postgres,sqlite -count=1"

# Store the original directory
ORIGINAL_DIR=$(pwd)

# Every test file under test/sequentialtest, sorted so that every runner builds
# the same list and the shards agree on it.
test_files=$(find ./test/sequentialtest -name "*_test.go" -type f -print | LC_ALL=C sort)

if [ -z "$test_files" ]; then
    echo "No test files found under ./test/sequentialtest"
    exit 1
fi

# Build the full ordered spec list by parsing every test file in one awk pass.
# Each element is: test_dir<TAB>test_binary<TAB>testspec
# where testspec is either "Func" (no subtests) or "Func/Subtest".
# A test function's body runs from its "func Test" line to the next one
# (TestMain excluded), and each line in it holding t.Run("name" adds a subtest,
# the last such call on the line winning, commented-out calls included.
declare -a ALL_SPECS=()
while IFS= read -r spec_line; do
    ALL_SPECS+=("$spec_line")
done < <(LC_ALL=C awk '
    function subtest_name(s,    rest, pos, q, name) {
        name = ""
        rest = s
        while ((pos = index(rest, "t.Run(\"")) > 0) {
            rest = substr(rest, pos + 7)
            q = index(rest, "\"")
            if (q > 0) name = substr(rest, 1, q - 1)
        }
        return name
    }
    function flush() {
        if (fn != "" && !has_sub) print dir "\t" bin "\t" fn
        fn = ""
        has_sub = 0
    }
    FNR == 1 {
        flush()
        dir = FILENAME
        sub(/\/[^\/]*$/, "", dir)
        pkg = dir
        sub(/.*\//, "", pkg)
        bin = pkg ".test"
    }
    /^func Test/ && !/^func TestMain/ {
        flush()
        split($2, parts, "(")
        fn = parts[1]
    }
    fn != "" && index($0, "t.Run(") {
        name = subtest_name($0)
        if (name != "") {
            print dir "\t" bin "\t" fn "/" name
            has_sub = 1
        }
    }
    END { flush() }
' $test_files)

# Split the specs into shards by measured time rather than by count, so that the
# shards end together. Each spec's seconds come from DURATIONS_FILE; a spec not
# in it is weighted at the file's median. Specs go longest first, ties by name,
# each to the shard with the least time so far (lowest shard on a tie). The
# order depends only on the spec list and the file, so every runner computes the
# same split and the shards stay disjoint and exhaustive.
DURATIONS_FILE="${SEQUENTIAL_DURATIONS_FILE:-./test/sequentialtest/durations.tsv}"
declare -a SHARD_OF=()
if [ -n "${TOTAL}" ]; then
    while IFS= read -r shard_line; do
        SHARD_OF+=("$shard_line")
    done < <(printf '%s\n' "${ALL_SPECS[@]}" | LC_ALL=C awk -F'\t' -v total="$TOTAL" -v durations="$DURATIONS_FILE" '
        BEGIN {
            while ((getline row < durations) > 0) {
                if (row ~ /^#/) continue
                if (split(row, field, "\t") < 2) continue
                known[field[1]] = field[2] + 0
                vals[nv++] = field[2] + 0
            }
        }
        { spec[n] = $3; n++ }
        END {
            for (i = 1; i < nv; i++) {
                v = vals[i]
                for (j = i - 1; j >= 0 && vals[j] > v; j--) vals[j + 1] = vals[j]
                vals[j + 1] = v
            }
            if (nv == 0) fallback = 1
            else if (nv % 2) fallback = vals[(nv - 1) / 2]
            else fallback = (vals[nv / 2 - 1] + vals[nv / 2]) / 2
            for (i = 0; i < n; i++) {
                w[i] = (spec[i] in known) ? known[spec[i]] : fallback
                order[i] = i
            }
            for (i = 1; i < n; i++) {
                k = order[i]
                for (j = i - 1; j >= 0; j--) {
                    o = order[j]
                    if (w[o] > w[k] || (w[o] == w[k] && spec[o] <= spec[k])) break
                    order[j + 1] = o
                }
                order[j + 1] = k
            }
            for (s = 0; s < total; s++) load[s] = 0
            for (i = 0; i < n; i++) {
                k = order[i]
                best = 0
                for (s = 1; s < total; s++) if (load[s] < load[best]) best = s
                load[best] += w[k]
                shard[k] = best
            }
            for (i = 0; i < n; i++) print shard[i]
        }
    ')
    if [ "${#SHARD_OF[@]}" -ne "${#ALL_SPECS[@]}" ]; then
        echo "Error: shard assignment covered ${#SHARD_OF[@]} of ${#ALL_SPECS[@]} specs" >&2
        exit 1
    fi
fi

# Keep this shard's specs, then apply the optional --db filter.
# The shard split runs over ALL specs regardless of --db, so the disjoint/exhaustive
# property holds for the self-test even when --db is not set.
declare -a RUN_SPECS=()
idx=0
for spec in "${ALL_SPECS[@]}"; do
    testspec="${spec##*$'\t'}"

    # Shard filter: only keep entries assigned to this shard
    if [ -n "${TOTAL}" ]; then
        if [ "${SHARD_OF[$idx]}" -ne "${SHARD:-0}" ]; then
            idx=$((idx+1))
            continue
        fi
    fi

    # DB name-substring filter (case-insensitive, orthogonal to sharding)
    if [ -n "$DB_FILTER" ]; then
        ts_lower=$(echo "$testspec" | tr '[:upper:]' '[:lower:]')
        db_lower=$(echo "$DB_FILTER" | tr '[:upper:]' '[:lower:]')
        if [[ ! "$ts_lower" =~ $db_lower ]]; then
            idx=$((idx+1))
            continue
        fi
    fi

    RUN_SPECS+=("$spec")
    idx=$((idx+1))
done

# --list-only: print specs and exit before any compilation or execution
if [ "$LIST_ONLY" = true ]; then
    for spec in "${RUN_SPECS[@]}"; do
        echo "${spec##*$'\t'}"
    done
    exit 0
fi

# Store start time
start_time=$(date +%s)
echo -e "\nStarting test execution at $(date -u '+%Y-%m-%d %H:%M:%S UTC')"
echo "----------------------------------------------------------"

# Compile every package this run needs in one go command, which builds and links
# them in parallel. Linking a -race test binary takes about 10 s and is never
# cached, so one package at a time cost a shard 40 to 80 s. A shard still skips
# the packages it does not run, and the tags and -race match the e2e build cache.
echo "Compiling test packages..."
test_dirs=$(for spec in "${RUN_SPECS[@]}"; do echo "${spec%%$'\t'*}"; done | LC_ALL=C sort -u)
if [ -n "$test_dirs" ]; then
    echo "Compiling tests in:" $test_dirs
    bin_dir=$(mktemp -d)
    # shellcheck disable=SC2086 # one argument per package directory
    if ! go test -c -tags aerospike,native,memory,postgres,sqlite -race -o "$bin_dir/" $test_dirs; then
        echo "Failed to compile tests in:" $test_dirs
        rm -rf "$bin_dir"
        exit 1
    fi
    for test_dir in $test_dirs; do
        mv "$bin_dir/$(basename "$test_dir").test" "$test_dir/"
    done
    rm -rf "$bin_dir"
fi
echo "----------------------------------------------------------"

# Initialize counters
TOTAL_TESTS=0
PASSED_TESTS=0
FAILED_TESTS=0
SKIPPED_TESTS=0
FLAKY_TESTS=0

# Arrays to store test results for summary
declare -a FAILED_TEST_NAMES
declare -a PASSED_TEST_NAMES
declare -a SKIPPED_TEST_NAMES
declare -a FLAKY_TEST_NAMES

# Function to run a test with retry logic and update counters
run_test() {
    local test_name=$1
    local test_binary=$2
    local attempt=1
    local max_attempts=$RETRY_COUNT

    while [ $attempt -le $max_attempts ]; do
        if [ $attempt -gt 1 ]; then
            echo "  ⏳ Retry attempt $attempt/$max_attempts (after ${RETRY_DELAY}s delay)..."
            sleep $RETRY_DELAY
        fi

        local output
        output=$("./${test_binary}" -test.run "^${test_name}$" -test.timeout 120s -test.count=1 2>&1)
        local result=$?

        # Only show output on first attempt or final failure
        if [ $attempt -eq 1 ] || [ $attempt -eq $max_attempts ]; then
            echo "$output" | sed '$d'
        fi

        if echo "$output" | grep -q "warning: no tests to run"; then
            SKIPPED_TESTS=$((SKIPPED_TESTS + 1))
            SKIPPED_TEST_NAMES+=("$test_name")
            echo "SKIPPED"
            return 0
        elif [ $result -eq 0 ]; then
            if [ $attempt -eq 1 ]; then
                PASSED_TESTS=$((PASSED_TESTS + 1))
                PASSED_TEST_NAMES+=("$test_name")
                echo "✅ PASSED"
            else
                FLAKY_TESTS=$((FLAKY_TESTS + 1))
                FLAKY_TEST_NAMES+=("$test_name (passed on attempt $attempt/$max_attempts)")
                PASSED_TESTS=$((PASSED_TESTS + 1))
                echo "⚠️  FLAKY - PASSED on attempt $attempt/$max_attempts"
            fi
            return 0
        elif [ $attempt -eq $max_attempts ]; then
            # Final failure after all retries
            FAILED_TESTS=$((FAILED_TESTS + 1))
            FAILED_TEST_NAMES+=("$test_name")
            echo "❌ FAILED after $max_attempts attempts"
            return 1
        fi

        attempt=$((attempt + 1))
    done
}

any_test_failed=0

# Seconds each spec took, retries included, printed at the end as TIMING lines
# from which test/sequentialtest/durations.tsv can be refreshed.
declare -a TIMINGS=()

# Run each spec from the pre-built list
for spec in "${RUN_SPECS[@]}"; do
    # Parse the three tab-separated fields
    IFS=$'\t' read -r test_dir test_binary testspec <<< "$spec"

    cd "$test_dir"

    echo -e "\nRunning: $testspec"
    TOTAL_TESTS=$((TOTAL_TESTS + 1))
    spec_start=$SECONDS
    if ! run_test "${testspec}" "${test_binary}"; then
        any_test_failed=1
    fi
    spec_seconds=$((SECONDS - spec_start))
    echo "⏱️  ${spec_seconds}s"
    TIMINGS+=("TIMING"$'\t'"${testspec}"$'\t'"${spec_seconds}")

    echo -e "\n"
    cd "$ORIGINAL_DIR"
done

# Clean up test binaries
find . -name "*.test" -type f -delete

# Print summary
echo -e "\n━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "📊 Test Summary"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "Total Tests:    $TOTAL_TESTS"
echo "✅ Passed:      $PASSED_TESTS"
echo "❌ Failed:      $FAILED_TESTS"
echo "⏭️  Skipped:     $SKIPPED_TESTS"
if [ "$FLAKY_TESTS" -gt 0 ]; then
    echo "⚠️  Flaky:       $FLAKY_TESTS"
fi
echo ""
echo "Retry Configuration:"
echo "  Max Retries:  $RETRY_COUNT"
echo "  Retry Delay:  ${RETRY_DELAY}s"

# Print flaky tests if any
if [ "$FLAKY_TESTS" -gt 0 ]; then
    echo -e "\n━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo "⚠️  FLAKY TESTS DETECTED"
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo "The following tests failed initially but passed on retry:"
    for test in "${FLAKY_TEST_NAMES[@]}"; do
        echo "  - $test"
    done
    echo ""
    echo "⚠️  WARNING: Flaky tests may indicate race conditions or timing issues"
    echo "   that should be investigated and fixed."
fi

# Print failed tests if any
if [ "$FAILED_TESTS" -gt 0 ]; then
    echo -e "\n━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo "❌ FAILED TESTS"
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo "The following tests failed after $RETRY_COUNT attempts:"
    for test in "${FAILED_TEST_NAMES[@]}"; do
        echo "  - $test"
    done
fi

# Per-spec seconds, one tab-separated line each, for refreshing durations.tsv
if [ "${#TIMINGS[@]}" -gt 0 ]; then
    echo ""
    printf '%s\n' "${TIMINGS[@]}"
fi

# Print end time and duration
end_time=$(date +%s)
duration=$((end_time - start_time))
echo -e "\n━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "Test execution completed at $(date -u '+%Y-%m-%d %H:%M:%S UTC')"
echo "Total duration: $((duration / 60)) minutes and $((duration % 60)) seconds"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

if [ "$FAILED_TESTS" -gt 0 ]; then
    echo -e "\n❌ Some tests failed after retries!"
    exit 1
fi

exit $any_test_failed
