#!/usr/bin/env bash
# Usage: run_legacy_sync.sh <run_regex> [groups]
#
# Runs the e2e tests in test/e2e/daemon/ready that match <run_regex> as [groups]
# processes side by side (default 4), from one -race test binary compiled once.
#
# Inside a process the tests still run one at a time. Groups are processes, not
# t.Parallel, because a test daemon's in-memory Kafka broker is process-wide: two
# daemons in one process would share its topics. The SV nodes and teranode legacy
# listeners these tests start use ports picked free at start instead of fixed ones.
# Another process can still take a port between the pick and the bind: the SV node
# then retries on new ports, teranode's legacy listener does not.
set -euo pipefail

if [ $# -lt 1 ]; then
    echo "Usage: $0 <run_regex> [groups]" >&2
    exit 1
fi

RUN_REGEX="$1"
NUM_GROUPS="${2:-4}"
PKG_DIR="test/e2e/daemon/ready"
PKG="github.com/bsv-blockchain/teranode/${PKG_DIR}"
OUT_DIR="${TEST_RESULTS_DIR:-/tmp/teranode-test-results}"

if ! [ "$NUM_GROUPS" -gt 0 ] 2>/dev/null; then
    echo "Error: [groups] must be a positive integer (got '$NUM_GROUPS')" >&2
    exit 1
fi

mkdir -p "$OUT_DIR"
OUT_DIR="$(cd "$OUT_DIR" && pwd)"
# Remove what an earlier run left in a reused results directory: its merged results
# and any group files beyond this run's groups.
rm -f "$OUT_DIR/legacy-sync.json" "$OUT_DIR"/legacy-sync-group-*.json "$OUT_DIR"/legacy-sync-group-*.txt
BIN_DIR="$(mktemp -d)"
trap 'rm -rf "$BIN_DIR"' EXIT
BIN="$BIN_DIR/ready.test"

cd "$PKG_DIR"
go test -c -race -o "$BIN" .

# List explicitly (not in a process substitution, which would hide a failure) so a
# listing error stops the run instead of yielding no tests and a green job.
if ! listing=$("$BIN" -test.list "$RUN_REGEX"); then
    echo "Error: listing tests matching '$RUN_REGEX' failed:" >&2
    printf '%s\n' "$listing" >&2
    exit 1
fi

tests=()
while IFS= read -r name; do
    tests+=("$name")
done < <(printf '%s\n' "$listing" | grep '^Test' | sort)

if [ ${#tests[@]} -eq 0 ]; then
    echo "Error: no tests match '$RUN_REGEX'" >&2
    exit 1
fi

# Deal the tests round-robin, so tests that share a name prefix (and usually a cost)
# spread across the groups.
groups=()
for i in "${!tests[@]}"; do
    g=$((i % NUM_GROUPS))
    groups[g]="${groups[g]:+${groups[g]}|}${tests[i]}"
done

echo "Running ${#tests[@]} tests in ${#groups[@]} parallel groups"

pids=()
for g in "${!groups[@]}"; do
    echo "group $g: ${groups[g]}"
    gotestsum --format pkgname --jsonfile "$OUT_DIR/legacy-sync-group-$g.json" \
        --raw-command -- go tool test2json -t -p "$PKG" "$BIN" \
        -test.v=test2json -test.count=1 -test.timeout=15m -test.run "^(${groups[g]})\$" \
        > "$OUT_DIR/legacy-sync-group-$g.txt" 2>&1 &
    pids[g]=$!
done

status=0
for g in "${!pids[@]}"; do
    if ! wait "${pids[g]}"; then
        status=1
    fi
done

for g in "${!groups[@]}"; do
    echo
    echo "=== group $g"
    cat "$OUT_DIR/legacy-sync-group-$g.txt"
done

for g in "${!groups[@]}"; do
    cat "$OUT_DIR/legacy-sync-group-$g.json"
done > "$OUT_DIR/legacy-sync.json"

echo
echo "=== per-test durations, slowest first"
# --threshold 0s prints nothing in gotestsum v1.13; 1ms lists each test that took 1ms or more.
gotestsum tool slowest --jsonfile "$OUT_DIR/legacy-sync.json" --threshold 1ms || true

exit "$status"
