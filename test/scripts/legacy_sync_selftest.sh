#!/usr/bin/env bash
# Checks run_legacy_sync.sh on a stub test binary: every selected test runs once across
# the groups, a failing test fails the runner, a regex matching nothing fails it, and
# relative and absolute results paths both keep the artifacts, and the duration table
# names a test that took 20ms.
set -euo pipefail
SCRIPT="$(cd "$(dirname "$0")" && pwd)/run_legacy_sync.sh"
REAL_GO="$(go env GOROOT)/bin/go"
export REAL_GO
work="$(mktemp -d "${TMPDIR:-/tmp}/legacy-sync-selftest.XXXXXX")"
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/bin" "$work/repo/test/e2e/daemon/ready"

cat > "$work/fixture_test.go" <<'EOF'
package fixture

import (
	"testing"
	"time"
)

// Sleeps so it shows in the runner's duration table, which leaves out tests under 1ms.
func TestLegacySyncFixtureA(t *testing.T) { time.Sleep(20 * time.Millisecond) }

func TestLegacySyncFixtureB(t *testing.T) {}

func TestLegacySyncFixtureC(t *testing.T) {}

func TestLegacySyncFixtureFail(t *testing.T) { t.Fatal("fails on purpose") }
EOF
"$REAL_GO" test -timeout 1m -c -o "$work/ready.test" "$work/fixture_test.go"
FIXTURE_BIN="$work/ready.test"
export FIXTURE_BIN

# Replace only the expensive daemon compilation; gotestsum and test2json stay real.
cat > "$work/bin/go" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
if [ "$*" = "test -c -race -o ${5:-} ." ]; then
    cp "$FIXTURE_BIN" "$5"
else
    exec "$REAL_GO" "$@"
fi
EOF
chmod +x "$work/bin/go"

# run_runner <results dir> <regex> <groups>: runs the runner from the stub repo, prints its exit code.
run_runner() {
    local rc=0
    (
        cd "$work/repo"
        PATH="$work/bin:$PATH" TEST_RESULTS_DIR="$1" bash "$SCRIPT" "$2" "$3"
    ) > "$work/runner.log" 2>&1 || rc=$?
    echo "$rc"
}

fail() {
    echo "FAIL: $*" >&2
    cat "$work/runner.log" >&2
    exit 1
}

for results in "relative results" "$work/absolute results"; do
    rc=$(run_runner "$results" '^TestLegacySyncFixture[ABC]$' 2)
    [ "$rc" = 0 ] || fail "passing tests in 2 groups exited $rc"
    case "$results" in
        /*) output="$results" ;;
        *) output="$work/repo/$results" ;;
    esac
    test -s "$output/legacy-sync-group-0.txt" || fail "no group 0 log in $output"
    test -s "$output/legacy-sync-group-1.txt" || fail "no group 1 log in $output"
    sed -n '/per-test durations/,$p' "$work/runner.log" | grep -q 'TestLegacySyncFixtureA' ||
        fail "the duration table does not name TestLegacySyncFixtureA"
    for name in A B C; do
        passes=$(grep -c "\"Action\":\"pass\".*\"Test\":\"TestLegacySyncFixture$name\"" "$output/legacy-sync.json" || true)
        [ "$passes" = 1 ] || fail "TestLegacySyncFixture$name passed $passes times in $output/legacy-sync.json, want 1"
    done
done

rc=$(run_runner "$work/failing" '^TestLegacySyncFixture(A|Fail)$' 2)
[ "$rc" != 0 ] || fail "a failing test in one of 2 groups exited 0"
grep -q '"Action":"fail".*"Test":"TestLegacySyncFixtureFail"' "$work/failing/legacy-sync.json" ||
    fail "the failing test is missing from the merged results"

rc=$(run_runner "$work/empty" '^NoSuchTest$' 2)
[ "$rc" != 0 ] || fail "a regex matching no tests exited 0"
[ ! -e "$work/empty/legacy-sync.json" ] || fail "a regex matching no tests left merged results"

echo "PASS: run_legacy_sync.sh runs each selected test once, fails on a failing or empty selection, and keeps artifacts on relative and absolute paths, and prints durations"
