#!/usr/bin/env bash
# Verifies that relative and absolute results paths both run tests and retain artifacts.
set -euo pipefail
SCRIPT="$(cd "$(dirname "$0")" && pwd)/run_legacy_sync.sh"
REAL_GO="$(go env GOROOT)/bin/go"
export REAL_GO
work="$(mktemp -d "${TMPDIR:-/tmp}/legacy-sync-selftest.XXXXXX")"
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/bin" "$work/repo/test/e2e/daemon/ready"

cat > "$work/fixture_test.go" <<'EOF'
package fixture

import "testing"

func TestLegacySyncFixture(t *testing.T) {}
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

for results in "relative results" "$work/absolute results"; do
    (
        cd "$work/repo"
        PATH="$work/bin:$PATH" TEST_RESULTS_DIR="$results" bash "$SCRIPT" '^TestLegacySyncFixture$' 1
    )
    case "$results" in
        /*) output="$results" ;;
        *) output="$work/repo/$results" ;;
    esac
    test -s "$output/legacy-sync-group-0.txt"
    for json in legacy-sync-group-0.json legacy-sync.json; do
        grep -q '"Action":"pass".*"Test":"TestLegacySyncFixture"' "$output/$json"
    done
done
echo "PASS: relative and absolute results paths retain executed-test artifacts"
