#!/bin/bash
# Verifies --shard/--total produce an exhaustive, disjoint partition of the full test list,
# that the checked-in durations balance it, and that the split still works without them.
set -euo pipefail
cd "$(dirname "$0")/../.."
TOTAL=${1:-4}  # partition count to check; defaults to 4, need not match the CI matrix
SCRIPT=test/scripts/run_tests_sequentially.sh
DURATIONS=test/sequentialtest/durations.tsv

check_partition() {
  local label=$1
  local acc
  acc=$(for i in $(seq 0 $((TOTAL-1))); do "$SCRIPT" --shard "$i" --total "$TOTAL" --list-only; done | sort)
  if [ "$full" != "$acc" ]; then
    echo "FAIL ($label): union of shards != full list (or a test appears in >1 shard)"
    echo "--- only in full ---"; comm -23 <(echo "$full") <(echo "$acc")
    echo "--- duplicated/extra in shards ---"; echo "$acc" | uniq -d
    exit 1
  fi
}

full=$("$SCRIPT" --list-only | sort)

# The runner's parser must find every test function. A plain grep of the files,
# independent of that parser, names the functions; the list must name the same.
funcs=$(find ./test/sequentialtest -name '*_test.go' -exec grep -h '^func Test' {} + |
  grep -v '^func TestMain' | sed 's/^func \(Test[A-Za-z0-9_]*\).*/\1/' | LC_ALL=C sort -u)
listed=$(echo "$full" | sed 's|/.*||' | LC_ALL=C sort -u)
if [ "$funcs" != "$listed" ]; then
  echo "FAIL: the test functions in the files and in the spec list differ"
  diff <(echo "$funcs") <(echo "$listed") || true
  exit 1
fi
check_partition "durations.tsv"
SEQUENTIAL_DURATIONS_FILE=/nonexistent check_partition "no durations file"

# Balance: with longest-first, least-loaded assignment, the heaviest and lightest
# shards differ by at most the heaviest single spec.
loads=$(for i in $(seq 0 $((TOTAL-1))); do
  "$SCRIPT" --shard "$i" --total "$TOTAL" --list-only | awk -F'\t' -v durations="$DURATIONS" '
    BEGIN {
      while ((getline row < durations) > 0) {
        if (row ~ /^#/ || split(row, f, "\t") < 2) continue
        w[f[1]] = f[2] + 0; v[n++] = f[2] + 0
        if (f[2] + 0 > max) max = f[2] + 0
      }
      for (i = 1; i < n; i++) { x = v[i]; for (j = i - 1; j >= 0 && v[j] > x; j--) v[j + 1] = v[j]; v[j + 1] = x }
      median = (v[int((n - 1) / 2)] + v[int(n / 2)]) / 2
    }
    { load += ($0 in w) ? w[$0] : median }
    END { print load + 0, max + 0 }'
done)
if ! spread=$(echo "$loads" | awk '
    { if (NR == 1 || $1 > hi) hi = $1; if (NR == 1 || $1 < lo) lo = $1; max = $2 }
    END { print hi - lo, max; exit (hi - lo > max) }'); then
  echo "FAIL: shard loads differ by ${spread% *} s, more than the heaviest spec (${spread#* } s)"
  echo "$loads"
  exit 1
fi

# Known answer at two shards. The fixture lists four specs: a heavy one, and three at
# 4, 2 and 1 s, so the median of its rows is 3 s (upper middle 4, lower 2). Every other
# spec is missing from it, so weighs 3. The heavy spec equals the 4 s spec plus all but
# 10 of the 3 s specs, so shard 1 fills to its weight, the last 10 alternate from
# shard 0, and the 2 s spec breaks the tie onto shard 0: it holds 7 specs. A fallback
# of 0, 1, the upper or lower middle, or the heavy weight gives a different count.
if [ "$TOTAL" -eq 2 ]; then
  count=$(echo "$full" | grep -c .)
  heavy=$(echo "$full" | head -1)
  heavy_seconds=$((4 + 3 * (count - 4 - 10)))
  fixture=$(mktemp)
  trap 'rm -f "$fixture"' EXIT
  printf '%s\t%s\n%s\t4\n%s\t2\n%s\t1\n' "$heavy" "$heavy_seconds" \
    "$(echo "$full" | sed -n 2p)" "$(echo "$full" | sed -n 3p)" "$(echo "$full" | sed -n 4p)" > "$fixture"
  shard0=$(SEQUENTIAL_DURATIONS_FILE=$fixture "$SCRIPT" --shard 0 --total 2 --list-only)
  if ! echo "$shard0" | grep -qxF "$heavy" || [ "$(echo "$shard0" | grep -c .)" -ne 7 ]; then
    echo "FAIL: with one $heavy_seconds s spec, shard 0 should hold it and 6 more, got $(echo "$shard0" | grep -c .):"
    echo "$shard0" | head -20
    exit 1
  fi
fi

echo "PASS: $(echo "$full" | grep -c . ) tests, $TOTAL shards, exhaustive + disjoint, balanced"
