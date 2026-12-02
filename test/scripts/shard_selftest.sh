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
      median = v[int(n / 2)]
    }
    { load += ($0 in w) ? w[$0] : median }
    END { print load + 0, max + 0 }'
done)
spread=$(echo "$loads" | awk '{ if (NR == 1 || $1 > hi) hi = $1; if (NR == 1 || $1 < lo) lo = $1; max = $2 } END { print hi - lo, max }')
if [ "$TOTAL" -gt 1 ] && [ "${spread% *}" -gt "${spread#* }" ]; then
  echo "FAIL: shard loads differ by ${spread% *} s, more than the heaviest spec (${spread#* } s)"
  echo "$loads"
  exit 1
fi

# A spec heavier than all the rest together gets a shard to itself when there are two;
# specs missing from the file weigh the file's median (1 here), not the heavy one.
if [ "$TOTAL" -eq 2 ]; then
  heavy=$(echo "$full" | head -1)
  fixture=$(mktemp)
  trap 'rm -f "$fixture"' EXIT
  printf '%s\t1000\n%s\t1\n%s\t1\n' "$heavy" "$(echo "$full" | sed -n 2p)" "$(echo "$full" | sed -n 3p)" > "$fixture"
  shard0=$(SEQUENTIAL_DURATIONS_FILE=$fixture "$SCRIPT" --shard 0 --total 2 --list-only)
  if [ "$shard0" != "$heavy" ]; then
    echo "FAIL: with one 1000 s spec, shard 0 should hold only '$heavy', got:"
    echo "$shard0"
    exit 1
  fi
fi

echo "PASS: $(echo "$full" | grep -c . ) tests, $TOTAL shards, exhaustive + disjoint, balanced"
