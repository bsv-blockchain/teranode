#!/bin/bash
# The two-shard self-test must finish when its spec list exceeds a pipe buffer.
set -euo pipefail
export LC_ALL=C
cd "$(dirname "$0")/../.."

work=$(mktemp -d "${TMPDIR:-/tmp}/shard-selftest.XXXXXX")
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/test/scripts" "$work/test/sequentialtest"
cp test/scripts/{shard_selftest,run_tests_sequentially}.sh "$work/test/scripts/"
printf 'UnusedSpec\t1\n' > "$work/test/sequentialtest/durations.tsv"

# Keep each name below command argument limits, but make the list exceed 512 KiB.
# An echo | head -1 extraction then fails under pipefail without a scheduling race.
# Start with the measured heavy spec so losing its duration fails the known answer.
awk 'BEGIN {
  padding = sprintf("%512s", ""); gsub(/ /, "x", padding)
  print "package sequentialtest\nimport \"testing\"\nfunc TestLargeList(t *testing.T) {"
  for (i = 0; i < 1024; i++)
    printf "  t.Run(\"%04d_%s\", func(t *testing.T) {})\n", i, padding
  print "}"
}' > "$work/test/sequentialtest/large_test.go"

TMPDIR="$work" "$work/test/scripts/shard_selftest.sh" 2
