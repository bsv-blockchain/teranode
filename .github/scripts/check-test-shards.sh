#!/usr/bin/env bash
# Checks the hand-kept lists of the Go test matrix in the PR and main workflows:
# the unit shard's TEST_EXCLUDE is exactly the other shards' TEST_PKGS, with each
# package in one shard only, unless two shards split it, one with TEST_RUN=<pattern>
# and the other with TEST_SKIP=<the same pattern>; every shard writes coverage-<shard>.out; COVERAGE_SHARDS
# names every shard; and both workflows define the same shards. Otherwise a package
# left in TEST_EXCLUDE but in no shard's TEST_PKGS stops running with every job
# green, and one in both runs twice.
#
# Usage: .github/scripts/check-test-shards.sh (from the repository root)
set -euo pipefail

workflows=(.github/workflows/teranode_pr_tests.yaml .github/workflows/teranode_main_tests.yaml)
fail=0
err() { echo "::error::$*"; fail=1; }

# test-names.go lists a package's tests that a pattern matches, as go test reads both.
# TEST_NAMES_BIN names a binary built from it already; the self-test sets it.
test_names="${TEST_NAMES_BIN:-}"
if [ -z "$test_names" ]; then
  bin="$(mktemp -d)"
  trap 'rm -rf "$bin"' EXIT
  test_names="$bin/test-names"
  go build -o "$test_names" .github/scripts/test-names.go
fi
# The tags the shards build tests with, so a test behind another tag counts as no test.
# -race sets the race tag.
build_flags="$(sed -n 's/^TEST_BUILD_FLAGS = //p' Makefile)"
test_tags="$(sed -nE 's/.*-tags "([^"]*)".*/\1/p' <<<"$build_flags")"
[ -n "$test_tags" ] || err "could not read the test build tags from TEST_BUILD_FLAGS in Makefile"
[[ " $build_flags " != *" -race "* ]] || test_tags+=" race"

# One line per matrix shard, "<shard> <profile> <run>", then "coverage <shards>".
matrix() {
  awk '
    /^[[:space:]]*- shard:/ { shard = $3; run = ""; next }
    shard != "" && /^[[:space:]]*run:/ { run = $0; sub(/^[[:space:]]*run:[[:space:]]*/, "", run); next }
    shard != "" && /^[[:space:]]*profile:/ { print shard, $2, run; shard = ""; next }
    /^[[:space:]]*COVERAGE_SHARDS:/ { line = $0; sub(/^[[:space:]]*COVERAGE_SHARDS:[[:space:]]*/, "", line); print "coverage", line }
  ' "$1"
}

# The value of make variable $1 in run line $2, quoted or not, one word per line.
# A TEST_RUN or TEST_SKIP pattern has no spaces, so it comes back as one word.
var() { sed -nE "s/.*(^|[[:space:]])$1=(\"[^\"]*\"|[^ ]*).*/\2/p" <<<"$2" | tr -d '"' | tr ' ' '\n' | sed '/^$/d'; }

for wf in "${workflows[@]}"; do
  shards="" excluded="" pkgs="" coverage="" units=0 entries=""
  while read -r shard profile run; do
    if [ "$shard" = coverage ]; then coverage="$profile $run"; continue; fi
    shards+="$shard"$'\n'
    [ "$profile" = "coverage-$shard.out" ] || err "$wf: shard $shard has profile $profile, want coverage-$shard.out"
    [ "$(var TEST_COVERPROFILE "$run")" = "coverage-$shard.out" ] || err "$wf: shard $shard does not set TEST_COVERPROFILE=coverage-$shard.out"
    case "$run" in
      "make test "*)
        units=$((units + 1)); excluded+="$(var TEST_EXCLUDE "$run")"$'\n'
        [ -z "$(var TEST_RUN "$run")$(var TEST_SKIP "$run")" ] || err "$wf: shard $shard filters make test with TEST_RUN or TEST_SKIP, which no shard checks; split a package in make test-pkgs shards instead"
        ;;
      "make test-pkgs "*)
        p="$(var TEST_PKGS "$run")"; [ -n "$p" ] || err "$wf: shard $shard has no TEST_PKGS"; pkgs+="$p"$'\n'
        runp="$(var TEST_RUN "$run")" skipp="$(var TEST_SKIP "$run")"
        if [ -n "$runp" ] && [ -n "$skipp" ]; then
          err "$wf: shard $shard sets both TEST_RUN and TEST_SKIP"
        fi
        # Checked as written, before "-" stands for an absent filter below. Make expands a $,
        # and a slash would name subtests.
        for pat in "$runp" "$skipp"; do
          [ -z "$pat" ] || [[ "$pat" =~ ^[A-Za-z0-9_^|()]+$ ]] ||
            err "$wf: shard $shard splits by $pat; a split pattern may use only letters, digits and _ ^ | ( ), and names top-level tests only"
        done
        for q in $p; do entries+="$q $shard ${runp:--} ${skipp:--}"$'\n'; done
        ;;
      *) err "$wf: shard $shard runs neither make test nor make test-pkgs" ;;
    esac
  done < <(matrix "$wf")

  [ "$units" -eq 1 ] || err "$wf: want one shard running make test, found $units"
  # A package may be in two shards only when one runs a pattern and the other skips it.
  for d in $(sed '/^$/d' <<<"$pkgs" | sort | uniq -d); do
    lines="$(awk -v p="$d" '$1 == p' <<<"$entries")"
    runs="$(awk '$3 != "-" && $4 == "-" { print $3 }' <<<"$lines")"
    skips="$(awk '$3 == "-" && $4 != "-" { print $4 }' <<<"$lines")"
    if [ "$(wc -l <<<"$lines")" -ne 2 ] || [ -z "$runs" ] || [ "$runs" != "$skips" ]; then
      err "$wf: package $d is in more than one shard, and not split by TEST_RUN and TEST_SKIP of one pattern"
    fi
  done
  # A shard that runs part of a package needs a shard that skips that part, so the rest
  # runs, and its pattern must match one of the package's top-level tests. TEST_SKIP covers every package of its shard: a package no shard runs the
  # pattern for must have no top-level test the pattern matches, or that test runs nowhere.
  while read -r q shard runp skipp; do
    # Patterns reach awk through the environment, which keeps their backslashes as written.
    if [ "$runp" != - ] && ! P="$q" R="$runp" awk '$1 == ENVIRON["P"] && $4 == ENVIRON["R"] { f = 1 } END { exit !f }' <<<"$entries"; then
      err "$wf: shard $shard runs only TEST_RUN=$runp of $q, and no shard skips it to run the rest"
    fi
    if [ "$runp" != - ]; then
      if ! hit="$("$test_names" -tags "$test_tags" "$runp" "$q")"; then
        err "$wf: could not list the tests of $q that TEST_RUN=$runp matches"
      elif [ -z "$hit" ]; then
        err "$wf: shard $shard runs TEST_RUN=$runp in $q, which matches none of its tests"
      fi
    fi
    [ "$skipp" != - ] || continue
    if ! R="$skipp" awk '$3 == ENVIRON["R"] { f = 1 } END { exit !f }' <<<"$entries"; then
      err "$wf: shard $shard skips TEST_SKIP=$skipp, and no shard runs it"
    elif ! P="$q" R="$skipp" awk '$1 == ENVIRON["P"] && $3 == ENVIRON["R"] { f = 1 } END { exit !f }' <<<"$entries"; then
      if ! hit="$("$test_names" -tags "$test_tags" "$skipp" "$q")"; then
        err "$wf: could not list the tests of $q that TEST_SKIP=$skipp matches"
      elif [ -n "$hit" ]; then
        err "$wf: shard $shard skips TEST_SKIP=$skipp in $q, where no shard runs it, and it matches $hit"
      fi
    fi
  done < <(sed '/^$/d' <<<"$entries")
  for p in $(sed '/^$/d' <<<"$pkgs$excluded" | sort -u); do
    [ -d "$p" ] || err "$wf: package $p does not exist"
  done
  diff <(sed '/^$/d' <<<"$excluded" | sort -u) <(sed '/^$/d' <<<"$pkgs" | sort -u) >/dev/null ||
    err "$wf: the unit shard's TEST_EXCLUDE ($(sed '/^$/d' <<<"$excluded" | sort | xargs)) is not the other shards' TEST_PKGS ($(sed '/^$/d' <<<"$pkgs" | sort | xargs))"
  [ "$(tr ' ' '\n' <<<"$coverage" | sed '/^$/d' | sort | xargs)" = "$(sed '/^$/d' <<<"$shards" | sort | xargs)" ] ||
    err "$wf: COVERAGE_SHARDS ($(echo $coverage)) does not name exactly the matrix shards ($(echo $shards))"
done

diff <(matrix "${workflows[0]}") <(matrix "${workflows[1]}") >/dev/null ||
  err "${workflows[0]} and ${workflows[1]} define different test shards or COVERAGE_SHARDS"

# Main's unit shard, the only build-cache saver, compiles the test binaries of the
# packages it excludes, so its make test-build-pkgs list must be its TEST_EXCLUDE.
main="${workflows[1]}"
warm="$(grep -E '^[[:space:]]*run: make test-build-pkgs ' "$main" || true)"
unit="$(grep -E '^[[:space:]]*run: make test ' "$main" || true)"
if [ -z "$warm" ]; then
  err "$main: no make test-build-pkgs step for the unit shard"
else
  [ "$(var TEST_PKGS "$warm" | sort | xargs)" = "$(var TEST_EXCLUDE "$unit" | sort | xargs)" ] ||
    err "$main: make test-build-pkgs TEST_PKGS is not the unit shard's TEST_EXCLUDE"
fi

exit "$fail"
