#!/usr/bin/env bash
# Runs the legacy park's fault-by-route matrix against each mutant in
# services/legacy/netsync/testdata/mutants.
#
# A mutant is a patch that puts back one way a passing store or service fault
# reached the park without a transient code, so the park dropped a good block,
# marked it failed and blamed its peer. The script first runs the matrix on the
# clean tree, which must pass. Then for each mutant it applies the patch, checks
# that the patched packages still compile, runs the matrix and expects it to
# fail; a mutant the matrix does not kill is a gap in the matrix. A patch that no
# longer applies or no longer compiles is reported as stale: regenerate it
# against the current code.
#
# The matrix's Aerospike rows start a container. A row that skips (no Docker)
# proves nothing, so a run with any skipped row counts as broken, never killed.
#
# Exit status: 0 when every mutant is killed, 1 otherwise.
#
# Usage: scripts/park-fault-mutants.sh [test regex]
#   PARK_FAULT_MUTANT_TESTS  test regex (default: the fault-by-route matrix)
set -euo pipefail
shopt -s nullglob

export SETTINGS_CONTEXT=test

repo_root=$(git rev-parse --show-toplevel)
cd "$repo_root"

pkg=./services/legacy/netsync
mutant_dir=services/legacy/netsync/testdata/mutants
patched_paths=(services/legacy/netsync stores/utxo/aerospike stores/utxo/sql)
tests=${1:-${PARK_FAULT_MUTANT_TESTS:-^TestParkedBlockCommit_APassingFaultKeepsTheBlockAndThePeer$}}

# run_tests returns 0 when the tests pass, 1 when a test failed by assertion and 2 when the run
# broke (timeout, any panic, build error, a skipped row): only 1 is a kill. A test that panics
# also prints "--- FAIL", so a panic anywhere in the output makes the run broken, not killed.
run_tests() {
	local out status=0
	out=$(go test -count=1 -v -timeout 20m -tags testtxmetacache -run "$tests" "$pkg" 2>&1) || status=$?

	if grep -q -- '--- SKIP' <<<"$out"; then
		grep -- '--- SKIP' <<<"$out" >&2
		return 2
	fi

	[[ $status -eq 0 ]] && return 0

	if grep -q -- '--- FAIL' <<<"$out" && ! grep -Eq 'panic: |\[recovered\]|^goroutine [0-9]+ ' <<<"$out"; then
		return 1
	fi

	printf '%s\n' "$out" | tail -20 >&2
	return 2
}

compiles() {
	go build ./stores/utxo/aerospike/... ./stores/utxo/sql/... >/dev/null 2>&1 &&
		go test -count=1 -tags testtxmetacache -run '^$' "$pkg" >/dev/null 2>&1
}

if ! git diff --quiet HEAD -- "${patched_paths[@]}" ||
	[[ -n $(git ls-files --others --exclude-standard -- "${patched_paths[@]}") ]]; then
	echo "${patched_paths[*]} have staged, unstaged or untracked changes; commit or stash them first" >&2
	exit 1
fi

patches=("$mutant_dir"/*.patch)
if [[ ${#patches[@]} -eq 0 ]]; then
	echo "no mutants in $mutant_dir" >&2
	exit 1
fi

if run_tests; then :; else
	echo "the matrix fails, skips or breaks on the clean tree; fix that before running mutants" >&2
	exit 1
fi

applied=""
cleanup() {
	if [[ -n "$applied" ]]; then
		git apply -R "$applied"
	fi
}
trap cleanup EXIT

killed=0
survived=()
stale=()

for patch in "${patches[@]}"; do
	name=$(basename "$patch" .patch)

	if ! git apply --check "$patch" 2>/dev/null; then
		stale+=("$name (does not apply)")
		continue
	fi

	applied=$patch
	git apply "$patch"

	if ! compiles; then
		stale+=("$name (does not compile)")
	else
		status=0
		run_tests || status=$?

		case $status in
		0)
			survived+=("$name")
			echo "SURVIVED  $name"
			;;
		1)
			killed=$((killed + 1))
			echo "killed    $name"
			;;
		*)
			stale+=("$name (the run timed out, panicked, skipped a row or did not build)")
			;;
		esac
	fi

	git apply -R "$patch"
	applied=""
done

echo
echo "killed: $killed  survived: ${#survived[@]}  stale: ${#stale[@]}"

for name in ${stale[@]+"${stale[@]}"}; do
	echo "STALE     $name"
done

[[ ${#survived[@]} -eq 0 && ${#stale[@]} -eq 0 ]]
