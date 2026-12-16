#!/usr/bin/env bash
# Proves each regression check still catches the bug it was written for.
#
# A mutant is a patch in a testdata/mutants folder that puts one historical bug back
# into the current code. Its preamble, the text before the first "diff --git" line,
# which git apply skips, names the test that must catch it:
#
#   Mutant-Package: ./services/blockvalidation    (required) the package to test
#   Mutant-Run:     ^TestQuickValidateCancelledAtEveryStoreCall$   (required) go test -run
#   Mutant-Tags:    testtxmetacache               (optional, the default) go test -tags
#   Mutant-Timeout: 10m                           (optional, the default) go test -timeout
#   Mutant-Expect:  no grouped call may start     (optional) an extended regex the failing
#                   test's output must match, so a kill by some other assertion, a setup
#                   check for one, is not counted
#
# Only patches with a Mutant-Package line are run, so the reorg mutants, which
# scripts/reorg-mutants.sh runs, are left alone. For each distinct test the script
# first runs it on the clean tree, which must pass. Then for each mutant it applies the
# patch, checks the package still compiles, runs the named test and expects it to fail
# by assertion, and by the Mutant-Expect assertion when there is one. Each kill prints the
# failing tests and assertion messages, so a reader can see what caught it. A mutant the
# test does not kill is a gap in the check. A patch that no
# longer applies or compiles, or whose run times out or panics, is reported as stale:
# regenerate it against the current code. A kill whose output does not match Mutant-Expect is
# reported as stale too.
#
# One run at a time per checkout: patches are applied to the working tree, so a second run
# would test with both runs' patches in place. A lock in the checkout's git directory, which
# scripts/reorg-mutants.sh takes too, refuses a second run while the first is alive.
#
# Exit status: 0 when every mutant is killed, 1 otherwise.
#
# Usage: scripts/regression-mutants.sh [patch ...]
#   With no arguments it runs every tracked or untracked */testdata/mutants/*.patch
#   that has a Mutant-Package line.
set -euo pipefail
shopt -s nullglob

repo_root=$(git rev-parse --show-toplevel)
cd "$repo_root"

lock_dir="$(git rev-parse --absolute-git-dir)/patch-mutants.lock"
if ! mkdir "$lock_dir" 2>/dev/null; then
	holder=$(cat "$lock_dir/pid" 2>/dev/null || true)
	if [[ -n $holder ]] && kill -0 "$holder" 2>/dev/null; then
		echo "another mutant run (pid $holder) is applying patches in this checkout; wait for it to end" >&2
		exit 1
	fi
	echo "taking over the lock left by pid ${holder:-unknown}, which is no longer running" >&2
	rm -rf "$lock_dir"
	mkdir "$lock_dir"
fi
echo $ >"$lock_dir/pid"

applied=""
cleanup() {
	if [[ -n "$applied" ]]; then
		git apply -R "$applied"
	fi
	rm -rf "$lock_dir"
}
trap cleanup EXIT

header() {
	# header <patch> <name>: the value of one preamble line, empty when absent.
	sed -n '/^diff --git /q; s/^'"$2"':[[:space:]]*//p' "$1" | head -n 1
}

patches=()
if [[ $# -gt 0 ]]; then
	patches=("$@")
else
	while IFS= read -r p; do
		[[ -n $(header "$p" Mutant-Package) ]] && patches+=("$p")
	done < <(git ls-files --cached --others --exclude-standard -- '*/testdata/mutants/*.patch' | sort)
fi

if [[ ${#patches[@]} -eq 0 ]]; then
	echo "no mutants with a Mutant-Package line found" >&2
	exit 1
fi

for p in "${patches[@]}"; do
	if [[ -z $(header "$p" Mutant-Package) || -z $(header "$p" Mutant-Run) ]]; then
		echo "$p: needs a Mutant-Package and a Mutant-Run line before its first diff" >&2
		exit 1
	fi

	# The patch is reverted with git apply -R, so the files it touches must match HEAD.
	while IFS= read -r touched; do
		if ! git diff --quiet HEAD -- "$touched"; then
			echo "$touched has uncommitted changes and $p patches it; commit or stash them first" >&2
			exit 1
		fi
	done < <(git apply --numstat "$p" 2>/dev/null | cut -f3)
done

# run_tests returns 0 when the tests pass, 1 when a test failed by assertion and 2 when the
# run broke (timeout, any panic, build error): only 1 is a kill. A test that panics also
# prints "--- FAIL", so a panic anywhere in the output makes the run broken, not killed.
run_tests() {
	local pkg=$1 run=$2 tags=$3 timeout=$4 status=0
	out=$(go test -count=1 -timeout "$timeout" -tags "$tags" -run "$run" "$pkg" 2>&1) || status=$?
	[[ $status -eq 0 ]] && return 0

	if grep -q -- '--- FAIL' <<<"$out" && ! grep -Eq 'panic: |\[recovered\]|^goroutine [0-9]+ |test timed out after' <<<"$out"; then
		return 1
	fi

	printf '%s\n' "$out" | tail -20 >&2
	return 2
}

compiles() {
	go test -count=1 -tags "$2" -run '^$' "$1" >/dev/null 2>&1
}

# failures prints the failing tests and testify's assertion lines from the last run.
failures() {
	grep -E -- '--- FAIL|Error:|Messages:' <<<"$out" | head -n 16 | sed 's/^/          /'
}

settings() {
	pkg=$(header "$1" Mutant-Package)
	run=$(header "$1" Mutant-Run)
	tags=$(header "$1" Mutant-Tags)
	tags=${tags:-testtxmetacache}
	timeout=$(header "$1" Mutant-Timeout)
	timeout=${timeout:-10m}
	expect=$(header "$1" Mutant-Expect)
}

# The clean tree, once per distinct test.
checked=""
for p in "${patches[@]}"; do
	settings "$p"
	key="$pkg|$run|$tags"
	case "$checked" in *"<$key>"*) continue ;; esac
	checked="$checked<$key>"

	if ! run_tests "$pkg" "$run" "$tags" "$timeout"; then
		echo "$run in $pkg fails on the clean tree; fix it before running mutants" >&2
		exit 1
	fi
	echo "clean     $pkg $run"
done

killed=0
survived=()
stale=()

for patch in "${patches[@]}"; do
	name=${patch%.patch}
	settings "$patch"

	if ! git apply --check "$patch" 2>/dev/null; then
		stale+=("$name (does not apply)")
		continue
	fi

	applied=$patch
	git apply "$patch"

	if ! compiles "$pkg" "$tags"; then
		stale+=("$name (does not compile)")
	else
		status=0
		run_tests "$pkg" "$run" "$tags" "$timeout" || status=$?

		case $status in
		0)
			survived+=("$name")
			echo "SURVIVED  $name"
			;;
		1)
			if [[ -n $expect ]] && ! grep -Eq -- "$expect" <<<"$out"; then
				stale+=("$name (killed, but not by the assertion its Mutant-Expect names)")
				echo "UNEXPECTED $name"
			else
				killed=$((killed + 1))
				echo "killed    $name"
			fi
			failures
			;;
		*)
			stale+=("$name (the run timed out, panicked or did not build)")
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
