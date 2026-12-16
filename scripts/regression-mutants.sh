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
#   Mutant-Expect:  no grouped call may start     (optional) an extended regex that a
#                   failed testify assertion's Error or Messages text must match, so a kill
#                   by some other assertion, a setup check for one, is not counted; test
#                   logs and other output are not searched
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
# would test with both runs' patches in place. scripts/patch-mutants-lock.sh, which
# scripts/reorg-mutants.sh uses too, refuses a second run while the first is alive.
#
# The proof is against the committed tests, so the script refuses a checkout with any staged,
# unstaged or untracked change other than an untracked mutant patch.
#
# Exit status: 0 when every mutant is killed, 1 otherwise.
#
# Usage: scripts/regression-mutants.sh [patch ...]
#   With no arguments it runs every tracked or untracked */testdata/mutants/*.patch
#   that has a Mutant-Package line.
#   scripts/regression-mutants.sh --assertions prints the testify assertion text that
#   Mutant-Expect is matched against, read from go test output on stdin.
set -euo pipefail
shopt -s nullglob

# assertions prints the Error and Messages text of each failed testify assertion in go test
# output. A testify record is a test log entry whose first continuation line is its
# "Error Trace:" label; its fields follow, each indented with a tab, until the next line without
# one. Only fields inside such a record count, from an Error or Messages label up to the next
# label, so a log line, or a multi-line log that indents a line of its own, does not match.
assertions() {
	awk '
		!/^ *\t/ { rec = 0; sec = 0; first = 1; next }
		first { first = 0; rec = ($0 ~ /^ *\tError Trace:/) }
		!rec { next }
		/^ *\t[A-Z][A-Za-z ]*:/ { sec = ($0 ~ /^ *\t(Error|Messages):/) }
		sec { print }
	'
}

if [[ ${1:-} == --assertions ]]; then
	assertions
	exit 0
fi

repo_root=$(git rev-parse --show-toplevel)
cd "$repo_root"

# shellcheck source=scripts/patch-mutants-lock.sh
source "$repo_root/scripts/patch-mutants-lock.sh"
take_patch_lock || exit 1
put_back_left_mutant || exit 1

applied=""
snap=""
cleanup() {
	if [[ -n "$applied" ]]; then
		revert_mutant
	fi
	if [[ -n $snap ]]; then
		rm -rf "$snap"
	fi
}
trap cleanup EXIT

header() {
	# header <patch> <name>: the value of one preamble line, empty when absent.
	sed -n '/^diff --git /q; /^'"$2"':/{s/^'"$2"':[[:space:]]*//p;q;}' "$1"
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

# Every later step reads a copy of each patch taken here, so an edit to a patch file during the
# run cannot change which test its mutant is checked by after that test's clean run.
snap=$(mktemp -d)
names=()
copies=()
for i in "${!patches[@]}"; do
	cp "${patches[$i]}" "$snap/$i.patch"
	names+=("${patches[$i]%.patch}")
	copies+=("$snap/$i.patch")
done

for i in "${!copies[@]}"; do
	p=${copies[$i]}
	if [[ -z $(header "$p" Mutant-Package) || -z $(header "$p" Mutant-Run) ]]; then
		echo "${names[$i]}.patch: needs a Mutant-Package and a Mutant-Run line before its first diff" >&2
		exit 1
	fi

done

# The clean run and every kill must be against the committed code and tests: an edited test
# could pass clean and fail only with a mutant in place.
# unchanged exits the run when the checkout has moved off the commit it started on, or holds
# any change but an untracked mutant patch. It runs before the clean runs, after them and after
# each mutant is reversed, so an edit or commit made during the run voids it.
start_head=$(git rev-parse HEAD)
unchanged() {
	local dirty
	dirty=$(git status --porcelain --untracked-files=all | grep -Ev '^\?\? .*/testdata/mutants/[^/]*\.patch$' || true)
	if [[ $(git rev-parse HEAD) != "$start_head" ]]; then
		echo "HEAD moved from $start_head during the run $1; the results are void" >&2
		exit 1
	fi
	if [[ -n $dirty ]]; then
		printf '%s\n' "$dirty" | head -20 >&2
		echo "the checkout has uncommitted changes besides untracked mutant patches $1; commit or stash them first" >&2
		exit 1
	fi
}
unchanged "before it starts"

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
	awk '/--- FAIL|Error:|Messages:/ && shown < 16 { print "          " $0; shown++ }' <<<"$out"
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
for p in "${copies[@]}"; do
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
unchanged "after the clean runs"

killed=0
survived=()
stale=()

for i in "${!copies[@]}"; do
	patch=${copies[$i]}
	name=${names[$i]}
	settings "$patch"

	if ! git apply --check "$patch" 2>/dev/null; then
		stale+=("$name (does not apply)")
		continue
	fi

	applied=$patch
	apply_mutant "$patch"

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
			if [[ -n $expect ]] && ! grep -Eq -- "$expect" < <(assertions <<<"$out"); then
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

	revert_mutant
	applied=""
	unchanged "after $name"
done

echo
echo "killed: $killed  survived: ${#survived[@]}  stale: ${#stale[@]}"

for name in ${stale[@]+"${stale[@]}"}; do
	echo "STALE     $name"
done

[[ ${#survived[@]} -eq 0 && ${#stale[@]} -eq 0 ]]
