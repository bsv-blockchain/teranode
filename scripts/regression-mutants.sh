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
# scripts/reorg-mutants.sh runs, are left alone. Every test runs in a snapshot of the HEAD
# commit written to a temporary directory, so the proof is of the committed code and tests, and
# an edit or commit in the checkout while it runs changes nothing. For each distinct test the
# script first runs it on the clean snapshot, which must pass. Then for each mutant it writes the
# files the patch touches, patched, to a temporary directory and builds with go's -overlay
# flag, which compiles those copies in place of the originals. Neither the checkout nor the
# snapshot is changed, so runs need no lock and leave nothing to put back. It checks the package still
# compiles, runs the named test and expects it to fail by assertion, and by the
# Mutant-Expect assertion when there is one. Each kill prints the failing tests and
# assertion messages, so a reader can see what caught it. A mutant the test does not kill
# is a gap in the check. A patch that no longer applies or compiles, or whose run times
# out or panics, is reported as stale: regenerate it against the current code. A kill whose
# failure does not match Mutant-Expect is reported as stale too. A patch must only change
# existing Go files, since -overlay replaces compiled files, not files a test reads.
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

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# The snapshot is written through a throwaway index, so the checkout's own index is untouched and
# every file of the commit is there (git archive would drop the export-ignore paths tests import).
# HEAD is resolved once, so the commit printed is the one written, even if a commit lands meanwhile.
snap="$work/snapshot"
commit=$(git rev-parse --verify 'HEAD^{commit}')
GIT_INDEX_FILE="$work/index" git read-tree "$commit"
GIT_INDEX_FILE="$work/index" git checkout-index -a --prefix="$snap/"
echo "snapshot  $commit"

# Every later step reads a copy of each patch taken here, so an edit to a patch file during the
# run cannot change which test its mutant is checked by after that test's clean run.
names=()
copies=()
for i in "${!patches[@]}"; do
	cp "${patches[$i]}" "$work/$i.patch"
	names+=("${patches[$i]%.patch}")
	copies+=("$work/$i.patch")
done

for i in "${!copies[@]}"; do
	p=${copies[$i]}
	if [[ -z $(header "$p" Mutant-Package) || -z $(header "$p" Mutant-Run) ]]; then
		echo "${names[$i]}.patch: needs a Mutant-Package and a Mutant-Run line before its first diff" >&2
		exit 1
	fi
done

# run_tests returns 0 when the tests pass, 1 when a test failed by assertion and 2 when the
# run broke (timeout, any panic, build error): only 1 is a kill. A test that panics also
# prints "--- FAIL", so a panic anywhere in the output makes the run broken, not killed.
# The fifth argument, when set, is an -overlay file.
run_tests() {
	local pkg=$1 run=$2 tags=$3 timeout=$4 overlay=${5:-} status=0
	out=$(cd "$snap" && go test ${overlay:+-overlay "$overlay"} -count=1 -timeout "$timeout" -tags "$tags" -run "$run" "$pkg" 2>&1) || status=$?
	[[ $status -eq 0 ]] && return 0

	if grep -q -- '--- FAIL' <<<"$out" && ! grep -Eq 'panic: |\[recovered\]|^goroutine [0-9]+ |test timed out after' <<<"$out"; then
		return 1
	fi

	printf '%s\n' "$out" | tail -20 >&2
	return 2
}

compiles() {
	(cd "$snap" && go test -overlay "$3" -count=1 -tags "$2" -run '^$' "$1") >/dev/null 2>&1
}

# overlay writes the files a patch touches, patched, under its own directory and an -overlay
# file mapping each snapshot file to its patched copy, and prints that file's path. It fails
# when the patch creates, deletes or renames a file, or does not apply to the committed files.
overlay() {
	local patch=$1 dir=$2 f first=1
	[[ -z $(git apply --summary "$patch") ]] || return 1
	mkdir -p "$dir/tree"
	while IFS= read -r f; do
		mkdir -p "$dir/tree/$(dirname "$f")"
		cp "$snap/$f" "$dir/tree/$f"
	done < <(git apply --numstat "$patch" | cut -f3)
	(cd "$dir/tree" && GIT_CEILING_DIRECTORIES="$dir" git apply "$patch") 2>/dev/null || return 1

	{
		printf '{"Replace": {'
		while IFS= read -r f; do
			[[ $first -eq 1 ]] || printf ','
			first=0
			printf '"%s": "%s"' "$snap/$f" "$dir/tree/$f"
		done < <(git apply --numstat "$patch" | cut -f3)
		printf '}}\n'
	} >"$dir/overlay.json"
	echo "$dir/overlay.json"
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

killed=0
survived=()
stale=()

for i in "${!copies[@]}"; do
	patch=${copies[$i]}
	name=${names[$i]}
	settings "$patch"

	if ! ov=$(overlay "$patch" "$work/m$i"); then
		stale+=("$name (does not apply, or adds, removes or renames a file)")
		continue
	fi

	if ! compiles "$pkg" "$tags" "$ov"; then
		stale+=("$name (does not compile)")
		continue
	fi

	status=0
	run_tests "$pkg" "$run" "$tags" "$timeout" "$ov" || status=$?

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
done

echo
echo "killed: $killed  survived: ${#survived[@]}  stale: ${#stale[@]}"

for name in ${stale[@]+"${stale[@]}"}; do
	echo "STALE     $name"
done

[[ ${#survived[@]} -eq 0 && ${#stale[@]} -eq 0 ]]
