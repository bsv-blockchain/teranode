#!/usr/bin/env bash
#
# Fails when a mutant patch (*/testdata/mutants/*.patch) no longer applies to the committed code.
#
# A mutant puts one fixed bug back, to prove that a named test still catches it. Once the code it
# patches has changed, it proves nothing, and only running it says so. This check applies every
# patch, with --check, to a throwaway index of HEAD, so the checkout and its index are not
# touched. A patch with a Mutant-Package line also fails for what scripts/regression-mutants.sh
# refuses: a file added, removed or renamed, or no Mutant-Run line. It runs no tests.
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"

header() {
	# header <patch> <name>: the value of one preamble line, empty when absent.
	sed -n '/^diff --git /q; /^'"$2"':/{s/^'"$2"':[[:space:]]*//p;q;}' "$1"
}

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
GIT_INDEX_FILE="$work/index" git read-tree HEAD

total=0
stale=0
while IFS= read -r patch; do
	# A deleted patch is still listed while the index holds it.
	[[ -f $patch ]] || continue
	total=$((total + 1))

	problems=""
	if ! errors=$(GIT_INDEX_FILE="$work/index" git apply --cached --check "$patch" 2>&1); then
		problems+="    does not apply to HEAD"$'\n'
		while IFS= read -r line; do
			problems+="        $line"$'\n'
		done <<<"$errors"
	fi

	package=$(header "$patch" Mutant-Package)
	if [[ -n $package ]]; then
		if [[ -n $(git apply --summary "$patch" 2>/dev/null) ]]; then
			problems+="    adds, removes or renames a file, or changes its mode (see git apply --summary)"$'\n'
		fi
		if [[ -z $(header "$patch" Mutant-Run) ]]; then
			problems+="    has no Mutant-Run line before its first diff"$'\n'
		fi
	fi

	[[ -n $problems ]] || continue
	stale=$((stale + 1))

	printf 'STALE %s\n%s' "$patch" "$problems"
	if [[ -n $package ]]; then
		echo "    prove it again: scripts/regression-mutants.sh $patch"
	else
		case ${patch%/*} in
		services/blockassembly/subtreeprocessor/testdata/mutants)
			echo "    prove it again: make reorg-mutants (runs every reorg mutant, which is slow; it takes no patch argument)"
			;;
		services/legacy/netsync/testdata/mutants)
			echo "    prove it again: scripts/park-fault-mutants.sh"
			;;
		*)
			echo "    no script runs this patch: add Mutant-Package and Mutant-Run lines before its first diff"
			;;
		esac
	fi
done < <(git ls-files --cached --others --exclude-standard -- '*/testdata/mutants/*.patch' | sort)

if [[ $total -eq 0 ]]; then
	echo "no mutant patches found in any */testdata/mutants directory" >&2
	exit 1
fi

if [[ $stale -gt 0 ]]; then
	cat <<EOF

$stale of $total mutant patches failed. Each patch named above puts an old, fixed bug back into
the code to prove that a test still catches it. A patch that does not apply proves nothing, because
the code it patches has changed. Regenerate it against the current code so that it puts the SAME
bug back (its preamble and git log -- <patch> say which bug), commit, then run the command shown
and see the mutant killed. Do not delete the patch just to pass this check; if the code it broke
is gone, say so in the PR. This check proves only that patches apply, not that a test kills them.
EOF
	exit 1
fi

echo "OK: all $total mutant patches apply to HEAD."
