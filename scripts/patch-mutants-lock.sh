# shellcheck shell=bash
# Sourced by scripts/regression-mutants.sh and scripts/reorg-mutants.sh. Both apply patches to
# the working tree, so two runs in one checkout would test with each other's patches in place.

# take_patch_lock takes an exclusive flock(2) on a file in this checkout's git directory and holds
# it on file descriptor 9 for the rest of the calling shell's life. The kernel grants it to one
# process at a time and releases it when the runner and every child that inherited descriptor 9,
# such as a go test still running, have exited. It fails when another run holds the lock.
take_patch_lock() {
	local lock
	lock="$(git rev-parse --absolute-git-dir)/patch-mutants.lock"

	if ! command -v python3 >/dev/null; then
		echo "python3 is needed to lock $lock" >&2
		return 1
	fi

	exec 9>>"$lock"

	if ! python3 -c 'import fcntl; fcntl.flock(9, fcntl.LOCK_EX | fcntl.LOCK_NB)' 2>/dev/null; then
		echo "another mutant run holds $lock and is applying patches in this checkout; wait for it to end" >&2
		return 1
	fi
}

# A run killed outright (SIGKILL skips the EXIT trap) leaves its mutant applied. apply_mutant saves
# a copy of the patch in the git directory and applies that copy, not the source file, and revert_mutant removes the copy
# after reversing it, so the next run, holding the lock, finds the copy and puts the code back. The
# copy is written beside its final name and renamed into place, so a run killed mid-copy leaves
# only the temporary file, which holds no applied mutant.
left_mutant() {
	echo "$(git rev-parse --absolute-git-dir)/patch-mutants.applied.patch"
}

apply_mutant() {
	local left
	left=$(left_mutant)
	cp "$1" "$left.tmp"
	mv "$left.tmp" "$left"
	git apply "$left"
}

revert_mutant() {
	git apply -R "$(left_mutant)"
	rm -f "$(left_mutant)"
}

# put_back_left_mutant runs after take_patch_lock. It reverses a mutant a killed run left applied,
# forgets a copy whose patch never got applied, and refuses when the tree matches neither.
put_back_left_mutant() {
	local left
	left=$(left_mutant)
	rm -f "$left.tmp"
	[[ -f $left ]] || return 0

	if git apply -R --check "$left" 2>/dev/null; then
		echo "reversing the mutant a killed run left applied: $(git apply --numstat "$left" | cut -f3 | tr '\n' ' ')" >&2
		revert_mutant
	elif git apply --check "$left" 2>/dev/null; then
		rm -f "$left"
	else
		echo "a killed run may have left a mutant applied, but $left neither applies nor reverses on this tree;" >&2
		echo "compare it with git diff, put the code back by hand, then delete it" >&2
		return 1
	fi
}
