# shellcheck shell=bash
# Sourced by scripts/regression-mutants.sh and scripts/reorg-mutants.sh. Both apply patches to
# the working tree, so two runs in one checkout would test with each other's patches in place.

# take_patch_lock takes an exclusive flock(2) on a file in this checkout's git directory and holds
# it on file descriptor 9 for the rest of the calling shell's life. The kernel grants it to one
# process at a time and releases it when the last process holding descriptor 9 exits, however it
# exits, so there is no stale lock to recover. It fails when another run holds the lock.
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
