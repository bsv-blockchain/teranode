#!/usr/bin/env bash
# Copies each Docker Hub image listed in .github/ci-images.txt, plus any named as arguments, to
# <dest-prefix>/<name>: every architecture, under the same tag, with the same digest. Each image
# is copied by the digest its tag points at when read, and the copy's digest is checked after.
#
# Usage: mirror-ci-images.sh <dest-prefix> [image...]
#   e.g. mirror-ci-images.sh ghcr.io/bsv-blockchain/teranode-ci-mirror postgres:17-alpine
#        mirror-ci-images.sh --packages   print the mirror's package names, comma-separated
# CI_IMAGES_LIST names another list file, for the self-test.
# Needs skopeo, logged in to the destination (and to Docker Hub, to pull as an account).
set -euo pipefail
set -f # an image argument is a name, never a glob

list=${CI_IMAGES_LIST:-"$(dirname "$0")/../ci-images.txt"}
listed() { # the listed images; grep's exit 1 is no image, anything above it a read error
	local rc=0
	grep -vE '^[[:space:]]*(#|$)' "$list" || rc=$?
	if [[ "$rc" -gt 1 ]]; then
		echo "::error::cannot read $list" >&2
		return 1
	fi
}

# The cleanup job passes these names to its cleanup action, which cleans the repository's own
# package when given none. So an empty list is an error here, not an empty answer.
if [[ "${1:-}" == --packages ]]; then
	listed_images=$(listed) || exit 1
	names=$(printf '%s\n' "$listed_images" | sed -E '/^$/d; s/:[^:]*$//; s#^#teranode-ci-mirror/#' | sort -u | paste -sd, -)
	if [[ -z "$names" ]]; then
		echo "::error::no images listed in $list, so no mirror package to clean" >&2
		exit 1
	fi
	echo "$names"
	exit 0
fi

dest_prefix=${1:?usage: mirror-ci-images.sh <dest-prefix> [image...]}
shift

listed_images=$(listed) || exit 1
images=()
while IFS= read -r line; do
	[[ -n "$line" ]] && images+=("$line")
done <<<"$listed_images"
images+=("$@")

failed=0
for image in "${images[@]}"; do
	if [[ ! "$image" =~ ^[a-z0-9][a-z0-9._/-]*:[A-Za-z0-9_][A-Za-z0-9._-]*$ ]]; then
		echo "::error::not a Docker Hub image name with a tag: $image"
		failed=1
		continue
	fi

	name=${image%:*}
	src="docker://docker.io/$image"
	dst="docker://$dest_prefix/$image"

	if ! digest="sha256:$(skopeo inspect --retry-times 3 --raw "$src" | sha256sum | cut -d' ' -f1)"; then
		echo "::error::cannot read $image on Docker Hub"
		failed=1
		continue
	fi

	if ! skopeo copy --all --preserve-digests --retry-times 3 "docker://docker.io/$name@$digest" "$dst"; then
		echo "::error::copying $image to $dest_prefix failed"
		failed=1
		continue
	fi

	if ! copied="sha256:$(skopeo inspect --retry-times 3 --raw "$dst" | sha256sum | cut -d' ' -f1)"; then
		echo "::error::cannot read $dest_prefix/$image after copying"
		failed=1
		continue
	fi
	if [[ "$copied" != "$digest" ]]; then
		echo "::error::$dest_prefix/$image has digest $copied, Docker Hub has $digest"
		failed=1
		continue
	fi

	echo "$image $digest"
done

exit "$failed"
