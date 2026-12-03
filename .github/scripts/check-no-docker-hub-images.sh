#!/usr/bin/env bash
# Lists every image on this runner's Docker daemon with its digest, and fails when one pulled
# during the job has no registry host, which means it came from Docker Hub. CI test jobs pull
# Docker Hub images through the ghcr.io copies in .github/ci-images.txt, because Docker Hub's
# pull limit failed whole runs. An image here without a host is a pull that skipped the mirror:
# a name written with docker.io/, or a pull outside testcontainers.
#
# Two kinds of image are not judged. One with no digest was built on this runner, not pulled.
# One listed, with the same digest, in the file CI_IMAGES_BEFORE names was already on the
# runner when the job started; .github/actions/ci-image-mirror records that file with
# --record. So a pull of an image already there, with the same digest, is not seen, nor is an
# image pulled and then removed.
#
# Usage: check-no-docker-hub-images.sh             check, after the tests
#        check-no-docker-hub-images.sh --record <file>  record the images there now
set -euo pipefail

list_images() {
	command -v docker >/dev/null 2>&1 || return 0
	docker images --digests --format '{{.Repository}}:{{.Tag}} {{.Digest}}'
}

if [[ "${1:-}" == --record ]]; then
	list_images >"${2:?usage: check-no-docker-hub-images.sh --record <file>}"
	exit 0
fi

# In CI the mirror action must have recorded the starting images, or a runner's own images
# would be judged as pulls.
before=${CI_IMAGES_BEFORE:-}
if [[ "${GITHUB_ACTIONS:-}" == true && ! -f "$before" ]]; then
	echo "::error::No record of the images on the runner before the tests (CI_IMAGES_BEFORE). Run .github/actions/ci-image-mirror first."
	exit 1
fi

command -v docker >/dev/null 2>&1 || { echo "No docker on this runner."; exit 0; }

images=$(list_images)
echo "Images on this runner:"
echo "${images:-(none)}"

hub=()
while read -r ref digest; do
	[[ -n "$ref" && "$ref" != "<none>"* && "$digest" != "<none>" ]] || continue
	if [[ -n "$before" && -f "$before" ]] && grep -qxF -- "$ref $digest" "$before"; then
		continue
	fi
	first=${ref%%/*}
	case "${first%%:*}" in
	docker.io | index.docker.io | registry-1.docker.io | registry.hub.docker.com) ;; # Docker Hub by its own host
	*)
		if [[ "$ref" == */* && ( "$first" == *.* || "$first" == *:* || "$first" == localhost ) ]]; then
			continue
		fi
		;;
	esac
	hub+=("$ref")
done <<<"$images"

if [[ "${#hub[@]}" -gt 0 ]]; then
	echo "::error::Images with no registry host, so pulled from Docker Hub during this job: ${hub[*]}. Add a Docker Hub image to .github/ci-images.txt and start it through testcontainers without a docker.io/ prefix."
	exit 1
fi

echo "No image came from Docker Hub."
