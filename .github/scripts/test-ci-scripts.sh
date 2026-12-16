#!/usr/bin/env bash
# Self-test of check-test-shards.sh, merge-coverage.sh, check-no-docker-hub-images.sh,
# mirror-ci-images.sh, scripts/patch-mutants-lock.sh and scripts/regression-mutants.sh.
# Each exists only to fail on drift, so each must pass on good input and fail on every case
# it targets.
#
# Usage: .github/scripts/test-ci-scripts.sh (from the repository root)
set -euo pipefail

root="$PWD"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
go build -o "$tmp/test-names" .github/scripts/test-names.go
export TEST_NAMES_BIN="$tmp/test-names"
fails=0
pr=teranode_pr_tests.yaml
main=teranode_main_tests.yaml

report() { # <case> <want status> <got status>
  if [ "$2" = "$3" ]; then echo "ok   $1"; else echo "::error::FAIL $1: want exit status $2, got $3"; fails=1; fi
}

# Runs check-test-shards.sh on a copy of the repository whose named workflows
# have sed expression <expr> applied. An edit that matches nothing leaves the
# files valid, so a stale expression fails its case rather than passing it.
shard_case() { # <case> <want status> <sed expr> <workflow>...
  local name="$1" want="$2" expr="$3" d="$tmp/shards" got=0
  shift 3
  rm -rf "$d" && mkdir -p "$d"
  for e in "$root"/*; do ln -s "$e" "$d/"; done
  cp -R "$root/.github" "$d/"
  # EXTRA_TEST="<package dir>:<declaration>" adds a test file to a copy of that package, behind
  # //go:build EXTRA_TAG when that is set.
  if [ -n "${EXTRA_TEST:-}" ]; then
    local pkg="${EXTRA_TEST%%:*}"
    rm "$d/${pkg%%/*}" && cp -RL "$root/${pkg%%/*}" "$d/"
    {
      [ -z "${EXTRA_TAG:-}" ] || printf '//go:build %s\n\n' "$EXTRA_TAG"
      printf 'package %s\n\nimport "testing"\n\n%s\n' "${pkg##*/}" "${EXTRA_TEST#*:}"
    } >"$d/$pkg/zz_shard_check_test.go"
  fi
  for wf in "$@"; do
    sed -E "$expr" "$d/.github/workflows/$wf" >"$d/edited" && mv "$d/edited" "$d/.github/workflows/$wf"
  done
  (cd "$d" && bash .github/scripts/check-test-shards.sh >"$tmp/out" 2>&1) || got=1
  # WANT_MSG, when set, is text the check's output must hold, so the case fails for its own reason.
  if [ -n "${WANT_MSG:-}" ] && ! grep -qF "$WANT_MSG" "$tmp/out"; then got="$got, but no \"$WANT_MSG\" in its output"; fi
  report "check-test-shards: $name" "$want" "$got"
}

shard_case "unedited workflows" 0 's/^//' "$pr"
shard_case "package excluded from unit but in no shard" 1 '/make test-pkgs /s#services/blockvalidation ##' "$pr" "$main"
shard_case "package in two shards" 1 's#TEST_PKGS=stores/utxo/aerospike #TEST_PKGS="stores/utxo/aerospike model" #' "$pr" "$main"
shard_case "package split by two different patterns" 1 's#TEST_RUN="#TEST_RUN="x#' "$pr" "$main"
shard_case "package split with the rest run nowhere" 1 's# TEST_SKIP="[^"]*"##' "$pr" "$main"
WANT_MSG='sets both TEST_RUN and TEST_SKIP' shard_case "one shard runs and skips the same tests" 1 's#TEST_PKGS=stores/utxo/aerospike #TEST_PKGS=stores/utxo/aerospike TEST_RUN="^TestFreezeUTXOsBasic" TEST_SKIP="^TestFreezeUTXOsBasic" #' "$pr" "$main"
WANT_MSG='which matches none of its tests' shard_case "split pattern matching none of the package's tests" 1 's#(TEST_RUN|TEST_SKIP)="[^"]*"#\1="^TestNoSuchTest"#g' "$pr" "$main"
WANT_MSG='which matches none of its tests' shard_case "split pattern matching only TestMain, which is no test" 1 's#(TEST_RUN|TEST_SKIP)="[^"]*"#\1="^TestMain"#g' "$pr" "$main"
WANT_MSG='it matches TestNewBlock' shard_case "skip pattern matches a test of a package with no shard running it" 1 's#\^TestQuickValidate_Kill#^TestNewBlock|^TestQuickValidate_Kill#g' "$pr" "$main"
WANT_MSG='it matches FuzzNewBlockFromBytes' shard_case "skip pattern matches a fuzz target of a package with no shard running it" 1 's#\^TestQuickValidate_Kill#^FuzzNewBlockFromBytes|^TestQuickValidate_Kill#g' "$pr" "$main"
WANT_MSG='it matches TestQuickValidate_KillAtEveryWrite_Model' EXTRA_TEST=$'model:func /* a comment\nover two lines */ TestQuickValidate_KillAtEveryWrite_Model(t *testing.T) {}' \
  shard_case "skip pattern matches a test declared with a comment before its name" 1 's/^//' "$pr"
tagged=$'model:func TestQuickValidate_KillAtEveryWrite_Tagged(t *testing.T) {}'
WANT_MSG='it matches TestQuickValidate_KillAtEveryWrite_Tagged' EXTRA_TAG=testtxmetacache EXTRA_TEST="$tagged" \
  shard_case "skip pattern matches a test behind the shards' testtxmetacache tag" 1 's/^//' "$pr"
WANT_MSG='it matches TestQuickValidate_KillAtEveryWrite_Tagged' EXTRA_TAG=race EXTRA_TEST="$tagged" \
  shard_case "skip pattern matches a test behind the race tag -race sets" 1 's/^//' "$pr"
EXTRA_TAG=bvgaps EXTRA_TEST="$tagged" shard_case "skip pattern matches a test behind a tag the shards never set" 0 's/^//' "$pr"
EXTRA_TAG=race EXTRA_TEST='services/blockvalidation:func TestTaggedOnly(t *testing.T) {}' \
  shard_case "split pattern matching only a test behind the race tag" 0 's#(TEST_RUN|TEST_SKIP)="[^"]*"#\1="^TestTaggedOnly"#g' "$pr" "$main"
WANT_MSG='which matches none of its tests' EXTRA_TAG=bvgaps EXTRA_TEST='services/blockvalidation:func TestTaggedOnly(t *testing.T) {}' \
  shard_case "split pattern matching only a test behind a tag the shards never set" 1 's#(TEST_RUN|TEST_SKIP)="[^"]*"#\1="^TestTaggedOnly"#g' "$pr" "$main"
shard_case "split pattern naming subtests" 1 's#InsideAWide\)#InsideAWide)/x#g' "$pr" "$main"
shard_case "split pattern with an escape grep -E reads differently" 1 's#KilledAtEveryWrite\|#KilledAtEveryWrit\\x65|#g' "$pr" "$main"
shard_case "split pattern with a dollar sign make expands" 1 's#InsideAWide\)#InsideAWide)|^TestNewBlock$^#g' "$pr" "$main"
shard_case "package shard filtered by a pattern of one hyphen" 1 's#TEST_PKGS=stores/utxo/aerospike #TEST_PKGS=stores/utxo/aerospike TEST_RUN=- #' "$pr" "$main"
shard_case "unit shard filtered by TEST_RUN" 1 's#run: make test TEST_EXCLUDE=#run: make test TEST_RUN=x TEST_EXCLUDE=#' "$pr" "$main"
shard_case "shard missing from COVERAGE_SHARDS" 1 's#(COVERAGE_SHARDS: unit) aerospike#\1#' "$pr" "$main"
shard_case "test-build-pkgs list drifts from TEST_EXCLUDE" 1 '/make test-build-pkgs /s#stores/utxo/aerospike ##' "$main"
shard_case "workflows differ" 1 's#(coverage-|shard: |aerospike )slow#\1slower#g' "$pr"
shard_case "profile is not coverage-<shard>.out" 1 's#profile: coverage-slow.out#profile: coverage-s.out#' "$pr" "$main"
shard_case "TEST_COVERPROFILE is not coverage-<shard>.out" 1 's#TEST_COVERPROFILE=coverage-slow.out#TEST_COVERPROFILE=coverage-s.out#' "$pr" "$main"
shard_case "package that does not exist" 1 's#services/legacy/netsync#services/legacy/netsyncx#g' "$pr" "$main"
shard_case "no make test-build-pkgs step" 1 '/run: make test-build-pkgs /d' "$main"
shard_case "TEST_EXCLUDE set under a longer name" 1 's#run: make test TEST_EXCLUDE=#run: make test NOT_TEST_EXCLUDE=#' "$pr" "$main"
# The next three also move stores/utxo/aerospike back into the unit shard, so the
# lists still agree and only the targeted check can fail.
unaero='s#TEST_EXCLUDE="stores/utxo/aerospike #TEST_EXCLUDE="#; /make test-build-pkgs /s#stores/utxo/aerospike ##'
shard_case "shard with an empty TEST_PKGS" 1 "$unaero; s#TEST_PKGS=stores/utxo/aerospike #TEST_PKGS= #" "$pr" "$main"
shard_case "shard running neither make target" 1 "$unaero; s#make test-pkgs TEST_PKGS=stores/utxo/aerospike #make vet TEST_PKGS= #" "$pr" "$main"
shard_case "two shards running make test" 1 "$unaero; s#make test-pkgs TEST_PKGS=stores/utxo/aerospike #make test #" "$pr" "$main"

# test-names.go names tests as go test does: a lowercase letter after Test is a helper, and a
# TestMain is the harness unless it takes a *T, whether testing is imported by name or dot-imported.
names_case() { # <case> <want listing> <file body after the package clause>...; TAGS sets -tags
  local name="$1" want="$2" n="$tmp/names" i=0 got=0
  shift 2
  rm -rf "$n" && mkdir -p "$n"
  for body in "$@"; do
    i=$((i + 1))
    printf '%s\n' "$body" >"$n/f${i}_test.go"
  done
  [ "$("$TEST_NAMES_BIN" -tags "${TAGS:-}" '^Test' "$n")" = "$want" ] || got=1
  report "test-names: $name" 0 "$got"
}
names_case "a lowercase letter after Test is a helper" "TestReal" \
  $'package x\n\nimport "testing"\n\nfunc Testhelper(t *testing.T) {}\nfunc TestReal(t *testing.T) {}'
names_case "TestMain(*testing.M) is the harness" "" $'package x\n\nimport "testing"\n\nfunc TestMain(m *testing.M) {}'
names_case "TestMain(*M) on a dot import is the harness" "" $'package x\n\nimport . "testing"\n\nfunc TestMain(m *M) {}'
names_case "TestMain(*testing.T) is a test" "TestMain" $'package x\n\nimport "testing"\n\nfunc TestMain(t *testing.T) {}'
names_case "TestMain(*T) on a dot import is a test" "TestMain" $'package x\n\nimport . "testing"\n\nfunc TestMain(t *T) {}'
TAGS=testtxmetacache names_case "a test behind a tag the build lacks is no test" "TestReal" \
  $'//go:build bvgaps\n\npackage x\n\nimport "testing"\n\nfunc TestTagged(t *testing.T) {}' \
  $'package x\n\nimport "testing"\n\nfunc TestReal(t *testing.T) {}'
TAGS=testtxmetacache names_case "a test behind a tag the build has is a test" "TestTagged" \
  $'//go:build testtxmetacache\n\npackage x\n\nimport "testing"\n\nfunc TestTagged(t *testing.T) {}'

m="$tmp/coverage"
profile() { printf 'mode: %s\n%s\n' "$2" "$3" >"$m/coverage-$1.out"; }
reset_profiles() {
  rm -rf "$m" && mkdir -p "$m"
  profile a atomic "a.go:1.1,2.2 1 1"
  profile b atomic "b.go:1.1,2.2 1 0"
}
merge() { # [shard]...: prints merge-coverage.sh's exit status for those shards
  if bash "$root/.github/scripts/merge-coverage.sh" "$m" "$m/merged" "$@" >"$m.log" 2>&1; then echo 0; else echo 1; fi
}
merge_fails() { # <case> <error the merge must print> [shard]...
  local name="$1" msg="$2" got
  shift 2
  got="$(merge "$@")"
  grep -qF "$msg" "$m.log" || got="$got, but no \"$msg\" in its output"
  report "merge-coverage: $name" 1 "$got"
}

reset_profiles
report "merge-coverage: matching profiles" 0 "$(merge a b)"
want=$'mode: atomic\na.go:1.1,2.2 1 1\nb.go:1.1,2.2 1 0'
if [ "$(cat "$m/merged")" = "$want" ]; then got=0; else got=1; fi
report "merge-coverage: one mode line, then every shard's blocks" 0 "$got"

reset_profiles && rm "$m/coverage-b.out"
merge_fails "missing profile" "Missing coverage profile coverage-b.out" a b
reset_profiles && profile c atomic "c.go:1.1,2.2 1 1"
merge_fails "unexpected profile" "Unexpected coverage profile coverage-c.out" a b
reset_profiles && profile b set "b.go:1.1,2.2 1 0"
merge_fails "mismatched mode" "coverage-b.out has a different mode" a b
reset_profiles
merge_fails "no shards named" "No coverage shards named"
reset_profiles && printf 'x.go:1.1,2.2 1 1\n' >"$m/coverage-a.out" && printf 'x.go:1.1,2.2 1 1\n' >"$m/coverage-b.out"
merge_fails "profiles with no mode line" "coverage-a.out has no mode line" a b

# check-no-docker-hub-images.sh reads `docker images`; a stub docker prints FAKE_IMAGES instead.
mkdir -p "$tmp/fakebin"
printf '#!/bin/sh\nprintf "%%s\\n" "$FAKE_IMAGES"\n' >"$tmp/fakebin/docker"
chmod +x "$tmp/fakebin/docker"
hub_case() { # <case> <want status> <docker images lines> [images on the runner before the job]
  local got=0
  printf '%s\n' "${4:-}" >"$tmp/before"
  FAKE_IMAGES="$3" CI_IMAGES_BEFORE="$tmp/before" PATH="$tmp/fakebin:$PATH" \
    bash "$root/.github/scripts/check-no-docker-hub-images.sh" >"$tmp/out" 2>&1 || got=1
  report "check-no-docker-hub-images: $1" "$2" "$got"
}
mirrored='ghcr.io/bsv-blockchain/teranode-ci-mirror/postgres:16-alpine sha256:aa
ghcr.io/bsv-blockchain/teranode-ci-mirror/aerospike/aerospike-server:8.1 sha256:bb'
hub_case "only mirrored images" 0 "$mirrored"
hub_case "no images" 0 ""
hub_case "a registry with a port, and a dangling image" 0 $'localhost:5000/postgres:16 sha256:cc\n<none>:<none> sha256:dd'
hub_case "an official Docker Hub image" 1 "$mirrored"$'\npostgres:16 sha256:ee'
hub_case "a namespaced Docker Hub image" 1 "$mirrored"$'\naerospike/aerospike-server:8.1 sha256:ff'
hub_case "an image built on the runner, which has no digest" 0 "$mirrored"$'\nteranode:latest <none>'
hub_case "a Docker Hub image already on the runner before the job" 0 "$mirrored"$'\npostgres:16 sha256:ee' 'postgres:16 sha256:ee'
hub_case "a Docker Hub image pulled again with a new digest" 1 "$mirrored"$'\npostgres:16 sha256:ef' 'postgres:16 sha256:ee'
hub_case "a Docker Hub image, with another image on the runner before" 1 "$mirrored"$'\npostgres:16 sha256:ee' 'postgres:16-alpine sha256:ee'
# --record writes the starting list the check reads back, so a runner's own images pass.
start="$mirrored"$'\npostgres:16 sha256:ee\nteranode:latest <none>'
FAKE_IMAGES="$start" PATH="$tmp/fakebin:$PATH" bash "$root/.github/scripts/check-no-docker-hub-images.sh" --record "$tmp/recorded"
got=0
FAKE_IMAGES="$start" CI_IMAGES_BEFORE="$tmp/recorded" PATH="$tmp/fakebin:$PATH" \
  bash "$root/.github/scripts/check-no-docker-hub-images.sh" >"$tmp/out" 2>&1 || got=1
report "check-no-docker-hub-images: images recorded with --record before the job" 0 "$got"
got=0
FAKE_IMAGES="$mirrored" GITHUB_ACTIONS=true CI_IMAGES_BEFORE= PATH="$tmp/fakebin:$PATH" \
  bash "$root/.github/scripts/check-no-docker-hub-images.sh" >"$tmp/out" 2>&1 || got=1
report "check-no-docker-hub-images: in CI with no record of the starting images" 1 "$got"
for host in docker.io index.docker.io registry-1.docker.io registry.hub.docker.com registry-1.docker.io:443 docker.io:5000; do
  hub_case "Docker Hub named by its host $host" 1 "$mirrored"$'\n'"$host/library/postgres:16 sha256:ab"
done

# mirror-ci-images.sh drives skopeo. The stub serves "manifest of <image>" for a Docker Hub
# source and stores what a copy writes; like skopeo, without --raw inspect prints a description
# rather than the manifest. A copy keeps the manifest, and so its digest, only from
# docker.io/<name>@<that manifest's digest> with --all and --preserve-digests; FAKE_CORRUPT
# names an image whose copy comes out different, FAKE_UNREADABLE one whose source cannot be read,
# and FAKE_LOST one whose copy cannot be read back.
cat >"$tmp/fakebin/skopeo" <<'EOF'
#!/usr/bin/env bash
cmd=$1
shift
ref=${!#}
stored() { local r=${1#docker://}; printf '%s/%s' "$FAKE_REGISTRY" "${r//[\/:@]/_}"; }
case "$cmd" in
inspect)
  if [[ " $* " != *" --raw "* ]]; then
    printf '{"Name": "%s", "Digest": "not the manifest"}\n' "${ref#docker://}"
    exit 0
  fi
  case "$ref" in
  docker://docker.io/*)
    [[ -z "${FAKE_UNREADABLE:-}" || "$ref" != "docker://docker.io/$FAKE_UNREADABLE" ]] || exit 1
    printf 'manifest of %s\n' "${ref#docker://docker.io/}"
    ;;
  *)
    [[ -z "${FAKE_LOST:-}" || "$ref" != "docker://$FAKE_PREFIX/$FAKE_LOST" ]] || exit 1
    cat "$(stored "$ref")"
    ;;
  esac
  ;;
copy)
  image=${ref#"docker://$FAKE_PREFIX/"}
  pinned="docker://docker.io/${image%:*}@sha256:$(printf 'manifest of %s\n' "$image" | sha256sum | cut -d' ' -f1)"
  if [[ " $* " == *" $pinned "* && " $* " == *" --all "* && " $* " == *" --preserve-digests "* &&
    "$image" != "${FAKE_CORRUPT:-}" ]]; then
    printf 'manifest of %s\n' "$image" >"$(stored "$ref")"
  else
    printf 'one platform of %s\n' "$image" >"$(stored "$ref")"
  fi
  ;;
esac
EOF
chmod +x "$tmp/fakebin/skopeo"
listed=$(grep -cvE '^[[:space:]]*(#|$)' "$root/.github/ci-images.txt")
mirror_case() { # <case> <want status> <text the output must hold> [image argument]...
  local name="$1" want="$2" msg="$3" got=0
  shift 3
  rm -rf "$tmp/registry" && mkdir -p "$tmp/registry"
  FAKE_REGISTRY="$tmp/registry" FAKE_PREFIX=mirror.test/ci PATH="$tmp/fakebin:$PATH" \
    bash "$root/.github/scripts/mirror-ci-images.sh" mirror.test/ci "$@" >"$tmp/out" 2>&1 || got=1
  grep -qF -- "$msg" "$tmp/out" || got="$got, but no \"$msg\" in its output"
  report "mirror-ci-images: $name" "$want" "$got"
}
want_digest="sha256:$(printf 'manifest of postgres:17-alpine\n' | sha256sum | cut -d' ' -f1)"
mirror_case "every listed image and an extra one, each with its Docker Hub digest" 0 "postgres:17-alpine $want_digest" postgres:17-alpine
if [ "$(grep -c ' sha256:' "$tmp/out")" = "$((listed + 1))" ]; then got=0; else got=1; fi
report "mirror-ci-images: one digest line per listed image and per extra one" 0 "$got"
FAKE_CORRUPT=postgres:16 mirror_case "a copy whose digest differs from Docker Hub's" 1 "mirror.test/ci/postgres:16 has digest"
FAKE_UNREADABLE=postgres:16 mirror_case "an image Docker Hub will not serve" 1 "cannot read postgres:16 on Docker Hub"
mirror_case "an image name with no tag" 1 "not a Docker Hub image name with a tag: postgres" postgres
FAKE_LOST=postgres:16 mirror_case "a copy that cannot be read back" 1 "cannot read mirror.test/ci/postgres:16 after copying"
if grep -q '^testcontainers/ryuk:' "$tmp/out"; then got=0; else got=1; fi
report "mirror-ci-images: images after one that cannot be read back are still copied" 0 "$got"

# --packages names the cleanup job's packages, and refuses an empty list: the cleanup action
# given no package would clean this repository's own.
printf '# a comment\npostgres:16\n\npostgres:16-alpine\naerospike/aerospike-server:8.1\n' >"$tmp/list"
got=$(CI_IMAGES_LIST="$tmp/list" bash "$root/.github/scripts/mirror-ci-images.sh" --packages 2>/dev/null) || got="exit $?"
if [ "$got" = "teranode-ci-mirror/aerospike/aerospike-server,teranode-ci-mirror/postgres" ]; then got=0; else got="1 ($got)"; fi
report "mirror-ci-images: --packages names each package once" 0 "$got"
printf '# only a comment\n\n' >"$tmp/list"
got=0
out=$(CI_IMAGES_LIST="$tmp/list" bash "$root/.github/scripts/mirror-ci-images.sh" --packages 2>/dev/null) || got=1
[ -z "$out" ] || got="$got, but it printed \"$out\""
report "mirror-ci-images: --packages on a list with no image" 1 "$got"
CI_IMAGES_LIST="$tmp/list" mirror_case "a list with no image, and an extra image" 0 "postgres:17-alpine $want_digest" postgres:17-alpine
CI_IMAGES_LIST="$tmp/no-such-list" mirror_case "a list that cannot be read, with an extra image that can" 1 "cannot read $tmp/no-such-list" postgres:17-alpine

# scripts/patch-mutants-lock.sh keeps mutant runs from overlapping and puts back a mutant that a
# killed run left applied. Each case runs in its own repository holding one committed file.
lock_repo() {
  local r="$tmp/lockrepo"
  rm -rf "$r" && mkdir -p "$r" && cd "$r"
  git init -q && printf 'good\n' >code.txt && git add code.txt
  git -c user.name=t -c user.email=t@t commit -qm init
  printf 'bad\n' >code.txt && git diff >"$tmp/mutant.patch" && git checkout -q code.txt
}
lock_case() { # <case> <want status> <want code.txt> <want saved copy left: yes|no>
  local got=0 left
  # shellcheck source=scripts/patch-mutants-lock.sh
  (source "$root/scripts/patch-mutants-lock.sh" && take_patch_lock && put_back_left_mutant) >"$tmp/out" 2>&1 || got=1
  left="$(git rev-parse --absolute-git-dir)/patch-mutants.applied.patch"
  [ "$(cat code.txt)" = "$3" ] || got="$got, but code.txt holds $(cat code.txt)"
  if [ -f "$left" ]; then [ "$4" = yes ] || got="$got, but the saved copy is still there"; else [ "$4" = no ] || got="$got, but the saved copy is gone"; fi
  [ ! -f "$left.tmp" ] || got="$got, but the temporary copy is still there"
  report "patch-mutants-lock: $1" "$2" "$got"
  cd "$root"
}
lock_left() { echo "$(git rev-parse --absolute-git-dir)/patch-mutants.applied.patch"; }
lock_repo && cp "$tmp/mutant.patch" "$(lock_left)" && git apply "$tmp/mutant.patch"
lock_case "a mutant a killed run left applied is reversed" 0 good no
lock_repo && cp "$tmp/mutant.patch" "$(lock_left)"
lock_case "a saved copy whose patch was never applied is forgotten" 0 good no
# A cp that writes part of the patch, then kills its shell, stands in for a run killed mid-copy.
lock_repo
(
  cp() { head -c 20 "$1" >"$2"; kill -9 "$BASHPID"; }
  source "$root/scripts/patch-mutants-lock.sh" && apply_mutant "$tmp/mutant.patch"
) 2>/dev/null || true
lock_case "a run killed while saving its copy leaves nothing the next run refuses" 0 good no
lock_repo
(source "$root/scripts/patch-mutants-lock.sh" && apply_mutant "$tmp/mutant.patch") && got=0 || got=1
[ "$(cat code.txt)" = bad ] && [ -f "$(lock_left)" ] || got="$got, but the mutant or its saved copy is missing"
(source "$root/scripts/patch-mutants-lock.sh" && revert_mutant) || got="$got, and revert_mutant failed"
[ "$(cat code.txt)" = good ] && [ ! -f "$(lock_left)" ] || got="$got, but the revert left the mutant or its copy"
report "patch-mutants-lock: apply_mutant saves a copy that revert_mutant removes with the mutant" 0 "$got"
cd "$root"
# An mv that replaces the source patch once the copy is in place stands in for a patch file
# edited between the copy and the apply: the mutant applied must be the one saved.
lock_repo
printf 'other\n' >code.txt && git diff >"$tmp/other.patch" && git checkout -q code.txt
cp "$tmp/mutant.patch" "$tmp/source.patch"
(
  mv() { command mv "$@" && cp "$tmp/other.patch" "$tmp/source.patch"; }
  source "$root/scripts/patch-mutants-lock.sh" && apply_mutant "$tmp/source.patch"
) && got=0 || got=1
[ "$(cat code.txt)" = bad ] || got="$got, but code.txt holds $(cat code.txt), not the saved mutant"
(source "$root/scripts/patch-mutants-lock.sh" && revert_mutant) 2>/dev/null || got="$got, and revert_mutant failed"
[ "$(cat code.txt)" = good ] || got="$got, and the revert left $(cat code.txt)"
report "patch-mutants-lock: a source patch changed after the copy does not change the mutant applied" 0 "$got"
cd "$root"
lock_repo && cp "$tmp/mutant.patch" "$(lock_left)" && printf 'other\n' >code.txt
lock_case "a tree that matches neither side of the saved copy is refused" 1 other yes
lock_repo
(source "$root/scripts/patch-mutants-lock.sh" && take_patch_lock && sleep 5) &
holder=$!
sleep 1
lock_case "a second run while the first holds the lock is refused" 1 good no
wait "$holder"
lock_repo
lock_case "a run after the first has exited takes the lock" 0 good no

# scripts/regression-mutants.sh credits a kill to Mutant-Expect only from a failed testify
# assertion's Error or Messages text, never from a test's log lines.
cat >"$tmp/go-test.out" <<'EOF'
=== RUN   TestCheck
    check_test.go:10: progress: the retry failed once and was retried
    check_test.go:11: a log whose own lines look like an assertion's
        	Error:      	the store gave up
        	Messages:   	the store gave up
    check_test.go:12:
        	Error Trace:	/repo/check_test.go:12
        	Error:      	Should be true
        	Test:       	TestCheck
        	Messages:   	setup needs two grouped calls
--- FAIL: TestCheck (0.01s)
EOF
expect_case() { # <case> <want status> <Mutant-Expect>
  local got=0
  bash "$root/scripts/regression-mutants.sh" --assertions <"$tmp/go-test.out" >"$tmp/assertions"
  grep -Eq -- "$3" "$tmp/assertions" || got=1
  report "regression-mutants: $1" "$2" "$got"
}
expect_case "a phrase in a failed assertion's Messages" 0 'setup needs two grouped calls'
expect_case "a phrase in a failed assertion's Error" 0 'Should be true'
expect_case "a phrase only in a log line of the failing test" 1 'the retry failed'
expect_case "a phrase in a multi-line log laid out like an assertion" 1 'the store gave up'

# It also refuses a checkout with uncommitted changes, which the clean run would test in place
# of the committed check, but not one whose only change is an untracked mutant patch.
runner_case() { # <case> <want: refused|accepted> <setup command>
  local r="$tmp/runnerrepo" got
  rm -rf "$r" && mkdir -p "$r/scripts" "$r/pkg/testdata/mutants" && cd "$r"
  cp "$root/scripts/regression-mutants.sh" "$root/scripts/patch-mutants-lock.sh" scripts/
  printf 'package pkg\n' >pkg/pkg.go
  git init -q && git add . && git -c user.name=t -c user.email=t@t commit -qm init
  printf 'Mutant-Package: ./pkg\nMutant-Run: ^TestNone$\n' >pkg/testdata/mutants/m.patch
  eval "$3"
  PATH="${RUNNER_PATH:-$PATH}" bash scripts/regression-mutants.sh pkg/testdata/mutants/m.patch >"$tmp/out" 2>&1 || true
  if grep -Eq 'uncommitted changes|HEAD moved' "$tmp/out"; then got=refused; else got=accepted; fi
  report "regression-mutants: $1" "$2" "$got"
  cd "$root"
}
runner_case "a checkout whose only change is an untracked mutant patch" accepted ':'
runner_case "an edited tracked file" refused 'printf "// edited\n" >>pkg/pkg.go'
runner_case "a staged edit" refused 'printf "// edited\n" >>pkg/pkg.go && git add pkg/pkg.go'
runner_case "an untracked test file" refused 'printf "package pkg\n" >pkg/extra_test.go'
# A stub go that passes, and edits or commits as the clean run goes, stands in for a change
# made while the proof runs.
mkdir -p "$tmp/gobin"
stub_go() { printf '#!/bin/sh\n%s\nexit 0\n' "$1" >"$tmp/gobin/go" && chmod +x "$tmp/gobin/go"; }
stub_go 'printf "// edited\n" >>pkg/pkg.go'
RUNNER_PATH="$tmp/gobin:$PATH" runner_case "a test edited during the clean run" refused ':'
stub_go 'git -c user.name=t -c user.email=t@t commit -q --allow-empty -m moved'
RUNNER_PATH="$tmp/gobin:$PATH" runner_case "a commit made during the clean run" refused ':'

# A stub go that records its -run argument, and rewrites the patch's Mutant-Run during the clean
# run, stands in for a patch edited while the proof runs: the mutant must still be run against
# the test its clean run passed.
r="$tmp/snaprepo"
rm -rf "$r" && mkdir -p "$r/scripts" "$r/pkg/testdata/mutants" && cd "$r"
cp "$root/scripts/regression-mutants.sh" "$root/scripts/patch-mutants-lock.sh" scripts/
printf 'package pkg\n' >pkg/pkg.go
git init -q && git add . && git -c user.name=t -c user.email=t@t commit -qm init
printf '// mutant\n' >>pkg/pkg.go
{ printf 'Mutant-Package: ./pkg\nMutant-Run: ^TestA$\n'; git diff; } >pkg/testdata/mutants/m.patch
git checkout -q pkg/pkg.go
stub_go 'printf "%s\n" "$*" >>"'"$tmp"'/go-args"; sed -i.bak "s/TestA/TestB/" pkg/testdata/mutants/m.patch; rm -f pkg/testdata/mutants/m.patch.bak'
rm -f "$tmp/go-args"
PATH="$tmp/gobin:$PATH" bash scripts/regression-mutants.sh pkg/testdata/mutants/m.patch >"$tmp/out" 2>&1 || true
got=0
grep -q 'TestB' "$tmp/go-args" && got="1 ($(tr '\n' ';' <"$tmp/go-args"))"
grep -q 'SURVIVED' "$tmp/out" || got="$got, but the mutant was not run: $(tail -3 "$tmp/out" | tr '\n' ' ')"
report "regression-mutants: a patch edited during the run keeps the test of its clean run" 0 "$got"
cd "$root"

exit "$fails"
