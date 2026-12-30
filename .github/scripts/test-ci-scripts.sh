#!/usr/bin/env bash
# Self-test of check-test-shards.sh, merge-coverage.sh, check-no-docker-hub-images.sh,
# mirror-ci-images.sh, scripts/regression-mutants.sh and scripts/check_mutant_patches.sh.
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
shard_case "package excluded from unit but in no shard" 1 '/make test-pkgs /s#services/legacy/netsync ##' "$pr" "$main"
shard_case "package in two shards" 1 's#TEST_PKGS=stores/utxo/aerospike #TEST_PKGS="stores/utxo/aerospike model" #' "$pr" "$main"
shard_case "package split by two different patterns" 1 's#TEST_RUN="#TEST_RUN="x#' "$pr" "$main"
shard_case "package split with the rest run nowhere" 1 's# TEST_SKIP="[^"]*"##' "$pr" "$main"
WANT_MSG='sets both TEST_RUN and TEST_SKIP' shard_case "one shard runs and skips the same tests" 1 's#TEST_PKGS=stores/utxo/aerospike #TEST_PKGS=stores/utxo/aerospike TEST_RUN="^TestFreezeUTXOsBasic" TEST_SKIP="^TestFreezeUTXOsBasic" #' "$pr" "$main"
WANT_MSG='which matches none of its tests' shard_case "split pattern matching none of the package's tests" 1 's#(TEST_RUN|TEST_SKIP)="[^"]*"#\1="^TestNoSuchTest"#g' "$pr" "$main"
WANT_MSG='which matches none of its tests' shard_case "split pattern matching only TestMain, which is no test" 1 's#(TEST_RUN|TEST_SKIP)="[^"]*"#\1="^TestMain"#g' "$pr" "$main"
# The cases that need a skip pattern to cover a package no shard runs it for move model
# into the blockvalidation shard first, as every shard that skips holds one package.
modelbv='s#TEST_PKGS="model #TEST_PKGS="#; s#TEST_PKGS=services/blockvalidation TEST_SKIP=#TEST_PKGS="services/blockvalidation model" TEST_SKIP=#'
WANT_MSG='it matches TestNewBlock' shard_case "skip pattern matches a test of a package with no shard running it" 1 "$modelbv; "'s#\^Test\(MinedStep#^TestNewBlock|^Test(MinedStep#g' "$pr" "$main"
WANT_MSG='it matches FuzzNewBlockFromBytes' shard_case "skip pattern matches a fuzz target of a package with no shard running it" 1 "$modelbv; "'s#\^Test\(MinedStep#^FuzzNewBlockFromBytes|^Test(MinedStep#g' "$pr" "$main"
WANT_MSG='it matches TestQuickValidate_KillAtEveryWrite_Model' EXTRA_TEST=$'model:func /* a comment\nover two lines */ TestQuickValidate_KillAtEveryWrite_Model(t *testing.T) {}' \
  shard_case "skip pattern matches a test declared with a comment before its name" 1 "$modelbv" "$pr" "$main"
tagged=$'model:func TestQuickValidate_KillAtEveryWrite_Tagged(t *testing.T) {}'
WANT_MSG='it matches TestQuickValidate_KillAtEveryWrite_Tagged' EXTRA_TAG=testtxmetacache EXTRA_TEST="$tagged" \
  shard_case "skip pattern matches a test behind the shards' testtxmetacache tag" 1 "$modelbv" "$pr" "$main"
WANT_MSG='it matches TestQuickValidate_KillAtEveryWrite_Tagged' EXTRA_TAG=race EXTRA_TEST="$tagged" \
  shard_case "skip pattern matches a test behind the race tag -race sets" 1 "$modelbv" "$pr" "$main"
EXTRA_TAG=bvgaps EXTRA_TEST="$tagged" shard_case "skip pattern matches a test behind a tag the shards never set" 0 "$modelbv" "$pr" "$main"
EXTRA_TAG=race EXTRA_TEST='services/blockvalidation:func TestTaggedOnly(t *testing.T) {}' \
  shard_case "split pattern matching only a test behind the race tag" 0 '/blockvalidation/s#(TEST_RUN|TEST_SKIP)="[^"]*"#\1="^TestTaggedOnly"#g' "$pr" "$main"
WANT_MSG='which matches none of its tests' EXTRA_TAG=bvgaps EXTRA_TEST='services/blockvalidation:func TestTaggedOnly(t *testing.T) {}' \
  shard_case "split pattern matching only a test behind a tag the shards never set" 1 '/blockvalidation/s#(TEST_RUN|TEST_SKIP)="[^"]*"#\1="^TestTaggedOnly"#g' "$pr" "$main"
shard_case "split pattern naming subtests" 1 's#SetTx\)#SetTx)/x#g' "$pr" "$main"
shard_case "split pattern with an escape grep -E reads differently" 1 's#QuickCommit\|#QuickCommi\\x74|#g' "$pr" "$main"
shard_case "split pattern with a dollar sign make expands" 1 's#SetTx\)#SetTx)|^TestNewBlock$^#g' "$pr" "$main"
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

mkdir -p "$tmp/gobin"
stub_go() { printf '#!/bin/sh\n%s\nexit 0\n' "$1" >"$tmp/gobin/go" && chmod +x "$tmp/gobin/go"; }

# A stub go that records its -run argument, and rewrites the patch's Mutant-Run during the clean
# run, stands in for a patch edited while the proof runs: the mutant must still be run against
# the test its clean run passed.
r="$tmp/snaprepo"
rm -rf "$r" && mkdir -p "$r/scripts" "$r/pkg/testdata/mutants" && cd "$r"
cp "$root/scripts/regression-mutants.sh" scripts/
printf 'package pkg\n' >pkg/pkg.go
git init -q && git add . && git -c user.name=t -c user.email=t@t commit -qm init
printf '// mutant\n' >>pkg/pkg.go
{ printf 'Mutant-Package: ./pkg\nMutant-Run: ^TestA$\n'; git diff; } >pkg/testdata/mutants/m.patch
git checkout -q pkg/pkg.go
stub_go 'printf "%s\n" "$*" >>"'"$tmp"'/go-args"; sed -i.bak "s/TestA/TestB/" "'"$r"'/pkg/testdata/mutants/m.patch"; rm -f "'"$r"'/pkg/testdata/mutants/m.patch.bak"'
rm -f "$tmp/go-args"
PATH="$tmp/gobin:$PATH" bash scripts/regression-mutants.sh pkg/testdata/mutants/m.patch >"$tmp/out" 2>&1 || true
got=0
grep -q 'TestB' "$tmp/go-args" && got="1 ($(tr '\n' ';' <"$tmp/go-args"))"
grep -q 'SURVIVED' "$tmp/out" || got="$got, but the mutant was not run: $(tail -3 "$tmp/out" | tr '\n' ' ')"
report "regression-mutants: a patch edited during the run keeps the test of its clean run" 0 "$got"
cd "$root"

# A git that commits just before the snapshot is written stands in for a commit landing mid-run:
# the commit the runner prints must be the one its snapshot holds, the one before that commit.
cd "$r"
real_git=$(command -v git)
# shellcheck disable=SC2016 # $1 and $@ belong to the wrapper, not this shell
printf '#!/bin/sh\nif [ "$1" = checkout-index ]; then "%s" -c user.name=t -c user.email=t@t commit -q --allow-empty -m late; fi\nexec "%s" "$@"\n' "$real_git" "$real_git" >"$tmp/gobin/git"
chmod +x "$tmp/gobin/git"
before=$(git rev-parse HEAD)
PATH="$tmp/gobin:$PATH" bash scripts/regression-mutants.sh pkg/testdata/mutants/m.patch >"$tmp/out" 2>&1 || true
rm -f "$tmp/gobin/git"
printed=$(awk '/^snapshot /{print $2}' "$tmp/out")
got=0
[ "$(git rev-parse HEAD)" != "$before" ] || got="1 (the late commit was never made)"
[ "$printed" = "$before" ] || got="$got, but the runner printed $printed for a snapshot of $before"
report "regression-mutants: the snapshot reported is the commit tested when a commit lands mid-run" 0 "$got"
cd "$root"

# With a real go, a mutant is compiled through -overlay in a snapshot of HEAD: the test must see
# the patched code, and the checkout must be left exactly as it was.
overlay_case() { # <case> <want: killed|survived|stale> <new body of F> [command run before the runner]
  local r="$tmp/overlayrepo" got
  rm -rf "$r" && mkdir -p "$r/scripts" "$r/pkg/testdata/mutants" && cd "$r"
  cp "$root/scripts/regression-mutants.sh" scripts/
  printf 'module example.com/m\n\ngo 1.22\n' >go.mod
  printf 'package pkg\n\nfunc F() int { return 1 }\n' >pkg/pkg.go
  printf 'package pkg\n\nimport "testing"\n\nfunc TestF(t *testing.T) {\n\tif F() != 1 {\n\t\tt.Fatal("F changed")\n\t}\n}\n' >pkg/pkg_test.go
  git init -q && git add . && git -c user.name=t -c user.email=t@t commit -qm init
  printf 'package pkg\n\nfunc F() int { %s }\n' "$3" >pkg/pkg.go
  { printf 'Mutant-Package: ./pkg\nMutant-Run: ^TestF$\nMutant-Tags: none\n'; git diff; } >pkg/testdata/mutants/m.patch
  git checkout -q pkg/pkg.go
  eval "${4:-:}"
  local before
  before=$(git status --porcelain --untracked-files=no)
  bash scripts/regression-mutants.sh pkg/testdata/mutants/m.patch >"$tmp/out" 2>&1 || true
  got=$(awk '/^(killed|SURVIVED|STALE) /{print tolower($1); exit}' "$tmp/out")
  [ "$(git status --porcelain --untracked-files=no)" = "$before" ] || got="$got, but the checkout changed"
  report "regression-mutants: $1" "$2" "${got:-none ($(tail -2 "$tmp/out" | tr '\n' ' '))}"
  cd "$root"
}
overlay_case "a mutant its test catches, built through -overlay" killed 'return 2'
overlay_case "a mutant its test misses" survived 'return 0 + 1'
overlay_case "a mutant that does not compile" stale 'return "x"'
# The proof is of HEAD: an uncommitted test that fails on everything is not what the runner tests.
overlay_case "an uncommitted edit to the test is not tested" survived 'return 0 + 1' \
  'printf "package pkg\n\nimport \"testing\"\n\nfunc TestF(t *testing.T) { t.Fatal(\"edited\") }\n" >pkg/pkg_test.go'

# scripts/check_mutant_patches.sh checks the repository it is run in: a scratch one here, whose
# three source files each return 1, with a mutant patch returning 2 for each one a case asks for.
mutant_repo() { # <source file whose patch to make>...
  local r="$tmp/mutantrepo" f
  rm -rf "$r" && mkdir -p "$r/pkg/testdata/mutants" && cd "$r"
  for f in a b c; do printf 'package pkg\n\nfunc %s() int { return 1 }\n' "$f" >"pkg/$f.go"; done
  git init -q && git add . && git -c user.name=t -c user.email=t@t commit -qm init
  for f in "$@"; do
    printf 'package pkg\n\nfunc %s() int { return 2 }\n' "$f" >"pkg/$f.go"
    git diff -- "pkg/$f.go" >"pkg/testdata/mutants/$f.patch"
    git checkout -q "pkg/$f.go"
  done
}
move_code() { # <source file>...: rewrites each one, so a patch on it no longer applies
  local f
  for f in "$@"; do printf 'package pkg\n\nfunc %s() int { return 3 }\n' "$f" >"pkg/$f.go"; done
}
patch_check() { # <case> <want status> <text the output must hold>...
  local name="$1" want="$2" got=0 text before
  shift 2
  before=$(git status --porcelain)
  bash "$root/scripts/check_mutant_patches.sh" >"$tmp/out" 2>&1 || got=1
  for text in "$@"; do
    grep -qF -- "$text" "$tmp/out" || got="$got, but no \"$text\" in its output"
  done
  # UNWANTED, when set, is text the output must not hold.
  if [ -n "${UNWANTED:-}" ] && grep -qF -- "$UNWANTED" "$tmp/out"; then got="$got, but \"$UNWANTED\" in its output"; fi
  [ "$(git status --porcelain)" = "$before" ] || got="$got, but the checkout changed"
  report "check_mutant_patches: $name" "$want" "$got"
  cd "$root"
}
# Two patches of one line: each is checked against HEAD, not on top of the one before.
mutant_repo a
sed 's/return 2/return 4/' pkg/testdata/mutants/a.patch >pkg/testdata/mutants/a2.patch
patch_check "patches that apply" 0 "all 2 mutant patches apply"
mutant_repo a b c
move_code a c
git -c user.name=t -c user.email=t@t commit -qam moved
UNWANTED=pkg/testdata/mutants/b.patch patch_check "two stale patches beside a good one" 1 \
  "STALE pkg/testdata/mutants/a.patch" "STALE pkg/testdata/mutants/c.patch" "patch failed: pkg/a.go:"
mutant_repo
patch_check "no patches" 1 "no mutant patches found"
# Here a's patch is tracked, b's is not, and c's is tracked but deleted from the working tree.
mutant_repo a b c
git add pkg/testdata/mutants/a.patch pkg/testdata/mutants/c.patch
git -c user.name=t -c user.email=t@t commit -qm patches
rm pkg/testdata/mutants/c.patch
move_code a b
git add pkg/b.go
patch_check "changes that are staged or only in the working tree" 0 "all 2 mutant patches apply"
regression_patch() { # <preamble>: puts it before the diff of a's patch
  { printf '%s\n' "$1"; cat pkg/testdata/mutants/a.patch; } >"$tmp/preamble.patch"
  mv "$tmp/preamble.patch" pkg/testdata/mutants/a.patch
}
mutant_repo a
regression_patch $'Mutant-Package: ./pkg\nMutant-Run: ^TestA$'
patch_check "a regression mutant that applies" 0 "all 1 mutant patches apply"
mutant_repo a
regression_patch 'Mutant-Package: ./pkg'
echo 'Mutant-Run: ^TestA$' >>pkg/testdata/mutants/a.patch # after the diff, where it does not count
patch_check "a regression mutant that names no test" 1 "STALE pkg/testdata/mutants/a.patch" "has no Mutant-Run line"
mutant_repo
printf 'package pkg\n' >pkg/new.go
{
  printf 'Mutant-Package: ./pkg\nMutant-Run: ^TestA$\n'
  git diff --no-index -- /dev/null pkg/new.go || true
} >pkg/testdata/mutants/adds.patch
rm pkg/new.go
patch_check "a regression mutant that adds a file" 1 "STALE pkg/testdata/mutants/adds.patch" "adds, removes or renames a file"

exit "$fails"
