#!/usr/bin/env bash
# Nightly chain-integrity run on Stack A (multinode stack in chaos-test's layout: 3 teranodes,
# 2 SV nodes, BSV Broadcaster, merkle-service, wallet, chaos-test orchestrator).
#
#   phase 1  chain integrity: steady load, then the same load through faults; each ends with
#            chain_audit (every height on every node) and proof_audit (every wallet tx's merkle
#            path checked on every node). Runs under blaster load when a blaster is available.
#   phase 2  broadcaster end-to-end suite
#   phase 3  chaos-test's scenario library
#   phase 4  block assembly: suites/ba-nightly.txt on its own stack, nodes on BA_NODE_PROFILE;
#            not in the default phases (about two hours, and the image is built with the
#            failpoints tag, which phases 1-3 should not test)
#
# Writes everything to data/nightly/<run>/ (junit.xml, summary.md, run records, container
# logs, diagnostics) and exits non-zero only for failures not listed in
# suites/known-failures.txt. Runs the same locally and in .github/workflows.
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
CTL="$SCRIPT_DIR/chaosctl.sh"
MULTINODE="$REPO_ROOT/compose/multinode.sh"
SUITES="$SCRIPT_DIR/suites"

usage() {
  cat <<'EOF'
Usage: compose/chaostest/nightly.sh [options]
  --phases 1,2,3    phases to run (default 1,2,3; 4 is the block-assembly suite)
  --quick           short phase 1 only (about 15 minutes): a smoke run of the whole pipeline
  --no-build        use the existing teranode:latest and orchestrator images
  --cover           build teranode:latest coverage-instrumented and report per-service Go
                    coverage of the run (coverage/coverage.md); COVER_UNIT_PROFILE=<file>
                    adds unit-test columns (a profile from the same commit)
  --keep            leave the stack up at the end
  --previous DIR    an earlier run's output directory, to report what changed
  --out DIR         output root (default data/nightly)
  --dry-run         print what would run and exit
EOF
}

phases="1,2,3" quick=false build=true cover=false keep=false dry=false previous="" out_root="$REPO_ROOT/data/nightly"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --phases) phases="${2:?}"; shift ;;
    --quick) quick=true; phases=1 ;;
    --no-build) build=false ;;
    --cover) cover=true ;;
    --keep) keep=true ;;
    --previous) previous="${2:?}"; shift ;;
    --out) out_root="${2:?}"; shift ;;
    --dry-run) dry=true ;;
    -h|--help) usage; exit 0 ;;
    *) echo "error: unknown option $1" >&2; usage >&2; exit 2 ;;
  esac
  shift
done

# Phase 1 lengths: full nightly vs --quick.
if $quick; then
  integrity_params=(--param phaseSeconds=60 --param calmSeconds=60 --param faultSeconds=45)
else
  integrity_params=(--param phaseSeconds=480 --param calmSeconds=240 --param faultSeconds=120)
fi
# Time boxes (seconds) per phase; a phase over its box is stopped and reported.
box_1=4200 box_2=2100 box_3=2700 box_4=9000
# Phase 4's node settings: node 1 on main's new block-assembly paths, node 2 on lanes at
# shadow-strict, node 3 the default slow path (see compose/cmd/gennodes/nodeprofiles.go).
ba_node_profile="${BA_NODE_PROFILE:-1=ba-newarch,2=ba-disk+ba-lanes-cap,3=ba-bounded}"
$quick && box_1=1800
blaster=false
if [[ -n "${BLASTER_BIN:-}" || -d "$REPO_ROOT/../teranode-coinbase" ]]; then blaster=true; fi

note() { echo "-- $*"; }
has_phase() { [[ ",$phases," == *",$1,"* ]]; }

if $dry; then
  note "phases: $phases (quick=$quick, build=$build, cover=$cover, keep=$keep, blaster=$blaster)"
  has_phase 1 && note "phase 1: scenario run --suite chain-integrity-nightly --reset ${integrity_params[*]}$($blaster && echo ' --under-load default')  (box ${box_1}s)"
  has_phase 2 && note "phase 2: scenario run --suite broadcaster-e2e --reset  (box ${box_2}s)"
  has_phase 3 && note "phase 3: scenario run --suite chaos-library --reset; svnode-dust-policy after a 110-block pre-mine  (box ${box_3}s)"
  has_phase 4 && note "phase 4: stack up a --node-profile $ba_node_profile; scenario run --suite ba-nightly --reset  (box ${box_4}s; image built with failpoints)"
  exit 0
fi

mkdir -p "$out_root"
lock="$out_root/.lock"
if ! mkdir "$lock" 2>/dev/null; then
  echo "error: another nightly run holds $lock (remove it if that run is gone)" >&2
  exit 1
fi
run_id="$(date -u +%Y%m%d-%H%M%S)-$(git -C "$REPO_ROOT" rev-parse --short HEAD 2>/dev/null || echo nogit)"
OUT="$out_root/$run_id"
mkdir -p "$OUT/runs" "$OUT/orchestrator-runs" "$OUT/logs"
start_marker="$OUT/.start"
# chaosctl saves each scenario's container logs here before the next reset.
export CHAOSCTL_LOG_DIR="$OUT/logs/scenarios"
# With --cover, chaosctl points every node's GOCOVERDIR here and flushes it before each reset.
if $cover; then
  export TERANODE_COVER_DIR="$OUT/cover"
  mkdir -p "$TERANODE_COVER_DIR"
fi
touch "$start_marker"
started_at="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

cleanup() {
  $CTL blast stop >/dev/null 2>&1 || true
  if ! $keep; then $CTL stack down a >"$OUT/teardown.log" 2>&1 || true; fi
  rm -rf "$lock"
}
trap cleanup EXIT

# run_boxed <seconds> <log> <cmd...> runs a command with a time limit (no coreutils timeout on
# macOS). Returns the command's status, or 124 when the box ran out.
run_boxed() {
  local secs="$1" log="$2"
  shift 2
  "$@" >>"$log" 2>&1 &
  local pid=$!
  ( sleep "$secs"; echo "-- time box of ${secs}s ran out" >>"$log"; pkill -TERM -P "$pid"; kill -TERM "$pid" ) 2>/dev/null &
  local watcher=$!
  wait "$pid"
  local st=$?
  if kill -0 "$watcher" 2>/dev/null; then
    pkill -P "$watcher" 2>/dev/null
    kill "$watcher" 2>/dev/null
    wait "$watcher" 2>/dev/null
  else
    st=124
  fi
  return "$st"
}

# collect <phase> copies the run records written since the phase began.
collect() {
  local phase="$1" marker="$2" f
  mkdir -p "$OUT/runs/phase$phase"
  for f in "$REPO_ROOT"/data/chaosctl/runs/*.json; do
    [[ -f "$f" && "$f" -nt "$marker" ]] && cp "$f" "$OUT/runs/phase$phase/"
  done
  for f in "$REPO_ROOT"/data/multinode-chaostest/data/runs/*.json; do
    [[ -f "$f" && "$f" -nt "$marker" ]] && cp "$f" "$OUT/orchestrator-runs/"
  done
}

# expect <phase> <scenario id>... and expect_suite <phase> <suite> record what a phase is meant to
# run, parsed as chaosctl parses a suite, so the report can fail a scenario that never ran: a phase
# can exit before it writes a run record (a reset or funding failure, a scenario not loaded).
expect() {
  local n="$1"
  shift
  printf "$n %s\n" "$@" >>"$OUT/expected.txt"
}
expect_suite() {
  local n="$1" line
  while read -r line; do
    line="${line%%#*}"
    line="${line//[[:space:]]/}"
    [[ -n "$line" ]] && expect "$n" "$line"
  done <"$SUITES/$2.txt"
}

declare -a phase_status=()
phase() {
  local n="$1" box="$2"
  shift 2
  local marker="$OUT/.phase$n" log="$OUT/phase$n.log"
  touch "$marker"
  note "phase $n: $*"
  run_boxed "$box" "$log" "$@"
  local st=$?
  $CTL blast stop >>"$log" 2>&1 || true
  collect "$n" "$marker"
  phase_status+=("$n=$st")
  note "phase $n exited $st (log: $log)"
}

# --- metadata and build -------------------------------------------------------------------------
{
  echo "{"
  echo "  \"run\": \"$run_id\", \"startedAt\": \"$started_at\", \"quick\": $quick, \"phases\": \"$phases\","
  echo "  \"teranode\": \"$(git -C "$REPO_ROOT" rev-parse HEAD 2>/dev/null)\","
  echo "  \"teranodeSubject\": $(git -C "$REPO_ROOT" log -1 --format=%s 2>/dev/null | python3 -I -c 'import json,sys; print(json.dumps(sys.stdin.read().strip()))'),"
  echo "  \"host\": \"$(uname -s) $(uname -m), $(getconf _NPROCESSORS_ONLN) CPUs, $(( $(sysctl -n hw.memsize 2>/dev/null || awk '/MemTotal/{print $2 * 1024}' /proc/meminfo) / 1073741824 )) GB\","
  echo "  \"chaosTest\": \"$(git -C "${CHAOS_TEST_DIR:-$REPO_ROOT/../chaos-test}" rev-parse HEAD 2>/dev/null)\","
  echo "  \"blaster\": $blaster, \"cover\": $cover"
  echo "}"
} >"$OUT/meta.json"

if $build; then
  note "building teranode:latest and the orchestrator image"
  # A plain docker build, as the Makefile's chain-integrity targets do: 'multinode.sh build'
  # needs a stack that 'up' has generated, which a fresh runner does not have.
  # Phase 4's scenarios arm failpoints, which only a failpoints build has.
  tags=()
  $cover && tags+=(coverflush)
  has_phase 4 && tags+=(failpoints)
  cover_args=()
  $cover && cover_args=(--build-arg "COVER_FLAGS=-cover -covermode=atomic -coverpkg=github.com/bsv-blockchain/teranode/...")
  ((${#tags[@]})) && cover_args+=(--build-arg "EXTRA_BUILD_TAGS=$(IFS=,; echo "${tags[*]}")")
  if ! { docker build -t teranode:latest ${cover_args[@]+"${cover_args[@]}"} "$REPO_ROOT" && "$MULTINODE" sim build; } >"$OUT/build.log" 2>&1; then
    echo "error: build failed; see $OUT/build.log" >&2
    python3 -I "$SCRIPT_DIR/nightly_report.py" "$OUT" "$SUITES/known-failures.txt" "$previous" --error "build failed" || true
    exit 1
  fi
fi

if $cover && [[ "$(docker image inspect -f '{{index .Config.Labels "org.bsv.teranode.cover-flags"}}' teranode:latest 2>/dev/null)" != *-cover* ]]; then
  echo "warning: --cover but teranode:latest is not coverage-instrumented (built with --no-build?); no coverage will be collected" >&2
fi

# The broadcaster runs from a floating tag; without a pull a runner keeps whatever it cached
# first. merkle-service and the wallet are pinned by digest or version.
broadcaster_image="${ARCADE_IMAGE:-ghcr.io/bsv-blockchain/broadcaster:latest}"
note "pulling $broadcaster_image"
if ! docker pull -q "$broadcaster_image" >"$OUT/pull.log" 2>&1; then
  echo "warning: pull of $broadcaster_image failed, using the cached image; see $OUT/pull.log" >&2
fi

note "bringing up Stack A on a new chain"
$CTL stack down a >"$OUT/stack-up.log" 2>&1 || true
# With phase 4 alone, the first stack is already phase 4's.
stack_args=()
ba_restack=true
if ! has_phase 1 && ! has_phase 2 && ! has_phase 3; then
  stack_args=(--node-profile "$ba_node_profile")
  ba_restack=false
fi
if ! $CTL stack up a ${stack_args[@]+"${stack_args[@]}"} >>"$OUT/stack-up.log" 2>&1; then
  echo "error: stack up failed; see $OUT/stack-up.log" >&2
  python3 -I "$SCRIPT_DIR/nightly_report.py" "$OUT" "$SUITES/known-failures.txt" "$previous" --error "stack up failed" || true
  exit 1
fi
for img in "$broadcaster_image" teranode:latest chaos-orchestrator:multinode; do
  echo "$img $(docker image inspect -f '{{.Id}}' "$img" 2>/dev/null)"
done >"$OUT/images.txt"
docker inspect -f '{{.Config.Image}} {{.Image}}' merkle-service-multinode >>"$OUT/images.txt" 2>/dev/null || true
# Every container of the stack and its image, for the summary's stack table.
docker ps --format '{{.Names}}\t{{.Image}}' | grep -E -- '-multinode$' | sort >"$OUT/containers.tsv" || true

# --- phases ---------------------------------------------------------------------------------------
if has_phase 1; then
  load=()
  $blaster && load=(--under-load default)
  expect_suite 1 chain-integrity-nightly
  phase 1 "$box_1" "$CTL" scenario run --suite chain-integrity-nightly --reset "${integrity_params[@]}" ${load[@]+"${load[@]}"}
fi
if has_phase 2; then
  expect_suite 2 broadcaster-e2e
  phase 2 "$box_2" "$CTL" scenario run --suite broadcaster-e2e --reset
fi
if has_phase 3; then
  expect_suite 3 chaos-library
  expect 3 svnode-dust-policy
  phase 3 "$box_3" bash -c '"$1" scenario run --suite chaos-library --reset; a=$?
    "$1" stack reset && "$2" generate 1,110 && "$1" scenario run svnode-dust-policy; b=$?
    exit $((a || b))' _ "$CTL" "$MULTINODE"
fi
if has_phase 4; then
  # Its own stack: the node profiles change settings, so the stack is generated again.
  expect_suite 4 ba-nightly
  phase 4 "$box_4" bash -c 'if $3; then "$1" stack down a; "$1" stack up a --node-profile "$2" || exit 1; fi
    "$1" scenario run --suite ba-nightly --reset' _ "$CTL" "$ba_node_profile" "$ba_restack"
fi

# --- evidence ---------------------------------------------------------------------------------------
note "collecting logs and diagnostics"
since="$(date -u -r "$start_marker" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -d "@$(stat -c %Y "$start_marker")" +%Y-%m-%dT%H:%M:%SZ)"
for c in $(docker ps -a --filter name=-multinode --format '{{.Names}}'); do
  docker logs --since "$since" "$c" 2>&1 | gzip >"$OUT/logs/$c.log.gz"
done
cp "$REPO_ROOT"/data/chaosctl/blast.log "$OUT/" 2>/dev/null || true
diag="$REPO_ROOT/.claude/skills/debug-teranode-docker/scripts/teranode-diag-docker.sh"
[[ -x "$diag" ]] && "$diag" --quick >"$OUT/diagnostics.txt" 2>&1
for g in block subtree subtree-worker callback; do
  docker exec kafka-shared-multinode rpk group describe "merkle-service-$g" 2>&1
done >"$OUT/merkle-groups.txt" 2>&1 || true
printf '%s\n' "${phase_status[@]}" >"$OUT/phases.txt"
if $cover; then
  note "coverage: flushing counters and writing $OUT/coverage"
  unit_args=()
  [[ -n "${COVER_UNIT_PROFILE:-}" ]] && unit_args=(--unit "$COVER_UNIT_PROFILE")
  { "$SCRIPT_DIR/coverage.sh" flush &&
    "$SCRIPT_DIR/coverage.sh" report --dir "$OUT/cover" --out "$OUT/coverage" ${unit_args[@]+"${unit_args[@]}"}; } >"$OUT/coverage.log" 2>&1 ||
    echo "warning: coverage report failed; see $OUT/coverage.log" >&2
fi

python3 -I "$SCRIPT_DIR/nightly_report.py" "$OUT" "$SUITES/known-failures.txt" "$previous"
st=$?
note "results: $OUT (summary.md, junit.xml)"
exit "$st"
