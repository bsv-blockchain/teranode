#!/usr/bin/env bash
# coverage.sh: which teranode code a chaos-stack run reached, per service.
#
# 1. Build a coverage-instrumented image (all services, one binary per node):
#      docker build -t teranode:cover \
#        --build-arg COVER_FLAGS="-cover -covermode=atomic -coverpkg=github.com/bsv-blockchain/teranode/..." \
#        --build-arg EXTRA_BUILD_TAGS=coverflush .
# 2. Run Stack A on it with a coverage directory:
#      export TERANODE_IMAGE=teranode:cover TERANODE_COVER_DIR=$PWD/data/cover
#      compose/chaostest/chaosctl.sh stack up a
#      compose/chaostest/chaosctl.sh scenario run ... / blast start ...
#      compose/chaostest/chaosctl.sh stack down a     # flushes counters first
# 3. Report:
#      compose/chaostest/coverage.sh report [--dir data/cover] [--out DIR] [--unit coverage.out]
#        [--base earlier/chaos.cover.out] [--area services/blockassembly]
#
# Every node, every restart and every --reset writes its own counter files;
# 'report' merges them all, so the result is the union over the run. The unit
# profile must come from the same commit as the image, or blocks will not line up.
#
#   coverage.sh flush      ask running Stack A nodes to write counters now
#   coverage.sh report     merge, then write chaos.cover.out, the per-service
#                          table (coverage.md), per-file CSV and HTML
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

die() { echo "error: $*" >&2; exit 1; }
note() { echo "-- $*"; }

flush() {
  local c tags sent=0
  for c in $(docker ps --format '{{.Names}}' | grep -E '^teranode[0-9]+-multinode$'); do
    tags=$(docker inspect -f '{{index .Config.Labels "org.bsv.teranode.build-tags"}}' "$c" 2>/dev/null)
    if [[ ",$tags," != *,coverflush,* ]]; then
      note "$c: image not built with coverflush, skipped"
      continue
    fi
    docker kill -s USR2 "$c" >/dev/null && sent=$((sent + 1))
  done
  [[ $sent -gt 0 ]] && sleep 3
  note "signalled $sent node(s)"
}

report() {
  local dir="${TERANODE_COVER_DIR:-$REPO_ROOT/data/cover}" out="" unit="" base="" area=""
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --dir) dir="$2"; shift ;;
      --out) out="$2"; shift ;;
      --unit) unit="$2"; shift ;;
      --base) base="$2"; shift ;;
      --area) area="$2"; shift ;;
      *) die "unknown argument: $1" ;;
    esac
    shift
  done
  out="${out:-$dir/report}"
  [[ -z "$unit" || -f "$unit" ]] || die "unit profile $unit not found"
  [[ -z "$base" || -f "$base" ]] || die "base profile $base not found"

  local -a inputs=()
  local d
  for d in "$dir"/teranode*; do
    compgen -G "$d/covcounters.*" >/dev/null && inputs+=("$d")
  done
  [[ ${#inputs[@]} -gt 0 ]] || die "no coverage counters under $dir/teranode*; was the image built with COVER_FLAGS and TERANODE_COVER_DIR set?"
  note "merging ${#inputs[@]} node dir(s): ${inputs[*]##*/}"

  rm -rf "$out" && mkdir -p "$out/merged"
  local joined
  joined=$(IFS=,; echo "${inputs[*]}")
  go tool covdata merge -i "$joined" -o "$out/merged"
  go tool covdata textfmt -i "$out/merged" -o "$out/chaos.cover.out"
  go tool covdata percent -i "$out/merged" >"$out/packages.txt"

  local -a uarg=()
  [[ -n "$unit" ]] && uarg=(--unit "$unit")
  [[ -n "$base" ]] && uarg+=(--base "$base")
  [[ -n "$area" ]] && uarg+=(--area "$area")
  {
    echo "# Chaos-stack coverage"
    echo
    echo "Nodes: ${inputs[*]##*/}. Statements compiled into teranode.run, generated *.pb.go excluded."
    [[ -n "$unit" ]] && echo "Unit profile: $unit."
    [[ -n "$base" ]] && echo "Gained: statements reached here and not in $base."
    echo
    python3 -I "$SCRIPT_DIR/coverage_report.py" "$out/chaos.cover.out" ${uarg[@]+"${uarg[@]}"} --files "$out/files.csv"
  } >"$out/coverage.md"
  (cd "$REPO_ROOT" && go tool cover -html="$out/chaos.cover.out" -o "$out/chaos.cover.html") ||
    note "html skipped (go tool cover needs the source tree at the image's commit)"

  cat "$out/coverage.md"
  note "wrote $out/{coverage.md,files.csv,packages.txt,chaos.cover.out,chaos.cover.html}"
}

cmd="${1:-}"
shift || true
case "$cmd" in
  flush) flush ;;
  report) report "$@" ;;
  *) sed -n '2,22p' "$0" | sed 's/^# \{0,1\}//'; exit 2 ;;
esac
