#!/bin/bash
# Runs every chaos scenario --runs times (default 3), labelled <set>-r1..rN,
# with a rest between runs, quorum-loss last.
#
# Usage:
#   scripts/chaos-suite.sh --set prefix [--runs 3] [--rest 300] [--only "kill-leader ..."] [-- chaos.sh args]
#
# Before each run:
#   - on macOS, any iCloud-evicted ("dataless") file in the repo is read so
#     it is downloaded first; the count before and after is logged, and the
#     count is checked again after the run (files evicted during it);
#   - waits up to 5 minutes for steady state (3 ready pods, one leader, no
#     leaderless second in 2 minutes); if it never comes, the suite stops.
# A run that fails is kept (its directory and exit code are logged) and the
# suite goes on; failed runs are reported, not dropped.
#
# Log: results/chaos/suite-<set>-<UTC timestamp>.log
set -euo pipefail

cd "$(dirname "$0")/.."

SET=""
RUNS=3
REST=300
ONLY=""
EXTRA=()
while [ $# -gt 0 ]; do
  case "$1" in
    --set) SET="$2"; shift 2 ;;
    --runs) RUNS="$2"; shift 2 ;;
    --rest) REST="$2"; shift 2 ;;
    --only) ONLY="$2"; shift 2 ;;
    --) shift; EXTRA=("$@"); break ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done
[ -n "$SET" ] || { sed -n '2,16p' "$0" >&2; exit 2; }

SCENARIOS="kill-follower kill-leader partition-follower partition-leader slow-follower slow-leader quorum-loss"
[ -n "$ONLY" ] && SCENARIOS="$ONLY"
# quorum-loss leaves leaderless time in the SLO windows: always last.
ORDERED=""
for s in $SCENARIOS; do [ "$s" != quorum-loss ] && ORDERED="$ORDERED $s"; done
case " $SCENARIOS " in *" quorum-loss "*) ORDERED="$ORDERED quorum-loss" ;; esac

mkdir -p results/chaos
LOG="results/chaos/suite-$SET-$(date -u +%Y%m%dT%H%M%SZ).log"
say() { echo "[$(date -u +%FT%TZ)] $*" | tee -a "$LOG" >&2; }

dataless_count() {
  if [ "$(uname)" = Darwin ]; then
    find . -flags +dataless 2>/dev/null | wc -l | tr -d ' '
  else
    echo 0
  fi
}

hydrate() {
  local n pass
  for pass in 1 2 3 4 5; do
    n=$(dataless_count)
    [ "$n" = 0 ] && { say "icloud: 0 evicted files"; return 0; }
    say "icloud: $n evicted files, reading them (pass $pass)"
    find . -flags +dataless -type f -print0 2>/dev/null | xargs -0 -n 50 cat >/dev/null 2>&1 || true
  done
  say "icloud: still $(dataless_count) evicted files after 5 passes"
}

wait_steady() {
  local _
  for _ in $(seq 1 30); do
    if python3 scripts/chaos_analyze.py steady --prometheus "http://localhost:${CHAOS_PROM_PORT:-19090}" >/dev/null 2>&1; then
      return 0
    fi
    sleep 10
  done
  return 1
}

# Prometheus port-forward for the steady-state checks between runs
# (chaos.sh opens its own on the same port only while it runs).
PF=""
start_pf() {
  kubectl -n raft-system port-forward svc/prometheus "${CHAOS_PROM_PORT:-19090}:9090" >/dev/null 2>&1 &
  PF=$!
  sleep 2
}
stop_pf() { [ -n "$PF" ] && kill "$PF" 2>/dev/null || true; PF=""; }
trap stop_pf EXIT

say "suite $SET: $RUNS runs of [$ORDERED ], rest ${REST}s, extra args: ${EXTRA[*]+"${EXTRA[*]}"}"
say "git HEAD $(git rev-parse HEAD), image revision in cluster $(docker exec k3d-"${K3D_CLUSTER_NAME:-raft}"-server-0 crictl inspecti docker.io/library/raft:latest 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin)["info"]["imageSpec"]["config"].get("Labels", {}).get("org.opencontainers.image.revision", "unknown"))')"

FIRST=1
FAILED=0
for scenario in $ORDERED; do
  for r in $(seq 1 "$RUNS"); do
    label="$SET-r$r"
    if [ "$FIRST" = 0 ]; then
      say "rest ${REST}s"
      sleep "$REST"
    fi
    FIRST=0
    hydrate
    start_pf
    if ! wait_steady; then
      stop_pf
      say "STOP: cluster not in steady state for 5 minutes before $scenario $label"
      kubectl -n raft-system get pods -o wide | tee -a "$LOG" >&2 || true
      exit 1
    fi
    stop_pf
    say "run $scenario $label"
    rc=0
    scripts/chaos.sh "$scenario" --label "$label" ${EXTRA[@]+"${EXTRA[@]}"} >>"$LOG" 2>&1 || rc=$?
    dir=$(find results/chaos -maxdepth 1 -type d -name "*-$scenario-$label" | sort | tail -1)
    after=$(dataless_count)
    if [ "$rc" = 0 ]; then
      say "ok $scenario $label -> $dir (evicted files after run: $after)"
    else
      FAILED=$((FAILED + 1))
      say "FAILED $scenario $label (exit $rc) -> ${dir:-no directory} (evicted files after run: $after)"
    fi
  done
done
say "suite $SET done: $FAILED failed run(s)"
