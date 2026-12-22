#!/bin/bash
# One chaos experiment against the k3d Raft cluster, under open-loop load.
#
# Usage:
#   scripts/chaos.sh <scenario> [--rate 50] [--pre 60] [--hold 30] [--post 60]
#                    [--delay-ms 200] [--grace 30] [--label NAME]
#
# Scenarios (target chosen at injection time):
#   kill-follower       SIGKILL a follower's container (crictl stop -t 0);
#                       the kubelet restarts it in place, data volume kept
#   kill-leader         same, on the leader
#   partition-leader    drop all traffic between the leader and both peers
#                       (iptables in the pod's network namespace) for --hold s
#   partition-follower  same, on a follower
#   slow-leader         add --delay-ms to every packet the leader sends
#                       (tc netem on eth0) for --hold s
#   slow-follower       same, on a follower
#   quorum-loss         scale the StatefulSet to 1 for --hold s, then back to 3.
#                       Leaves ~--hold s of leaderless time in the 30-day SLO
#                       windows; run it last.
#
# Timeline: load starts; after --pre s the fault is injected; network faults
# last --hold s; load continues until pre+hold+post; then --grace s more for
# alert evaluation and delivery before collecting.
#
# Every timestamp comes from the Docker VM's clock (the clock of pod logs,
# loadgen and Prometheus): kills run `date` and `crictl stop` in one
# `docker exec`; network faults print `date` from the ephemeral container.
#
# Safety: network faults remove themselves after --hold s inside the
# ephemeral container, even if this script dies. quorum-loss scales back to
# 3 from an EXIT trap.
#
# Writes results/chaos/<UTC timestamp>-<scenario>[-label]/:
#   meta.json        scenario, settings, target, leader before, inject/heal times
#   load.jsonl       loadgen output with --events; load.env.json
#   prom.json        server-side window report (scripts/prom_window.py)
#   alerts.json      everything the alert sink received
#   burn.json        SLO error ratios (5m/1h/6h) at injection and at the end
#   logs/            raft pod logs (current and previous container)
#   k8s-events.txt, pods-before.txt, pods-after.txt
#   analysis.json    scripts/chaos_analyze.py analyze <dir>
#   injected         empty marker, created when the fault is in place
# Needs: kubectl context on the k3d cluster, docker, python3, the
# raft-loadgen image imported (scripts/run-load.sh --build).
set -euo pipefail

cd "$(dirname "$0")/.."

NS="raft-system"
STS="raft-cluster"
NETSHOOT="nicolaka/netshoot:v0.13"
CLUSTER="${K3D_CLUSTER_NAME:-raft}"
PROM_PORT="${CHAOS_PROM_PORT:-19090}"
SINK_PORT="${CHAOS_SINK_PORT:-18080}"

SCENARIO="${1:-}"
case "$SCENARIO" in
  kill-follower|kill-leader|partition-leader|partition-follower|slow-leader|slow-follower|quorum-loss) shift ;;
  *) sed -n '2,24p' "$0" >&2; exit 2 ;;
esac

RATE=50
PRE=60
HOLD=30
POST=60
DELAY_MS=200
GRACE=30
LABEL=""
while [ $# -gt 0 ]; do
  case "$1" in
    --rate) RATE="$2"; shift 2 ;;
    --pre) PRE="$2"; shift 2 ;;
    --hold) HOLD="$2"; shift 2 ;;
    --post) POST="$2"; shift 2 ;;
    --delay-ms) DELAY_MS="$2"; shift 2 ;;
    --grace) GRACE="$2"; shift 2 ;;
    --label) LABEL="$2"; shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done

STAMP=$(date -u +%Y%m%dT%H%M%SZ)
DIR="results/chaos/$STAMP-$SCENARIO${LABEL:+-$LABEL}"
JOB="chaos-$(echo "$STAMP" | tr '[:upper:]' '[:lower:]')"
DEBUG_NAME="chaos-$(echo "$STAMP" | tr '[:upper:]' '[:lower:]')"
mkdir -p "$DIR/logs"
PROM="http://localhost:$PROM_PORT"
SINK="http://localhost:$SINK_PORT"

log() { echo "[$(date -u +%T)] $*" >&2; }

PIDS=()
SCALED_DOWN=0
cleanup() {
  if [ "$SCALED_DOWN" = 1 ]; then
    log "restoring $STS to 3 replicas"
    kubectl -n "$NS" scale sts "$STS" --replicas=3 >/dev/null || true
  fi
  for p in "${PIDS[@]+"${PIDS[@]}"}"; do kill "$p" 2>/dev/null || true; done
}
trap cleanup EXIT

# ---- preflight ---------------------------------------------------------
kubectl -n "$NS" port-forward svc/prometheus "$PROM_PORT:9090" >"$DIR/pf-prometheus.log" 2>&1 &
PIDS+=($!)
kubectl -n "$NS" port-forward svc/alert-sink "$SINK_PORT:8080" >"$DIR/pf-alert-sink.log" 2>&1 &
PIDS+=($!)
for _ in $(seq 1 50); do
  if curl -sf "$PROM/-/ready" >/dev/null && curl -sf "$SINK/healthz" >/dev/null; then break; fi
  sleep 0.2
done
curl -sf "$PROM/-/ready" >/dev/null || { echo "Prometheus not reachable on $PROM" >&2; exit 1; }
curl -sf "$SINK/healthz" >/dev/null || { echo "alert sink not reachable on $SINK" >&2; exit 1; }

READY=$(kubectl -n "$NS" get sts "$STS" -o jsonpath='{.status.readyReplicas}')
if [ "${READY:-0}" != 3 ]; then
  echo "need 3 ready Raft pods, have ${READY:-0}" >&2; exit 1
fi
# Steady state: one leader, and no leaderless second in the last 2 minutes.
python3 scripts/chaos_analyze.py steady --prometheus "$PROM" >&2

NODE=$(kubectl -n "$NS" get pod "$STS-0" -o jsonpath='{.spec.nodeName}')
vm_now() { docker exec "$NODE" date +%s.%N; }

case "$SCENARIO" in
  partition-*|slow-*)
    if ! docker exec "$NODE" crictl inspecti "$NETSHOOT" >/dev/null 2>&1; then
      log "importing $NETSHOOT into the cluster"
      docker pull -q "$NETSHOOT" >&2
      k3d image import "$NETSHOOT" -c "$CLUSTER" >&2
    fi ;;
esac

kubectl -n "$NS" get pods -o wide >"$DIR/pods-before.txt"
RUN_START=$(vm_now)

# ---- load ----------------------------------------------------------------
TOTAL=$((PRE + HOLD + POST))
log "load: $RATE/s for ${TOTAL}s (job $JOB); fault at +${PRE}s"
scripts/run-load.sh --rate "$RATE" --duration "$TOTAL" --label "chaos-$SCENARIO" \
  --out "$DIR/load" --job "$JOB" -- --events >"$DIR/run-load.out" 2>&1 &
LOAD_PID=$!
for _ in $(seq 1 120); do
  [ -n "$(kubectl -n "$NS" get pod -l "job-name=$JOB" -o name 2>/dev/null)" ] && break
  sleep 0.5
done
# Do not inject anything unless load is really running: a loadgen that
# exits at once (bad arguments, stale image) must stop the run here.
if ! kubectl -n "$NS" wait pod -l "job-name=$JOB" --for=condition=Ready --timeout=120s >/dev/null; then
  echo "loadgen pod never became ready; nothing injected" >&2
  kubectl -n "$NS" logs "job/$JOB" >&2 || true
  exit 1
fi
sleep 3
if [ "$(kubectl -n "$NS" get job "$JOB" -o jsonpath='{.status.failed}')" = 1 ]; then
  echo "loadgen exited at start; nothing injected" >&2
  kubectl -n "$NS" logs "job/$JOB" >&2 || true
  exit 1
fi
sleep "$((PRE - 3))"

# ---- inject ----------------------------------------------------------------
read -r LEADER LEADER_TERM < <(python3 scripts/chaos_analyze.py leader --prometheus "$PROM") || true
if [ -z "${LEADER:-}" ]; then echo "no leader at injection time" >&2; exit 1; fi
case "$SCENARIO" in
  *-leader) TARGET="$LEADER" ;;
  *-follower)
    # The lowest-numbered pod that is not the leader.
    TARGET=$(kubectl -n "$NS" get pods -l app=raft -o name | sed 's|pod/||' | sort | grep -vx "$LEADER" | head -1) ;;
  quorum-loss) TARGET="$STS-1,$STS-2" ;;
esac
log "leader before: $LEADER (term $LEADER_TERM); target: $TARGET"

INJECT=""
HEAL=""
# An empty marker file the moment the fault is in place, for tools that
# start work a fixed time after injection (agent/harness.py). The run's
# recorded inject time stays the one in meta.json.
mark_injected() { : >"$DIR/injected"; }
case "$SCENARIO" in
  kill-*)
    CID=$(kubectl -n "$NS" get pod "$TARGET" -o jsonpath='{.status.containerStatuses[?(@.name=="raft")].containerID}')
    CID="${CID#containerd://}"
    # -t 0: SIGKILL straight away, no SIGTERM, so the node gets no chance
    # to shut down cleanly (checked afterwards: no "Shutdown signal" line).
    OUT=$(docker exec "$NODE" sh -c "date +%s.%N; crictl stop -t 0 $CID >/dev/null; date +%s.%N")
    INJECT=$(echo "$OUT" | sed -n 1p)
    INJECT_DONE=$(echo "$OUT" | sed -n 2p)
    mark_injected
    log "killed $TARGET container ${CID:0:12}"
    sleep "$HOLD"
    ;;
  partition-*|slow-*)
    if [ "${SCENARIO%%-*}" = partition ]; then
      PEER_IPS=$(kubectl -n "$NS" get pods -l app=raft -o jsonpath='{range .items[*]}{.metadata.name} {.status.podIP}{"\n"}{end}' \
        | awk -v t="$TARGET" '$1 != t {print $2}')
      ADD=""; DEL=""
      for ip in $PEER_IPS; do
        ADD="$ADD iptables -I INPUT -s $ip -j DROP; iptables -I OUTPUT -d $ip -j DROP;"
        DEL="$DEL iptables -D INPUT -s $ip -j DROP; iptables -D OUTPUT -d $ip -j DROP;"
      done
    else
      ADD="tc qdisc add dev eth0 root netem delay ${DELAY_MS}ms;"
      DEL="tc qdisc del dev eth0 root;"
    fi
    # The container applies the fault, holds it, removes it, and prints
    # the VM-clock time of each step.
    SCRIPT="set -e; echo inject \$(date +%s.%N); $ADD echo applied \$(date +%s.%N); sleep $HOLD; echo heal \$(date +%s.%N); $DEL echo healed \$(date +%s.%N)"
    kubectl -n "$NS" debug "pod/$TARGET" --image="$NETSHOOT" --image-pull-policy=Never \
      --profile=netadmin --container="$DEBUG_NAME" -- sh -c "$SCRIPT" >/dev/null
    mark_injected
    log "fault on $TARGET: $([ "${SCENARIO%%-*}" = partition ] && echo "partitioned from $PEER_IPS" || echo "+${DELAY_MS}ms egress")"
    # Wait for the ephemeral container to finish (it self-heals).
    for _ in $(seq 1 $((HOLD * 2 + 120))); do
      STATE=$(kubectl -n "$NS" get pod "$TARGET" -o jsonpath="{.status.ephemeralContainerStatuses[?(@.name==\"$DEBUG_NAME\")].state.terminated.exitCode}")
      [ -n "$STATE" ] && break
      sleep 0.5
    done
    kubectl -n "$NS" logs "$TARGET" -c "$DEBUG_NAME" >"$DIR/fault.log"
    if [ "${STATE:-}" != 0 ]; then
      echo "fault container exited with '${STATE:-still running}'; see $DIR/fault.log" >&2; exit 1
    fi
    INJECT=$(awk '$1=="inject"{print $2}' "$DIR/fault.log")
    INJECT_DONE=$(awk '$1=="applied"{print $2}' "$DIR/fault.log")
    HEAL=$(awk '$1=="heal"{print $2}' "$DIR/fault.log")
    log "healed $TARGET"
    ;;
  quorum-loss)
    INJECT=$(vm_now)
    SCALED_DOWN=1
    kubectl -n "$NS" scale sts "$STS" --replicas=1 >/dev/null
    INJECT_DONE=$(vm_now)
    mark_injected
    log "scaled $STS to 1"
    sleep "$HOLD"
    HEAL=$(vm_now)
    kubectl -n "$NS" scale sts "$STS" --replicas=3 >/dev/null
    SCALED_DOWN=0
    log "scaled $STS back to 3"
    ;;
esac

# ---- wait for load, then let alerts evaluate --------------------------------
if ! wait "$LOAD_PID"; then
  echo "load run failed; see $DIR/run-load.out" >&2; exit 1
fi
log "load finished; waiting ${GRACE}s for alert evaluation and delivery"
sleep "$GRACE"

# ---- collect -------------------------------------------------------------
kubectl -n "$NS" get pods -o wide >"$DIR/pods-after.txt"
kubectl -n "$NS" get events --sort-by=.lastTimestamp >"$DIR/k8s-events.txt" || true
SINCE=$(python3 -c 'import sys, datetime; print(datetime.datetime.fromtimestamp(float(sys.argv[1]), datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))' "$RUN_START")
for pod in $(kubectl -n "$NS" get pods -l app=raft -o name | sed 's|pod/||'); do
  kubectl -n "$NS" logs "$pod" -c raft --timestamps --since-time="$SINCE" >"$DIR/logs/$pod.log" 2>/dev/null || true
  kubectl -n "$NS" logs "$pod" -c raft --timestamps --previous >"$DIR/logs/$pod.previous.log" 2>/dev/null || rm -f "$DIR/logs/$pod.previous.log"
done
curl -sf "$SINK/alerts" >"$DIR/alerts.json"
python3 scripts/prom_window.py --prometheus "$PROM" --loadgen "$DIR/load.jsonl" >"$DIR/prom.json"
# Error ratios already in the alert windows at injection (earlier runs count
# too) and at the end of the run.
python3 scripts/chaos_analyze.py context --prometheus "$PROM" --at "$INJECT" --at "$(vm_now)" >"$DIR/burn.json"

# Values go through the environment, not into the Python source, so
# multi-line or quoted output cannot break it.
image_label() {
  docker exec "$NODE" crictl inspecti "docker.io/library/$1:latest" 2>/dev/null | python3 -c '
import json, sys
d = json.load(sys.stdin)
print(d["status"]["id"] if sys.argv[1] == "id" else d["info"]["imageSpec"]["config"].get("Labels", {}).get("org.opencontainers.image.revision", ""))
' "$2" 2>/dev/null || true
}
M_SCENARIO="$SCENARIO" M_LABEL="$LABEL" M_TARGET="$TARGET" M_LEADER="$LEADER" M_LEADER_TERM="$LEADER_TERM" \
M_SETTINGS="{\"rate\": $RATE, \"pre_s\": $PRE, \"hold_s\": $HOLD, \"post_s\": $POST, \"delay_ms\": $DELAY_MS, \"grace_s\": $GRACE}" \
M_RUN_START="$RUN_START" M_INJECT="$INJECT" M_INJECT_DONE="$INJECT_DONE" M_HEAL="$HEAL" \
M_GIT_HEAD="$(git rev-parse HEAD)" M_GIT_STATUS="$(git status --porcelain --untracked-files=no)" \
M_RAFT_REV="$(image_label raft rev)" M_RAFT_ID="$(image_label raft id)" \
M_LOADGEN_REV="$(image_label raft-loadgen rev)" \
M_POD_IMAGES="$(kubectl -n "$NS" get pods -l app=raft -o jsonpath='{range .items[*]}{.metadata.name}={.status.containerStatuses[0].imageID} {end}')" \
M_SVC_NOT_READY="$(kubectl -n "$NS" get service raft -o jsonpath='{.spec.publishNotReadyAddresses}')" \
python3 - "$DIR/meta.json" <<'EOF'
import json, os, sys
e = os.environ
json.dump({
    "scenario": e["M_SCENARIO"],
    "label": e["M_LABEL"],
    "settings": json.loads(e["M_SETTINGS"]),
    "target": e["M_TARGET"],
    "leader_before": {"pod": e["M_LEADER"], "term": int(e["M_LEADER_TERM"])},
    "run_start": float(e["M_RUN_START"]),
    "inject": float(e["M_INJECT"]),
    "inject_done": float(e["M_INJECT_DONE"]),
    "heal": float(e["M_HEAL"]) if e["M_HEAL"] else None,
    "clock": "Docker VM (pod logs, loadgen, Prometheus)",
    "code": {
        "git_head": e["M_GIT_HEAD"],
        "git_dirty": bool(e["M_GIT_STATUS"]),
        "git_status": e["M_GIT_STATUS"].splitlines(),
        # Read from the images inside the cluster (what the pods run):
        # Docker reports the index digest and containerd the config digest,
        # so the local Docker image ID never matches.
        "raft_image_revision_in_cluster": e["M_RAFT_REV"],
        "raft_image_id_in_cluster": e["M_RAFT_ID"],
        "loadgen_image_revision_in_cluster": e["M_LOADGEN_REV"],
        "running_pod_image_ids": e["M_POD_IMAGES"].split(),
    },
    # As applied in the cluster, not as in k8s/raft-service.yaml.
    "raft_service_publish_not_ready_addresses": e["M_SVC_NOT_READY"] == "true",
}, open(sys.argv[1], "w"), indent=2)
EOF

python3 scripts/chaos_analyze.py analyze "$DIR" >"$DIR/analysis.json"
python3 scripts/chaos_analyze.py brief "$DIR/analysis.json"
echo "$DIR"
