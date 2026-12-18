#!/bin/bash
# Checks, against the running k3d/k3s cluster, that a Raft pod keeps its
# term and log across deletion:
#   1. writes COUNT entries through the leader,
#   2. records the victim pod's term and last log index,
#   3. deletes the pod and waits for the StatefulSet to recreate it,
#   4. checks the "Restored persistent Raft state" line it logs on start-up
#      reports at least that term and that many entries.
#
# Usage: scripts/verify-persistence.sh [follower|leader] [COUNT]
# Needs python_client/.venv set up (see python_client/README.md).
set -euo pipefail

cd "$(dirname "$0")/.."

ROLE="${1:-follower}"
COUNT="${2:-50}"
NS="raft-system"
PY="python_client/.venv/bin/python"
BASE_PORT=50061
NODES="1=127.0.0.1:50061 2=127.0.0.1:50062 3=127.0.0.1:50063"
ADDRS="127.0.0.1:50061 127.0.0.1:50062 127.0.0.1:50063"

if [ "$ROLE" != "follower" ] && [ "$ROLE" != "leader" ]; then
  echo "usage: $0 [follower|leader] [COUNT]" >&2
  exit 2
fi

declare -a PF_PIDS=()
start_port_forward() {
  local ordinal="$1"
  kubectl -n "$NS" port-forward "pod/raft-cluster-$ordinal" "$((BASE_PORT + ordinal)):50051" >/dev/null 2>&1 &
  PF_PIDS[ordinal]=$!
}
cleanup() {
  for pid in "${PF_PIDS[@]}"; do kill "$pid" 2>/dev/null || true; done
}
trap cleanup EXIT

for i in 0 1 2; do start_port_forward "$i"; done
sleep 2

status_json() {
  # shellcheck disable=SC2086 # ADDRS is a deliberate word list
  (cd python_client && ../"$PY" monitor.py --json --nodes $ADDRS)
}

echo "==> Writing $COUNT entries"
# shellcheck disable=SC2086
WRITE=$(cd python_client && ../"$PY" propose.py --nodes $NODES --count "$COUNT" --prefix "persist-$(date +%s)")
echo "    $WRITE"
LEADER_ID=$(echo "$WRITE" | "$PY" -c 'import json,sys; print(json.load(sys.stdin)["leader"])')

if [ "$ROLE" = "leader" ]; then
  VICTIM_ID="$LEADER_ID"
else
  VICTIM_ID=$(( LEADER_ID % 3 + 1 ))
fi
VICTIM_ORDINAL=$(( VICTIM_ID - 1 ))
VICTIM="raft-cluster-$VICTIM_ORDINAL"

# Give the last entries a moment to reach every follower.
sleep 1
BEFORE=$(status_json | "$PY" -c "import json,sys; s=[n for n in json.load(sys.stdin) if n['node_id']==$VICTIM_ID][0]; print(s['current_term'], s['last_log_index'])")
read -r TERM_BEFORE LOG_BEFORE <<<"$BEFORE"
echo "==> Victim $VICTIM (node $VICTIM_ID, $ROLE): term=$TERM_BEFORE last_log_index=$LOG_BEFORE"

echo "==> Deleting $VICTIM"
START=$(date +%s)
kubectl -n "$NS" delete pod "$VICTIM" --wait=true >/dev/null
# The StatefulSet controller recreates the pod object shortly after; wait for it.
until kubectl -n "$NS" get pod "$VICTIM" >/dev/null 2>&1; do sleep 0.5; done
kubectl -n "$NS" wait --for=condition=Ready "pod/$VICTIM" --timeout=120s >/dev/null
echo "    recreated and Ready after $(( $(date +%s) - START ))s"

POD_LOGS=$(kubectl -n "$NS" logs "$VICTIM")
RESTORED=$(grep -m1 "Restored persistent Raft state" <<<"$POD_LOGS" | sed 's/\x1b\[[0-9;]*m//g')
echo "    $RESTORED"
TERM_AFTER=$(echo "$RESTORED" | grep -o 'term=[0-9]*' | cut -d= -f2)
LOG_AFTER=$(echo "$RESTORED" | grep -o 'log_entries=[0-9]*' | cut -d= -f2)

if [ "$TERM_AFTER" -ge "$TERM_BEFORE" ] && [ "$LOG_AFTER" -ge "$LOG_BEFORE" ]; then
  echo "PASS: restored term=$TERM_AFTER (was $TERM_BEFORE), log_entries=$LOG_AFTER (was $LOG_BEFORE)"
else
  echo "FAIL: restored term=$TERM_AFTER (was $TERM_BEFORE), log_entries=$LOG_AFTER (was $LOG_BEFORE)"
  exit 1
fi
