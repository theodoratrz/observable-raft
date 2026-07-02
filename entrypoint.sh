#!/bin/sh
set -e

ORDINAL=$(echo "$HOSTNAME" | grep -o '[0-9]*$')
if [ -z "$ORDINAL" ]; then
  echo "entrypoint: no numeric pod ordinal in HOSTNAME=$HOSTNAME, running as-is"
  exec raft
fi

REPLICAS="${RAFT_REPLICAS:-3}"
SVC="${RAFT_SERVICE_NAME:-raft}"
STS="${RAFT_STATEFULSET_NAME:-raft-cluster}"
NS="${RAFT_NAMESPACE:-raft-system}"
PORT="${RAFT_PORT:-50051}"

export RAFT_NODE_ID=$((ORDINAL + 1))

PEERS=""
i=0
while [ "$i" -lt "$REPLICAS" ]; do
  ID=$((i + 1))
  ADDR="${STS}-${i}.${SVC}.${NS}.svc.cluster.local:${PORT}"
  if [ -z "$PEERS" ]; then
    PEERS="${ID}=${ADDR}"
  else
    PEERS="${PEERS},${ID}=${ADDR}"
  fi
  i=$((i + 1))
done

export RAFT_PEERS="$PEERS"
export RAFT_BIND_ADDR="0.0.0.0:${PORT}"
export RAFT_METRICS_ADDR="0.0.0.0:${RAFT_METRICS_PORT:-9090}"

echo "entrypoint: RAFT_NODE_ID=$RAFT_NODE_ID RAFT_PEERS=$RAFT_PEERS RAFT_BIND_ADDR=$RAFT_BIND_ADDR"

exec raft
