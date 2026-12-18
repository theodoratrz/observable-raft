#!/bin/bash
# Runs python_client/loadgen.py as a Kubernetes Job inside the cluster and
# saves its raw output plus the environment it ran in.
#
# Usage:
#   scripts/run-load.sh --rate 100 --duration 60 [--label baseline] [--build]
#                       [--out PREFIX] [--job NAME] [-- extra loadgen args]
#
# Writes (PREFIX defaults to results/raw/<UTC timestamp>-<label>):
#   PREFIX.jsonl     loadgen output (per-second lines, events, summary)
#   PREFIX.env.json  git revision, images, cluster and host resources
# Prints the summary line and the path of the result file.
set -euo pipefail

cd "$(dirname "$0")/.."

NS="raft-system"
IMAGE="raft-loadgen:latest"
RATE=""
DURATION=""
LABEL="run"
BUILD=0
OUT_PREFIX=""
JOB=""
EXTRA=()

while [ $# -gt 0 ]; do
  case "$1" in
    --rate) RATE="$2"; shift 2 ;;
    --duration) DURATION="$2"; shift 2 ;;
    --label) LABEL="$2"; shift 2 ;;
    --build) BUILD=1; shift ;;
    --out) OUT_PREFIX="$2"; shift 2 ;;
    --job) JOB="$2"; shift 2 ;;
    --) shift; EXTRA=("$@"); break ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done
if [ -z "$RATE" ] || [ -z "$DURATION" ]; then
  echo "usage: $0 --rate R --duration SECONDS [--label NAME] [--build] [-- loadgen args]" >&2
  exit 2
fi

if [ "$BUILD" = 1 ]; then
  echo "==> Building $IMAGE" >&2
  REVISION=$(git rev-parse HEAD)
  if [ -n "$(git status --porcelain --untracked-files=no -- python_client)" ]; then REVISION="$REVISION-dirty"; fi
  docker build -q --label "org.opencontainers.image.revision=$REVISION" -t "$IMAGE" python_client >&2
  k3d image import "$IMAGE" -c "${K3D_CLUSTER_NAME:-raft}" >&2
fi

STAMP=$(date -u +%Y%m%dT%H%M%SZ)
JOB="${JOB:-loadgen-$(echo "$STAMP" | tr '[:upper:]' '[:lower:]')}"
OUT_PREFIX="${OUT_PREFIX:-results/raw/$STAMP-$LABEL}"
OUT="$OUT_PREFIX.jsonl"
ENV_OUT="$OUT_PREFIX.env.json"
mkdir -p "$(dirname "$OUT_PREFIX")"

ARGS_JSON=$(python3 -c '
import json, sys
rate, duration, *extra = sys.argv[1:]
nodes = [f"{i+1}=raft-cluster-{i}.raft.raft-system.svc.cluster.local:50051" for i in range(3)]
print(json.dumps(["--nodes", *nodes, "--rate", rate, "--duration", duration, *extra]))
' "$RATE" "$DURATION" "${EXTRA[@]+"${EXTRA[@]}"}")

kubectl apply -f - >/dev/null <<EOF
apiVersion: batch/v1
kind: Job
metadata:
  name: $JOB
  namespace: $NS
  labels: {app: loadgen}
spec:
  backoffLimit: 0
  ttlSecondsAfterFinished: 600
  template:
    metadata:
      labels: {app: loadgen}
    spec:
      restartPolicy: Never
      containers:
      - name: loadgen
        image: $IMAGE
        imagePullPolicy: Never
        args: $ARGS_JSON
        resources:
          requests: {cpu: "1", memory: "128Mi"}
          limits: {cpu: "2", memory: "512Mi"}
EOF

echo "==> Job $JOB: rate=$RATE/s duration=${DURATION}s" >&2
TIMEOUT=$(python3 -c "import math,sys; print(math.ceil(float(sys.argv[1])) + 180)" "$DURATION")
if ! kubectl -n "$NS" wait --for=condition=complete "job/$JOB" --timeout="${TIMEOUT}s" >/dev/null 2>&1; then
  echo "Job $JOB did not complete; its logs:" >&2
  kubectl -n "$NS" logs "job/$JOB" >&2 || true
  exit 1
fi
kubectl -n "$NS" logs "job/$JOB" >"$OUT"

python3 - "$ENV_OUT" "$JOB" <<'PYEOF'
import json, platform, subprocess, sys

def sh(cmd):
    try:
        return subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=30).stdout.strip()
    except Exception as e:  # recorded, not fatal
        return f"error: {e}"

out, job = sys.argv[1:]
env = {
    "git_revision": sh("git rev-parse HEAD"),
    "git_dirty": bool(sh("git status --porcelain --untracked-files=no")),
    "raft_image_id": sh("docker image inspect raft:latest --format '{{.Id}}'"),
    "loadgen_image_id": sh("docker image inspect raft-loadgen:latest --format '{{.Id}}'"),
    "job": job,
    "k3d_version": sh("k3d version | head -1"),
    "k8s_server_version": sh("kubectl version -o json | python3 -c 'import json,sys; print(json.load(sys.stdin)[\"serverVersion\"][\"gitVersion\"])'"),
    "k8s_nodes": sh("kubectl get nodes -o jsonpath='{range .items[*]}{.metadata.name} cpu={.status.allocatable.cpu} mem={.status.allocatable.memory}{\"\\n\"}{end}'"),
    "raft_pod_resources": sh("kubectl -n raft-system get sts raft-cluster -o jsonpath='{.spec.template.spec.containers[0].resources}'"),
    "raft_pod_env": sh("kubectl -n raft-system get sts raft-cluster -o jsonpath='{.spec.template.spec.containers[0].env}'"),
    "docker_vm": sh("docker info --format 'cpus={{.NCPU}} mem_bytes={{.MemTotal}} kernel={{.KernelVersion}} os={{.OperatingSystem}}'"),
    "host_cpu": sh("sysctl -n machdep.cpu.brand_string") or platform.processor(),
    "host_cpus": sh("sysctl -n hw.ncpu"),
    "host_mem_bytes": sh("sysctl -n hw.memsize"),
    "host_os": platform.platform(),
    "other_running_containers": sh("docker ps --format '{{.Names}}' | grep -v '^k3d-' | tr '\\n' ' '"),
}
json.dump(env, open(out, "w"), indent=2)
PYEOF

tail -1 "$OUT"
echo "$OUT"
