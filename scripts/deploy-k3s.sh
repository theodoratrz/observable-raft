#!/bin/bash
set -euo pipefail

cd "$(dirname "$0")/.."

IMAGE_TAG="raft:latest"
NAMESPACE="raft-system"

if [ "${SKIP_IMAGE_BUILD:-0}" = 1 ]; then
  echo "==> SKIP_IMAGE_BUILD=1: using the $IMAGE_TAG already in the cluster"
else
  echo "==> Building Docker image ($IMAGE_TAG)"
  # The revision label lets every run record which commit it measured.
  REVISION=$(git rev-parse HEAD)
  if [ -n "$(git status --porcelain --untracked-files=no)" ]; then REVISION="$REVISION-dirty"; fi
  docker build --label "org.opencontainers.image.revision=$REVISION" -t "$IMAGE_TAG" .

  if command -v k3s >/dev/null 2>&1; then
    echo "==> Importing image into k3s containerd"
    docker save "$IMAGE_TAG" | sudo k3s ctr images import -
  elif command -v k3d >/dev/null 2>&1; then
    CLUSTER_NAME="${K3D_CLUSTER_NAME:-raft}"
    echo "==> Importing image into k3d cluster '$CLUSTER_NAME'"
    k3d image import "$IMAGE_TAG" -c "$CLUSTER_NAME"
  else
    echo "Neither k3s nor k3d found on PATH. Install one of them first:" >&2
    echo "  k3s (Linux only):  curl -sfL https://get.k3s.io | sh -" >&2
    echo "  k3d (cross-platform, runs k3s in Docker): https://k3d.io" >&2
    exit 1
  fi
fi

# Creates or updates a ConfigMap from files: configmap NAME key=path ...
configmap() {
  local name="$1"; shift
  local args=()
  for f in "$@"; do args+=("--from-file=$f"); done
  kubectl create configmap "$name" "${args[@]}" -n "$NAMESPACE" \
    --dry-run=client -o yaml | kubectl apply -f -
}

echo "==> Applying manifests"
kubectl apply -f k8s/namespace.yaml

echo "==> Loading config files from monitoring/ and dashboards into ConfigMaps"
configmap prometheus-config prometheus.yml=monitoring/prometheus.yml
configmap prometheus-rules raft-slo.rules.yml=monitoring/rules/raft-slo.rules.yml
configmap alertmanager-config alertmanager.yml=monitoring/alertmanager.yml
configmap alert-sink-script alert_sink.py=monitoring/alert_sink.py
configmap grafana-dashboards \
  raft-cluster.json=grafana-dashboard.json \
  raft-slo.json=monitoring/grafana/raft-slo-dashboard.json

# The old inline Prometheus ConfigMap was replaced by prometheus-config above;
# the Deployment no longer mounts anything else.
kubectl apply -f k8s/prometheus.yaml
kubectl apply -f k8s/alertmanager.yaml
kubectl apply -f k8s/grafana.yaml
kubectl apply -f k8s/raft-deployment.yaml
kubectl apply -f k8s/raft-service.yaml

echo "==> Restarting monitoring so it picks up ConfigMap changes"
kubectl rollout restart deployment/prometheus deployment/alertmanager deployment/alert-sink deployment/grafana -n "$NAMESPACE"

if [ "${SKIP_IMAGE_BUILD:-0}" != 1 ]; then
  # Same tag, imagePullPolicy Never: without a restart the pods would keep
  # running the previous image.
  echo "==> Restarting the raft StatefulSet onto the new image"
  kubectl rollout restart statefulset/raft-cluster -n "$NAMESPACE"
fi

echo "==> Waiting for the raft StatefulSet to become ready"
kubectl rollout status statefulset/raft-cluster -n "$NAMESPACE" --timeout=120s


  # kubectl -n $NAMESPACE get pods -w
  # kubectl -n $NAMESPACE logs raft-cluster-0 -f
  # kubectl -n $NAMESPACE port-forward svc/grafana 3000:3000     # http://localhost:3000 (admin/admin)
  # kubectl -n $NAMESPACE port-forward svc/prometheus 9090:9090  # http://localhost:9090
  # kubectl -n $NAMESPACE port-forward raft-cluster-0 50051:50051  # for the Python client

