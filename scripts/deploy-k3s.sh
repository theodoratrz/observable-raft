#!/bin/bash
set -euo pipefail

cd "$(dirname "$0")/.."

IMAGE_TAG="raft:latest"
NAMESPACE="raft-system"

echo "==> Building Docker image ($IMAGE_TAG)"
docker build -t "$IMAGE_TAG" .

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

echo "==> Applying manifests"
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/prometheus.yaml
kubectl apply -f k8s/grafana.yaml
kubectl apply -f k8s/raft-deployment.yaml
kubectl apply -f k8s/raft-service.yaml

echo "==> Loading Grafana dashboard JSON into a ConfigMap"
kubectl create configmap grafana-dashboards \
  --from-file=raft-cluster.json=grafana-dashboard.json \
  -n "$NAMESPACE" \
  --dry-run=client -o yaml | kubectl apply -f -

echo "==> Restarting Grafana so it picks up the dashboard ConfigMap"
kubectl rollout restart deployment/grafana -n "$NAMESPACE"

echo "==> Waiting for the raft StatefulSet to become ready"
kubectl rollout status statefulset/raft-cluster -n "$NAMESPACE" --timeout=120s

cat <<EOF

Done. Useful commands:
  kubectl -n $NAMESPACE get pods -w
  kubectl -n $NAMESPACE logs raft-cluster-0 -f
  kubectl -n $NAMESPACE port-forward svc/grafana 3000:3000     # http://localhost:3000 (admin/admin)
  kubectl -n $NAMESPACE port-forward svc/prometheus 9090:9090  # http://localhost:9090
  kubectl -n $NAMESPACE port-forward raft-cluster-0 50051:50051  # for the Python client
EOF
