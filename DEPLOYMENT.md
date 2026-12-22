# Deployment

This project ships the **same Kubernetes stack expressed two ways**:

- `k8s/*.yaml` — raw manifests, applied by `scripts/deploy-k3s.sh`.
- `terraform/` — the same objects as native `kubernetes_*` resources on the
  `hashicorp/kubernetes` provider.

Both target an **already-running cluster** and both create the *same* 19
named objects: 14 from `k8s/*.yaml` (namespace `raft-system`, StatefulSet
`raft-cluster`, the `raft` Service, the Prometheus, Alertmanager, alert-sink
and Grafana Deployments and Services, the Prometheus PVC and two Grafana
ConfigMaps) plus 5 ConfigMaps that `scripts/deploy-k3s.sh` builds from the
files in `monitoring/` and the dashboards. Terraform declares the same 19.

**Known drift since Fix D:** `k8s/raft-service.yaml` sets
`publishNotReadyAddresses: true` on the headless `raft` Service, and
`terraform/raft.tf` does not set `publish_not_ready_addresses`. A cluster
built with Terraform therefore publishes a restarted pod in DNS only once it
is Ready, which caused the election storms measured before Fix D
(`docs/known-limitations.md`). Every measurement in `results/` was taken on
the kubectl path. The Terraform has not been changed.

The Phase 3 agent's ServiceAccount, Role and RoleBinding
(`agent/k8s/rbac.yaml`) are not part of either path or of the 19 objects:
apply them separately with `kubectl apply -f agent/k8s/rbac.yaml`
(`docs/agent.md`).

Pick **one** — running both against the same cluster will collide on those
names. Neither path provisions the cluster itself or builds the container
image; that is done separately (see [Building the image](#building-the-image)).

## Prerequisites

- A running Kubernetes cluster and a kubeconfig that reaches it. On macOS this
  is typically [k3d](https://k3d.io) (k3s-in-Docker); on Linux, k3s directly.
- `kubectl`, `docker`, and — for the Terraform path — `terraform >= 1.5`.

## Building the image

Terraform and the manifests both reference the image `raft:latest`, but neither
builds it. Build it and make it visible to the cluster's container runtime
first:

```bash
# Build
docker build -t raft:latest .

# Make it available to the cluster runtime:
#   k3d:
k3d image import raft:latest -c raft
#   k3s (Linux):
docker save raft:latest | sudo k3s ctr images import -
```

`scripts/deploy-k3s.sh` does this build-and-import step for you before applying
the manifests.

## Persistent state

Each Raft pod mounts a PersistentVolumeClaim (`raft-data-raft-cluster-N`,
1Gi, the cluster's default storage class) at `/data`, and the node fsyncs
its term, vote and log there. The claims outlive the pods: deleting a pod
keeps its state; `kubectl delete namespace raft-system` (or deleting the
PVCs) erases it.

`volumeClaimTemplates` cannot be changed on an existing StatefulSet. If you
deployed a version from before persistence was added, delete the StatefulSet
first (`kubectl -n raft-system delete statefulset raft-cluster`), then
re-run the deploy.

## Path A — kubectl manifests (quickest)

```bash
./scripts/deploy-k3s.sh
```

The script builds the image (labelled with the git commit), imports it into
the cluster runtime, builds the 5 ConfigMaps from `monitoring/` and the
dashboards, applies every manifest in `k8s/`, restarts Prometheus,
Alertmanager, the alert sink and Grafana so they pick up the ConfigMaps,
restarts the raft StatefulSet onto the new image (rolling, one pod at a
time; the Fix E deploy, the only one measured after Fix D, cost 3
elections for 3 pods), and waits for it to become ready. `SKIP_IMAGE_BUILD=1` skips the build and the raft restart.

## Path B — Terraform

Terraform manages the Kubernetes objects on top of a cluster that is already
running and an image that is already built and imported.

```bash
cd terraform
terraform init
terraform plan     # 19 resources; see the drift note above
terraform apply
```

Useful variables (all have working defaults in `variables.tf`):

| Variable | Default | Notes |
| --- | --- | --- |
| `kubeconfig_path` | `~/.kube/config` | k3s writes its own to `/etc/rancher/k3s/k3s.yaml` |
| `kube_context` | `null` | uses the current context when null |
| `namespace` | `raft-system` | |
| `raft_replicas` | `3` | one gRPC node per pod |
| `raft_image` | `raft:latest` | must already be present in the cluster runtime |
| `grafana_admin_password` | `admin` | override via `TF_VAR_grafana_admin_password` for anything beyond a local demo |
| `grafana_node_port` | `30300` | |

Override at apply time or in a `terraform.tfvars` file (git-ignored):

```bash
terraform apply -var 'raft_replicas=5' -var 'grafana_admin_password=…'
```

### Switching from kubectl-managed to Terraform-managed

Because both paths create the same named objects, Terraform's `apply` will fail
if the objects already exist from `kubectl apply` (Terraform doesn't own them in
its state). You have two options:

1. **Tear down the kubectl stack first**, then let Terraform recreate it:

   ```bash
   kubectl delete namespace raft-system   # removes everything in it
   cd terraform && terraform apply
   ```

2. **Import the existing objects into Terraform state** instead of recreating
   them, e.g.:

   ```bash
   terraform import kubernetes_namespace.raft raft-system
   terraform import kubernetes_stateful_set.raft raft-system/raft-cluster
   terraform import kubernetes_service.raft raft-system/raft
   # …repeat for the Prometheus/Grafana resources
   ```

## Accessing the stack

```bash
kubectl -n raft-system get pods
kubectl -n raft-system port-forward svc/grafana 3000:3000       # http://localhost:3000 (admin/admin)
kubectl -n raft-system port-forward svc/prometheus 9090:9090    # http://localhost:9090
kubectl -n raft-system port-forward raft-cluster-0 50051:50051  # for python_client/monitor.py
```

## Tearing down

```bash
# Path A
kubectl delete namespace raft-system

# Path B
cd terraform && terraform destroy
```
