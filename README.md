# Observable Raft

A Raft consensus implementation in Rust, deployed as a 3-node StatefulSet on
Kubernetes (k3d), instrumented with Prometheus, visualized in Grafana, and
observable via an async Python gRPC client.

Written to explore three things at once: distributed consensus, production-grade
observability, and infrastructure-as-code — end-to-end in one project rather
than as three unrelated demos.

<p align="center">
  <img src="docs/screenshots/grafana-dashboards.png" width="800" alt="Grafana dashboard showing current term, elections won, votes received, and heartbeats sent per node"/>
</p>

## What it does

- **Raft state machine**: leader election with randomized timeouts, log
  replication with commit on majority acknowledgement (only for entries from
  the leader's own term, Raft §5.4.2), conflict truncation, and follower
  catch-up. Pure state machine in `src/node/`, no network I/O; RPC transport
  lives in `src/server.rs` / `src/client.rs`.
- **Durable state**: `currentTerm`, `votedFor` and the log are fsync'd to
  `RAFT_DATA_DIR` before the node replies to any RPC (`src/storage.rs`), so a
  restarted node keeps its vote and its entries. On Kubernetes each pod gets a
  PersistentVolumeClaim.
- **gRPC transport**: four RPCs defined in `src/raft.proto`.
  `RequestVoteRpc` and `AppendEntriesRpc` for the internal protocol;
  `GetStatus` (read-only) and `Propose` (write: returns once the entry is
  committed on a majority, or reports NOT_LEADER / TIMEOUT / LEADERSHIP_LOST)
  for clients.
- **Observability**: every node exposes on `/metrics` (Prometheus text format)
  election counters, `raft_current_term`, `raft_is_leader`,
  `raft_leader_known`, `raft_commit_index`, write counters and latency
  (`raft_proposals_total{result}`, `raft_propose_duration_seconds`),
  per-peer RPC latency and errors, and fsync latency
  (`raft_storage_sync_seconds`). A Grafana dashboard is auto-provisioned
  from `grafana-dashboard.json` via ConfigMap.
- **Deployment** — same 11-resource stack expressed two ways: raw manifests in
  `k8s/*.yaml` (applied by `scripts/deploy-k3s.sh`) and a Terraform module in
  `terraform/` using the `hashicorp/kubernetes` provider.
- **Async Python client** — `python_client/monitor.py` polls every node's
  `GetStatus` concurrently with `asyncio.gather`, rendering a live status
  table with `rich`.

## Architecture
<pre>
┌───────────────────────────────────────────────┐
│                    k3d cluster                │
│                                               │
│  ┌───────────┐  ┌───────────┐  ┌───────────┐  │
│  │raft-cluster│  │raft-cluster│ │raft-cluster│ │
│  │    -0     │◄─┤    -1     │◄─┤    -2     │  │
│  │  (Rust)   ├─►│  (Rust)   ├─►│  (Rust)   │  │
│  └─────┬─────┘  └─────┬─────┘  └─────┬─────┘  │
│        │/metrics      │/metrics      │/metrics│
│        └──────────────┴──────────────┘        │
│                       │                       │
│                 ┌─────▼──────┐                │
│                 │ Prometheus │                │
│                 └─────┬──────┘                │
│                       │                       │
│                 ┌─────▼──────┐                │
│                 │  Grafana   │                │
│                 └─────┬──────┘                │
└───────────────────────┼───────────────────────┘
                        │ NodePort 30300
                        │
                  ┌────▼────┐
                  │ Browser │
                  └─────────┘
</pre>

Each Raft node runs as one pod in a StatefulSet. Pods discover each other via a
headless Service (`raft-cluster-<N>.raft.raft-system.svc.cluster.local`) — see
`entrypoint.sh`, which derives `RAFT_NODE_ID` from the pod ordinal and builds
`RAFT_PEERS` from the Service DNS.

## Running it

### Local (no cluster required)

Runs a 3-node cluster in one process on `127.0.0.1:50051-50053`. Good for
iterating.

```bash
cargo run
```

In-memory by default. To persist state across restarts:

```bash
RAFT_DATA_DIR=./data cargo run     # node N stores into ./data/node-N
```

In another terminal:

```bash
curl -s localhost:9090/metrics
```

### Python client

```bash
cd python_client
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
./generate.sh                # regenerates gRPC stubs from ../src/raft.proto
python3 monitor.py
```

<p align="center">
  <img src="docs/screenshots/monitor.png" width="700" alt="Live monitor table showing all three nodes, one leader, two followers, agreeing on the same leader"/>
</p>

The concurrency is real:

```python
async def get_cluster_status(self) -> list[NodeStatus]:
    return await asyncio.gather(*(c.get_status() for c in self.clients))
```

Three `GetStatus` calls in flight simultaneously; wall time bounded by the
slowest node (or the 1s per-call timeout), not the sum of them.

### k3d deployment

```bash
brew install k3d
k3d cluster create raft
./scripts/deploy-k3s.sh
```

The script builds the image, imports it into k3d's containerd (`docker build`'s
cache isn't visible to k3d otherwise), applies all manifests, and loads
`grafana-dashboard.json` into a ConfigMap.

Access:

```bash
kubectl -n raft-system port-forward svc/grafana 3000:3000       # admin/admin
kubectl -n raft-system port-forward svc/prometheus 9090:9090
kubectl -n raft-system port-forward raft-cluster-0 50051:50051  # for python_client/monitor.py
```

Verify the cluster is healthy:

```bash
kubectl -n raft-system get pods
kubectl -n raft-system logs raft-cluster-0 | head -3
```

The first log line should read
`entrypoint: RAFT_NODE_ID=1 RAFT_PEERS=1=raft-cluster-0.raft...`.

### Terraform

Same stack as `k8s/*.yaml`, expressed as native `kubernetes_*` resources
against the `hashicorp/kubernetes` provider. Manages the K8s objects on top
of an already-running cluster; doesn't provision k3d or build the image.

```bash
cd terraform
terraform init
terraform plan     # 11 resources, no drift from k8s manifests
```

`terraform apply` requires either destroying the kubectl-managed stack first
or importing existing resources into state — see `DEPLOYMENT.md`.

## Verifying it

```bash
cargo test                              # unit tests + two 3-node gRPC cluster tests
./scripts/verify-persistence.sh follower 50   # against k3d: delete a follower pod,
./scripts/verify-persistence.sh leader 50     # check it restores its term and log
```

`verify-persistence.sh` writes COUNT entries through the leader, records the
victim pod's term and last log index, deletes the pod, and checks the
`Restored persistent Raft state` line the recreated pod logs. Needs the
Python venv from the section above.

Writes from the command line (follows NOT_LEADER hints to the leader):

```bash
kubectl -n raft-system port-forward pod/raft-cluster-0 50061:50051 &   # likewise -1 → 50062, -2 → 50063
cd python_client && python3 propose.py --nodes 1=127.0.0.1:50061 2=127.0.0.1:50062 3=127.0.0.1:50063 --count 10
```

## SLOs, alerting and load

Three SLOs (leader availability 99.9%, write availability 99.9%, 99% of
writes within 50 ms; 30-day window) with multi-window burn-rate alerts,
routed through Alertmanager to an in-cluster webhook sink. Definitions,
reasoning and caveats: [docs/slo.md](docs/slo.md). Runbooks:
[docs/runbooks/](docs/runbooks/). Grafana dashboard: **Raft SLOs**.

```bash
# Alert rule unit tests and config checks (also run in CI)
docker run --rm -v "$PWD/monitoring:/m:ro" --entrypoint promtool prom/prometheus:v3.5.0 test rules /m/rules/raft-slo.rules.test.yml

# Load generator, run as a Job inside the cluster (open loop, fixed rate).
# Raw output and the environment it ran in go to results/raw/.
./scripts/run-load.sh --build --rate 50 --duration 600 --label baseline-50rps
```

Monitoring config lives in `monitoring/` and is loaded into ConfigMaps by
`scripts/deploy-k3s.sh` (and read with `file()` by Terraform), so what CI
tests is what is deployed. `SKIP_IMAGE_BUILD=1 ./scripts/deploy-k3s.sh`
redeploys config without rebuilding the Raft image.

## Layout

<pre>
src/
├── main.rs              # dual-mode entrypoint (local 3-node cluster / single node per process)
├── raft.proto           # RequestVoteRpc, AppendEntriesRpc, GetStatus, Propose
├── node/
│   ├── mod.rs           # Raft state machine — pure, no I/O
│   ├── election.rs      # VoteState / majority tracking
│   └── replication.rs   # per-follower next_index / match_index
├── log.rs               # the log (in memory, optionally backed by storage.rs)
├── storage.rs           # fsync'd term/vote file and append-only log file
├── server.rs            # tonic gRPC service impl
├── client.rs            # gRPC client wrapper
├── metrics.rs           # RaftMetrics registry
└── metrics_server.rs    # hyper HTTP server for /metrics
k8s/                     # StatefulSet, Services, Prometheus, Alertmanager, alert-sink, Grafana
monitoring/              # prometheus.yml, SLO rules + promtool tests, alertmanager.yml, alert sink, SLO dashboard
docs/slo.md              # SLIs, SLOs, burn-rate alerting
docs/runbooks/           # one runbook per alert + shared cause catalogue
results/raw/             # raw load-test output + environment of each run
terraform/               # Same stack as k8s/ but as Terraform HCL
scripts/deploy-k3s.sh    # Build image, import into k3d, apply manifests
python_client/           # Async gRPC client, live monitor, propose CLI, load generator
entrypoint.sh            # Pod-ordinal → RAFT_NODE_ID + RAFT_PEERS
</pre>
## Notes

- **Local vs k3d modes** — `main.rs` picks based on `RAFT_NODE_ID`. Absent, it
  spins up three nodes in one process for `cargo run`. Present, it runs as one
  node addressed by `RAFT_PEERS`. `entrypoint.sh` bridges the two.
- **Randomized election timeouts** — 300–600ms range, essential to break
  symmetric candidacy across pods that start simultaneously.
- **Startup jitter**: during pod startup, DNS may not resolve for a few
  seconds, causing brief bursts of failed elections in the logs before a
  leader is elected cleanly.
- **Known limitation: peer RPCs have no deadline and are sent one peer at a
  time** (`spawn_ticker` in `main.rs`). One slow or unreachable peer can delay
  heartbeats to every other peer. Left in place deliberately so its effect
  can be measured under fault injection before it is fixed.
- **Not implemented**: snapshots/log compaction, membership changes, a state
  machine that applies committed commands (they are only replicated and
  committed), linearizable reads.
- **Storage caveats**: a corrupted record in the *middle* of the log file
  discards everything after it, not just that record (only a torn tail is
  expected after a crash). Storage I/O errors stop the process deliberately.

## Requirements

- Rust (stable), Docker, kubectl, k3d, Terraform (optional), Python 3.10+
- Image versions are pinned (`prom/prometheus:v3.5.0`, `grafana/grafana:12.1.1`,
  builder `rust:1.93-bookworm`) so a re-run deploys what produced the results.
- macOS or Linux — `entrypoint.sh` is POSIX sh; k3s itself is Linux-only,
  which is why k3d (k3s-in-Docker) is used on macOS

