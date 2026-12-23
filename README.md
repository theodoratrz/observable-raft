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
  for clients. Each peer has its own sender task, so peer RPCs run
  concurrently. Every peer RPC has a 250ms deadline (connect included,
  200ms connect timeout). A peer's channel is replaced after a failed RPC
  or after 3 deadline expiries in a row, and HTTP/2 keepalive (1s) closes
  half-open connections (`src/client.rs`, `src/main.rs`).
- **Check-quorum**: a leader that has not heard from a majority within
  600ms steps down, so writes stop waiting on a cut-off leader
  (`src/node/mod.rs`). Pre-vote is not implemented; see
  [Known limitations](docs/known-limitations.md).
- **Observability**: every node exposes on `/metrics` (Prometheus text format)
  election counters (`raft_elections_won`, `raft_votes_received`,
  `raft_check_quorum_step_downs`), `raft_current_term`, `raft_is_leader`,
  `raft_leader_known`, `raft_leader_id`, `raft_commit_index`,
  `raft_last_log_index`, write counters and latency
  (`raft_proposals_total{result}`, `raft_propose_duration_seconds`),
  per-peer RPC latency and errors (`raft_peer_rpc_duration_seconds`,
  `raft_peer_rpc_errors_total`), and storage latency
  (`raft_storage_sync_seconds` for each append/truncate/term write,
  `raft_fsync_seconds` for the fsync call alone). Election timeouts and
  step-downs are logged with the timeout drawn. A Grafana dashboard is auto-provisioned
  from `grafana-dashboard.json` via ConfigMap.
- **Deployment**: the same 19-object stack expressed two ways: raw
  manifests in `k8s/*.yaml` (14 objects) plus 5 ConfigMaps built from
  `monitoring/` by `scripts/deploy-k3s.sh`, and a Terraform module in
  `terraform/` (19 resources, `hashicorp/kubernetes` provider). The
  Terraform raft Service does not set `publishNotReadyAddresses`, so
  Terraform has drifted from the manifests since Fix D (a known gap, not
  changed; see [DEPLOYMENT.md](DEPLOYMENT.md)). All measurements used the
  manifests.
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
terraform plan     # 19 resources; drifted from k8s/ since Fix D (see DEPLOYMENT.md)
```

`terraform apply` requires either destroying the kubectl-managed stack first
or importing existing resources into state — see `DEPLOYMENT.md`.

## Verifying it

```bash
cargo test                              # unit tests, 3 three-node gRPC cluster tests, 4 transport tests
cd python_client && python3 -m unittest -v test_loadgen && cd ..   # load generator, incl. failover
python3 -m unittest -v monitoring/test_alert_sink.py scripts/test_chaos_analyze.py scripts/test_prom_window.py scripts/test_k8s_manifests.py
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

## Chaos results

Seven faults, injected under 50 writes/s of open-loop load while the
client, the servers and Prometheus record what happens. Every number below
comes from a saved run in `results/chaos/`; the analysis, fix by fix, is in
[docs/results.md](docs/results.md) and the costs and gaps in
[docs/known-limitations.md](docs/known-limitations.md).

Each run: 60s of load, the fault, 60s more after it ends (network faults
last 30s), 7,500 writes with a 2s client deadline each. The faults, all in
`scripts/chaos.sh`:

| Scenario | Fault |
|---|---|
| kill-follower / kill-leader | SIGKILL the container; the kubelet restarts it, data volume kept |
| partition-follower / partition-leader | drop all traffic between the node and both peers (iptables) for 30s |
| slow-follower / slow-leader | add 200ms to every packet the node sends (tc netem) for 30s |
| quorum-loss | scale the StatefulSet to 1 for 30s, then back to 3 |

Environment: Apple M4 (10 cores, 16 GB), macOS 26.5, Docker Desktop VM with
10 CPUs and 7.7 GiB, k3d v5.9.0, k3s v1.35.5, one k3d node, raft pods
limited to 500m CPU and 128Mi, local-path volumes. Each run's
`load.env.json` records it.

### Before and after

Failed writes per run (r1 / r2 / r3, out of 7,500) and client write p99.
"First build" is set `prefix`; "final" is the final set on the last build.

| Scenario | First build: failed | First build: p99 | Final: failed | Final: p99 |
|---|---|---|---|---|
| kill-follower | 0 / 5 / 5 | 10 / 13 / 14 ms | 0 / 0 / 0 | 9 / 10 / 9 ms |
| kill-leader | 0 / 0 / 0 | 13 / 13 / 12 ms | 0 / 0 / 0 | 15 / 17 / 13 ms |
| partition-follower | 1,729 / 2,646 / 2,546 | 855 / 13 / 1,022 ms | 1 / 0 / 0 | 12 / 14 / 12 ms |
| partition-leader | 2,623 / 2,624 / 2,629 | 13 / 12 / 12 ms | 31 / 29 / 30 | 13 / 12 / 13 ms |
| slow-follower | 0 / 0 / 0 | 203 / 202 / 203 ms | 0 / 0 / 0 | 13 / 13 / 13 ms |
| slow-leader | 33 / 31 / 33 | 600 / 600 / 600 ms | 0 / 0 / 0 | 600 / 601 / 601 ms |
| quorum-loss | 3,012 / 2,271 / 2,334 | 1,099 / 33 / 969 ms | 1,429 / 1,415 / 1,673 | 801 / 804 / 807 ms |

p99 is over successful writes only, so a run that failed most writes
during the fault can show a low p99 (partition-follower prefix-r2).

### The fixes, in order

Each fix is its own commit with tests, and was measured before the next
one (sets and commits in [docs/results.md](docs/results.md)):

- **Fix A** (4639430, f74f499): a new random election timeout for every
  election; one sender task per peer and a 250ms deadline on every peer
  RPC. Peer RPCs used to go one at a time with no deadline, so one
  unreachable peer stalled the leader's heartbeats to the other.
- **Fix B** (117b93f): 200ms connect timeout; a new peer channel after a
  failed RPC.
- **Fix C** (960f7b1): drop a peer's channel after 3 deadline expiries in
  a row; HTTP/2 keepalive. Ended about 22s of failures after a leader
  partition healed.
- **Fix D** (32969e5): `publishNotReadyAddresses: true` on the headless
  Service, so a restarted pod is in DNS before it is Ready. Its peers
  could not reach it for about 14s and it set off election storms. The
  prediction, written before the runs, was no elections after a follower
  restart and p99 about 12ms. That held.
- **Fix E** (7b997d7, c3463f9): check-quorum on the leader; the load
  generator treats `server_timeout` as "leader unknown" and tries another
  node.

### Final set: all 21 runs

Frozen build: git 9d6ddd6 (clean), raft and loadgen images built from
c3463f9. One suite, 2026-12-22 00:13 to 03:00 UTC, 0 failed runs, 0
iCloud-evicted files before or after any run. "New leader at" is the first
election won after the fault, in seconds after it. "Leaderless" is from
Prometheus (1s resolution). The disk column is the
[disk sampler's](results/chaos/disk-final-20261222T001256Z.log) reading
nearest each run's start. The Docker VM stayed at 15% used throughout. The
full analyzer table (alerts, SLO windows, 6h burn, fsync) is in
[docs/results.md](docs/results.md#final-set-all-seven-scenarios-on-the-fix-e-build-set-final).

| Run (folder in `results/chaos/`) | Failed / sent | Failure reasons (client) | New leader at | Leaderless | p99 / max | Term growth | Check-quorum step-down | Mac disk free at start |
|---|---|---|---|---|---|---|---|---|
| `20261222T001302Z-kill-follower-final-r1` | 0 / 7500 | - | no election | 0 s | 9 / 52 ms | 0 | - | 44.9 GiB (00:12 UTC) |
| `20261222T002113Z-kill-follower-final-r2` | 0 / 7500 | - | no election | 0 s | 10 / 108 ms | 0 | - | 43.8 GiB (00:20 UTC) |
| `20261222T002923Z-kill-follower-final-r3` | 0 / 7500 | - | no election | 0 s | 9 / 29 ms | 0 | - | 42.8 GiB (00:28 UTC) |
| `20261222T003735Z-kill-leader-final-r1` | 0 / 7500 | - | +0.62s | 0 s | 15 / 579 ms | 1 | - | 42.9 GiB (00:37 UTC) |
| `20261222T004545Z-kill-leader-final-r2` | 0 / 7500 | - | +0.97s | 1 s | 17 / 900 ms | 2 | - | 42.8 GiB (00:46 UTC) |
| `20261222T005355Z-kill-leader-final-r3` | 0 / 7500 | - | +0.51s | 0 s | 13 / 457 ms | 1 | - | 42.7 GiB (00:54 UTC) |
| `20261222T010206Z-partition-follower-final-r1` | 1 / 7500 | 1 leadership_lost | +30.70s | 1 s | 12 / 74 ms | 59 | - | 42.8 GiB (01:02 UTC) |
| `20261222T011015Z-partition-follower-final-r2` | 0 / 7500 | - | +30.19s | 1 s | 14 / 49 ms | 60 | - | 42.8 GiB (01:10 UTC) |
| `20261222T011824Z-partition-follower-final-r3` | 0 / 7500 | - | +30.66s | 1 s | 12 / 70 ms | 62 | - | 42.7 GiB (01:18 UTC) |
| `20261222T012635Z-partition-leader-final-r1` | 31 / 7500 | 31 leadership_lost | +1.04s | 1 s | 13 / 73 ms | 61 | +1.07s | 42.7 GiB (01:27 UTC) |
| `20261222T013444Z-partition-leader-final-r2` | 29 / 7500 | 29 leadership_lost | +1.36s | 0 s | 12 / 67 ms | 59 | +1.41s | 42.7 GiB (01:35 UTC) |
| `20261222T014255Z-partition-leader-final-r3` | 30 / 7500 | 30 leadership_lost | +1.35s | 0 s | 13 / 96 ms | 62 | +1.38s | 42.7 GiB (01:43 UTC) |
| `20261222T015105Z-slow-follower-final-r1` | 0 / 7500 | - | no election | 0 s | 13 / 29 ms | 0 | - | 42.7 GiB (01:51 UTC) |
| `20261222T015915Z-slow-follower-final-r2` | 0 / 7500 | - | no election | 0 s | 13 / 36 ms | 0 | - | 42.7 GiB (01:59 UTC) |
| `20261222T020725Z-slow-follower-final-r3` | 0 / 7500 | - | no election | 0 s | 13 / 33 ms | 0 | - | 42.7 GiB (02:07 UTC) |
| `20261222T021536Z-slow-leader-final-r1` | 0 / 7500 | - | no election | 0 s | 600 / 645 ms | 0 | - | 42.7 GiB (02:15 UTC) |
| `20261222T022346Z-slow-leader-final-r2` | 0 / 7500 | - | no election | 0 s | 601 / 652 ms | 0 | - | 42.7 GiB (02:24 UTC) |
| `20261222T023156Z-slow-leader-final-r3` | 0 / 7500 | - | no election | 0 s | 601 / 651 ms | 0 | - | 42.7 GiB (02:32 UTC) |
| `20261222T024007Z-quorum-loss-final-r1` | 1429 / 7500 | 1216 client_deadline, 181 rpc_deadline, 31 leadership_lost, 1 rpc_cancelled | +31.46s | 34 s | 801 / 2001 ms | 68 | +1.55s | 42.6 GiB (02:40 UTC) |
| `20261222T024816Z-quorum-loss-final-r2` | 1415 / 7500 | 1202 client_deadline, 182 rpc_deadline, 31 leadership_lost | +31.24s | 32 s | 804 / 1964 ms | 66 | +1.60s | 42.7 GiB (02:48 UTC) |
| `20261222T025625Z-quorum-loss-final-r3` | 1673 / 7500 | 1461 client_deadline, 182 rpc_deadline, 30 leadership_lost | +36.37s | 37 s | 807 / 1990 ms | 80 | +1.56s | 42.6 GiB (02:56 UTC) |

No fsync took over 250ms in any of the 90 chaos runs.

### What is fixed (measured)

- A partitioned follower no longer stalls the cluster. Failed writes went
  from 1,729 to 2,646 per run to 0 or 1.
- A slow follower no longer slows writes. p99 went from about 203ms to 13ms.
- A restarted follower no longer sets off an election storm (Fix D). In
  the final set: 0 elections and 0 failed writes, even when the container
  took 23s to restart.
- A partitioned leader steps down by check-quorum 1.07 to 1.41s after the
  fault. Failed writes went from about 2,620 per run to 29 to 31, all
  `leadership_lost` writes it had accepted before stepping down.
- No failures after a partition heals (Fix C; there were about 22s of
  them on Fix B).

### What is still wrong

- **Slow leader**: with 200ms of delay on the leader, write p99 is 600ms
  for the whole fault and the latency SLO is broken. Raft does not replace
  a slow but live leader, and the 600ms check-quorum window is
  deliberately long enough to keep it (no step-down in 3 runs). No alert
  fired in the final set: 30s is too short to reach the burn-rate
  thresholds.
- **Quorum loss** is unavailable by design while 2 of 3 nodes are down:
  1,415 to 1,673 failed writes per run. Writes resumed at the first
  election after the restart (+31.2 to +36.4s). In r3, recovery waited
  about 5s for the leader to reconnect to the restarted node. That fits
  CoreDNS's 5s negative cache but is not proven.
- **The servers' write SLI misses most quorum-loss failures**: about 31
  failures counted per run against 1,415 to 1,673 on the client, because
  writes with no leader never become proposals. Leader availability
  covers the case; see [docs/slo.md](docs/slo.md).
- **Term growth (the cost of no pre-vote, raised by check-quorum)**: a
  node cut off from the majority keeps standing for election. Over a 30s
  partition the term grows by about 60 (partition-follower 59 to 62,
  partition-leader 59 to 62; it was 1 to 3 for partition-leader before
  check-quorum), and by 66 to 80 in quorum-loss. When the node returns,
  its higher term forces one more election. Pre-vote would prevent this
  and is not implemented. Evidence across all sets is in
  [docs/known-limitations.md](docs/known-limitations.md).
- **Client failover is unit-tested only.** The load generator's retry on
  another node after `server_timeout` (Fix E) never ran in a chaos run:
  `server_timeout_retries` was 0 in all 24 runs on the Fix E build,
  because check-quorum makes a cut-off leader step down before its 1s
  propose timeout.
- **Terraform** has drifted from the manifests since Fix D (above).
- Not measured: the saturation rate (load was 50 writes/s in every chaos
  run; the Phase 1 probes went to 200), and the Phase 1 fsync stalls of
  0.5 to 2.5s, which did not recur in Phase 2. One quorum-loss run had one
  `rpc_cancelled` failure, which was not investigated.

### Reproducing a run

On a k3d cluster deployed from this repo (`k3d cluster create raft`, then
`scripts/deploy-k3s.sh` at the commit you want to measure):

```bash
# Build and import the load generator image (runs 10s of load as a check)
scripts/run-load.sh --build --rate 50 --duration 10

# One run of one scenario; writes results/chaos/<UTC>-<scenario>-<label>/
scripts/chaos.sh partition-leader --label mytest
# defaults: --rate 50 --pre 60 --hold 30 --post 60 --delay-ms 200 --grace 30

# A set: every scenario 3 times, 5 minutes apart, quorum-loss last
scripts/chaos-suite.sh --set final
scripts/chaos-suite.sh --set fixE --only "partition-leader"

# Tables from saved runs (the committed analysis.json files)
python3 scripts/chaos_analyze.py table results/chaos/*-final-r*

# Raw files (pod logs, per-request events, Prometheus data)
for a in results/chaos/raw-*.tar.xz; do tar -xJf "$a" -C results/chaos; done
```

To reproduce a given set, deploy the raft image revision that
[docs/results.md](docs/results.md#result-sets-and-the-code-they-ran) lists
for it (`git checkout <rev> && scripts/deploy-k3s.sh`), and check the
`meta.json` of a new run against the saved one: it records the git commit,
whether the tree was dirty, and the raft and loadgen image revisions read
from the cluster. Every set started with no iCloud-evicted files in the
repo (macOS; the suite checks before each run). From set fixC on, each set
also started only after an hour with no term change, a leader at every 15s
sample and no firing alert. Run-to-run
numbers depend on the host; the environment of every run is in its
`load.env.json`.

## Diagnosis agent (Phase 3)

A language-model agent ([agent/](agent/)) that reads pods, pod logs, events
and Prometheus, plus its own copy of the runbooks, and names the cause of
an incident (C1 to C7, `none` or `unknown`) for a human to act on. It runs
as a ServiceAccount that has only `get` and `list` on pods, pods/log and
events, which is checked before every run. It has a hard $1 cost cap and
20 tool calls per run. Its diagnoses are scored mechanically against the
fault each chaos run recorded, and control runs on a healthy cluster count
false positives. Logs are untrusted input to the model; the read-only
access is what limits the damage if a log line ever steers it. The model
is configuration: Gemini (`gemini-4-hydrogen`) by default, or Claude
(`AGENT_PROVIDER=anthropic`), through one shared loop with one adapter per
provider.

**Status:** built and unit-tested (no network, no key). Its tools have been
run live against the cluster through an offline stand-in for the model.
**The evaluation has not run** on either provider, so there are no accuracy
numbers, and **the Alertmanager receiver is not connected** to
Alertmanager. Design, access, providers, the quota rule, scoring, prices
and commands:
[docs/agent.md](docs/agent.md).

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
docs/results.md          # chaos results, set by set, and the final set
docs/known-limitations.md
docs/agent.md            # Phase 3: read-only diagnosis agent, scoring, cost limits
agent/                   # the agent: RBAC, tools, model loop, harness, scoring, runbook copy
results/raw/             # Phase 1 load probes: raw output + environment
results/chaos/           # one folder per chaos run; raw-*.tar.xz holds pod logs and load events
terraform/               # Same stack as k8s/ but as Terraform HCL
scripts/deploy-k3s.sh    # Build image, import into k3d, apply manifests
scripts/chaos.sh         # one chaos run; chaos-suite.sh runs a set
scripts/chaos_analyze.py # per-run analysis and tables
scripts/run-load.sh      # in-cluster load generator Job
python_client/           # Async gRPC client, live monitor, propose CLI, load generator
entrypoint.sh            # Pod-ordinal → RAFT_NODE_ID + RAFT_PEERS
</pre>
## Notes

- **Local vs k3d modes** — `main.rs` picks based on `RAFT_NODE_ID`. Absent, it
  spins up three nodes in one process for `cargo run`. Present, it runs as one
  node addressed by `RAFT_PEERS`. `entrypoint.sh` bridges the two.
- **Randomized election timeouts** — 300–600ms range, essential to break
  symmetric candidacy across pods that start simultaneously.
- **Startup DNS**: the headless Service publishes pods before they are
  Ready (Fix D), so peers can reach a restarted pod as soon as it runs. A
  freshly restarted peer could still be unreachable for up to about 5s in
  some quorum-loss runs (see Chaos results).
- **Known limitations** (measured, not fixed): no pre-vote, a slow leader
  keeps its leadership, the client failover is unit-tested only, Terraform
  drift. Details: [docs/known-limitations.md](docs/known-limitations.md).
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

