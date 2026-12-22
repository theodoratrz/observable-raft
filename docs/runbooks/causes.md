# Known causes

Stable IDs used by the runbooks, the incident agent and `docs/results.md`.
For each cause: what it is, the signals that identify it, how to confirm it
read-only, and what a human can do about it.

Metric names are per node (`instance` = `raft-cluster-N.raft:9090`, node
ID = N + 1). "Peer" labels on `raft_peer_rpc_*` are node IDs.

---

## C1: One node down

A single Raft pod is not running (deleted, crashed, OOM-killed, being
rescheduled). Three nodes tolerate one failure: writes continue once a
leader exists. If the lost node was the leader, there is a short leaderless
period while the others elect a new one.

**Signals**
- `up{job="raft"} == 0` for exactly one instance; `RaftNodeDown` after 1 minute.
- `kubectl get pods`: one pod not Ready, recently restarted, or missing.
- If it was the leader: `raft_elections_won` increases on another node.

**Confirm (read-only)**
```bash
kubectl -n raft-system get pods -o wide
kubectl -n raft-system describe pod raft-cluster-N     # Events: Killing, OOMKilled, BackOff
kubectl -n raft-system logs raft-cluster-N --previous  # last lines before it died
```
```promql
up{job="raft"}
changes(raft_current_term[10m])
```

**Mitigation (human)**
- If the StatefulSet is recreating it, wait; it restores its term, vote and
  log from its volume (`Restored persistent Raft state` in the log).
- If it crash-loops, read `--previous` logs. A storage error panic means the
  volume is failing: do **not** delete the PVC, which erases that node's log.

---

## C2: Quorum lost (two or more nodes down)

A majority cannot be formed, so no leader can be elected and no write can
commit. This is the outage the leader-availability SLO is about.

**Signals**
- `up{job="raft"} == 0` for two or more instances.
- `raft:sli_leader_available == 0` continuously.
- The surviving node logs `Candidate sending RequestVote` repeatedly and its
  `raft_current_term` keeps rising.

**Confirm (read-only)**
```bash
kubectl -n raft-system get pods -o wide
kubectl -n raft-system get events --sort-by=.lastTimestamp | tail -30
```
```promql
count(up{job="raft"} == 0)
raft_current_term
```

**Mitigation (human)**
- Bring nodes back one at a time; the cluster recovers as soon as two nodes
  are up and can reach each other.
- Do not delete PVCs or the namespace to "reset": committed writes live only
  on those volumes.

---

## C3: One node network-partitioned

A node is running but cannot exchange Raft RPCs with the others. If it was
the leader, the other two elect a new leader in a higher term; the isolated
node may keep believing it is leader (stale leader) until it hears the
higher term. If it was a follower, it keeps starting elections it cannot win
and its term climbs.

**Signals**
- All `up{job="raft"} == 1` *if* the partition only blocks Raft gRPC traffic
  (port 50051) and not metrics scrapes (port 9090). A partition that also
  blocks scrapes looks like C1 from Prometheus; distinguish with `kubectl
  get pods` (the pod is Running and Ready).
- `raft_peer_rpc_errors_total` rising on the *other* nodes for one peer, and
  on the isolated node for every peer.
- The isolated node: `raft_leader_known == 0` (follower) and
  `raft_current_term` rising, or `raft_is_leader == 1` at a lower term than
  the others (stale leader; two nodes report `raft_is_leader == 1`).

**Confirm (read-only)**
```promql
sum by (instance, peer) (rate(raft_peer_rpc_errors_total[1m]))
raft_current_term
raft_is_leader
```
```bash
kubectl -n raft-system get networkpolicy
```

**Mitigation (human)**
- Find and remove the cause of the partition (NetworkPolicy, CNI problem,
  node network). The cluster keeps serving writes through the majority.
- When the partition heals, the cut-off node (follower, or a leader that
  stepped down by check-quorum) has raised its term by about 60 over a 30s
  partition and forces one more election (no pre-vote in this
  implementation): expect one short leaderless period at heal time.

---

## C4: Slow network to one node

Packets to or from one node are delayed. Raft keeps working through the
majority. If the slow node is a follower, writes commit with the fast one:
in the final chaos set, 200ms of delay on a follower left write p99 at
13ms. If the slow node is the leader, every write waits for it: 200ms of
delay on the leader gave write p99 600ms, no elections and no failed
writes. Raft only replaces a leader that stops answering, so a slow leader
keeps its leadership (`docs/known-limitations.md`).

**Signals**
- `raft_peer_rpc_duration_seconds` p99 high for one peer on the other nodes,
  without (many) errors.
- Write latency (`raft_propose_duration_seconds`) up, error ratio flat.
- If replies take longer than the 600ms check-quorum window, the leader
  steps down (C6). 200ms of delay did not trigger it in any run.

**Confirm (read-only)**
```promql
histogram_quantile(0.99, sum by (instance, peer, le) (rate(raft_peer_rpc_duration_seconds_bucket[1m])))
histogram_quantile(0.99, sum by (le) (rate(raft_propose_duration_seconds_bucket{result="ok"}[1m])))
```
```bash
kubectl -n raft-system get pods -o wide        # which host each node is on
```

**Mitigation (human)**
- Find the source of the delay (host, CNI, a `tc` rule left behind). Moving
  leadership away from the slow node is not supported by this implementation
  (no leadership transfer); restarting the slow node moves leadership if it
  is the leader, at the cost of one election.

---

## C5: Disk fsync stalls

The node fsyncs its log and term/vote before answering. On this lab setup
(k3d on Docker Desktop, local-path volumes) most fsyncs take under 10ms but
occasional ones took 0.5-2.5s in the Phase 1 load probes (see
`docs/slo.md`). None of the 90 Phase 2 chaos runs had an fsync over 250ms
(`docs/results.md`), so how often this happens is not known. The
leader fsyncs while holding the node lock, so a long stall also stops its
heartbeats; followers time out (300-600ms) and elect a new leader.

**Signals**
- `raft_storage_sync_seconds` tail: observations above 0.25s.
- Elections (`raft_elections_won` increasing) with all nodes up and no peer
  RPC errors beforehand.
- Write failures with result `leadership_lost` or `timeout`.

**Confirm (read-only)**
```promql
sum by (instance, op) (increase(raft_storage_sync_seconds_count[10m]))
  - sum by (instance, op) (increase(raft_storage_sync_seconds_bucket{le="0.25"}[10m]))
histogram_quantile(0.999, sum by (instance, le) (rate(raft_storage_sync_seconds_bucket{op="append"}[5m])))
increase(raft_elections_won[10m])
```

**Mitigation (human)**
- Short term: reduce write load; check the host's disk (other heavy I/O on
  the Docker VM).
- Longer term (code changes, not done here): fsync outside the node lock,
  and an election timeout well above the disk's tail latency (etcd's default
  is 1000ms for a 100ms heartbeat).

---

## C6: Leader cut off from its followers

The leader cannot reach a majority (it is partitioned, or both followers
are down). Since Fix E (check-quorum, 7b997d7) it steps down, keeping its
term, when it has not heard an AppendEntries reply from a majority within
600ms. Writes in flight on it then fail with `leadership_lost`, and it
answers NOT_LEADER with no leader known. In the final chaos set it stepped
down 1.07 to 1.41s after a partition and about 1.56s after the other two
nodes were stopped (`docs/results.md`). Once cut off, it stands for
election over and over (no pre-vote), raising its term, and when it can
reach the others again its higher term forces one more election.

(Before Fix A, C6 was a leader whose send loop blocked on one unresponsive
peer, because peer RPCs were sent one at a time with no deadline. That
build is gone: every peer has its own sender task and every peer RPC has a
250ms deadline.)

**Signals**
- On the old leader: log line `Check-quorum: no majority heard, stepping
  down`, and `raft_check_quorum_step_downs` increases.
- Its `raft_current_term` then climbs by about two a second while the
  others keep a stable term (cut off), or every node lacks a leader (C2).
- A short burst of `leadership_lost` failures on the client side.

**Confirm (read-only)**
```promql
increase(raft_check_quorum_step_downs[10m])
raft_current_term
raft_is_leader
sum by (instance, peer) (rate(raft_peer_rpc_errors_total[1m]))
```
```bash
kubectl -n raft-system logs raft-cluster-N --since=15m | grep -E "Check-quorum|became leader"
```

**Mitigation (human)**
- Find what cuts the node off (C3 partition, C2 nodes down) and fix that.
  The remaining majority elects a leader by itself. Expect one more
  election when the cut-off node returns.

---

## C7: Write load above capacity

Writes arrive faster than the leader can append, fsync and replicate them.
Queues build up, latency rises, then proposals time out.

**Signals**
- `sum(rate(raft_proposals_total[1m]))` well above the rates measured so
  far. The saturation rate has not been measured. The only load points are
  the Phase 1 probes at 50, 100 and 200 writes/s (`docs/slo.md`) and the
  50 writes/s of the chaos runs.
- Write latency rising with request rate, no node down, no peer RPC errors.
- Container CPU at its limit (500m per Raft pod).

**Confirm (read-only)**
```promql
sum(rate(raft_proposals_total[1m]))
histogram_quantile(0.99, sum by (le) (rate(raft_propose_duration_seconds_bucket{result="ok"}[1m])))
```
```bash
kubectl -n raft-system top pods     # needs metrics-server (k3s ships it)
```

**Mitigation (human)**
- Shed or slow down clients. The cluster has no admission control.
- Raise the CPU limit in `k8s/raft-deployment.yaml` / `terraform` and
  re-measure. No capacity numbers exist yet. When measured, they
  will be for 500m.
