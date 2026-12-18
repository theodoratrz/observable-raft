# Runbooks

One runbook per alert. Each one lists triage steps that only *read* state,
then a table of known causes with the signal that tells each apart, then
mitigations. Mitigations are for a human to carry out; the incident agent
(Phase 3) reads these runbooks but has read-only access and never acts.

| Alert | Severity | Runbook |
| --- | --- | --- |
| RaftLeaderAvailabilityFastBurn / SlowBurn | page / ticket | [raft-leader-availability.md](raft-leader-availability.md) |
| RaftWriteAvailabilityFastBurn / SlowBurn | page / ticket | [raft-write-availability.md](raft-write-availability.md) |
| RaftWriteLatencyFastBurn / SlowBurn | page / ticket | [raft-write-latency.md](raft-write-latency.md) |
| RaftNodeDown | ticket | [raft-node-down.md](raft-node-down.md) |

The causes are shared across alerts; they are defined once in
[causes.md](causes.md) with stable IDs (C1, C2, ...) so that runbooks, the
agent's output and the results in `docs/results.md` refer to the same thing.

## Access used by every runbook

```bash
kubectl -n raft-system port-forward svc/prometheus 9090:9090   # queries below
kubectl -n raft-system get pods -o wide
kubectl -n raft-system logs raft-cluster-N --since=15m
```

SLO dashboard: Grafana → "Raft SLOs" (`kubectl -n raft-system port-forward svc/grafana 3000:3000`).
