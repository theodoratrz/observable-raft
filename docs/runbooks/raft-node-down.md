# RaftNodeDown

**Meaning:** Prometheus has not been able to scrape one Raft node for over 1
minute. Not an SLO alert (ticket): with 3 nodes, losing one does not stop
writes. Losing a second one does (**C2**), so it should be looked at soon.

## Triage (read-only)

1. Is the pod running?
   ```bash
   kubectl -n raft-system get pods -o wide
   kubectl -n raft-system describe pod raft-cluster-N | tail -20
   ```
   - Not running / restarting → **C1**. Read `kubectl logs --previous`.
   - Running and Ready → Prometheus cannot reach its metrics port: a network
     problem between Prometheus and the pod. If Raft traffic is also blocked
     that is **C3**; check peer RPC errors from the other nodes:
     ```promql
     sum by (instance, peer) (rate(raft_peer_rpc_errors_total[1m]))
     ```
2. Does the cluster still have a leader?
   ```promql
   raft:sli_leader_available
   ```
   If not, follow [raft-leader-availability.md](raft-leader-availability.md).

Causes, signals and mitigations: [causes.md](causes.md).
