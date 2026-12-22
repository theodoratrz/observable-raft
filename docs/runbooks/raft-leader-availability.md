# RaftLeaderAvailabilityFastBurn / RaftLeaderAvailabilitySlowBurn

**SLO:** a majority of nodes agree on a leader 99.9% of the time over 30 days
(budget: 43.2 minutes without a majority leader per 30 days).
**Fast burn (page):** no majority leader for more than 1.44% of the last hour
*and* of the last 5 minutes. At this rate the whole 30-day budget is gone in
about 2 days. In practice: a continuous outage of about 1 minute.
**Slow burn (ticket):** more than 0.6% of the last 6 hours and of the last 30
minutes; for example repeated short elections.

## Impact

While there is no majority leader no write can commit. Clients get
`PROPOSE_NOT_LEADER` without a leader hint, or connection errors.

## Triage (read-only)

1. Is there a leader right now?
   ```promql
   raft:sli_leader_available
   raft_is_leader
   raft_current_term
   raft_leader_known
   ```
   - Continuous 0 → ongoing outage; go to step 2.
   - Flapping 0/1 → repeated elections; go to step 3.
2. How many nodes are up and reachable?
   ```promql
   up{job="raft"}
   ```
   ```bash
   kubectl -n raft-system get pods -o wide
   ```
   - Two or more down → **C2** (quorum lost).
   - One down, and it was the leader → **C1**; a new leader appeared
     0.49 to 0.97s after the kill in all 12 kill-leader chaos runs.
   - All up → step 3.
3. Why are elections happening with nodes up?
   ```promql
   sum by (instance, peer) (rate(raft_peer_rpc_errors_total[1m]))
   histogram_quantile(0.99, sum by (instance, peer, le) (rate(raft_peer_rpc_duration_seconds_bucket[1m])))
   sum by (instance, op) (increase(raft_storage_sync_seconds_count[10m])) - sum by (instance, op) (increase(raft_storage_sync_seconds_bucket{le="0.25"}[10m]))
   increase(raft_elections_won[10m])
   ```
   - RPC errors to/from one node → **C3** (partition).
   - Peer RPC latency high for one node, few errors → **C4** (slow network).
   - fsync observations above 0.25s → **C5** (disk stalls).
   - `raft_check_quorum_step_downs` increased, or one node's term climbing
     while the others' is stable → **C6** (a node cut off from the
     majority).
4. Read the logs of the node(s) involved:
   ```bash
   kubectl -n raft-system logs raft-cluster-N --since=15m | grep -E "became leader|Candidate|Restored|panic"
   ```

Causes, signals and mitigations: [causes.md](causes.md).

## Mitigation

See the matching cause. General rules:
- Bring nodes back one at a time.
- Never delete the Raft PVCs or the namespace to recover: that erases
  committed writes.
- After the partition or outage ends, expect one more short election.

## Notes

- Resolution is 1 second (1s scrape, 1s rule). Elections shorter than about a
  second can fall between samples.
- Right after Prometheus restarts, windows hold less data than their nominal
  length, so ratios (and alerts) react faster than designed for a while.
