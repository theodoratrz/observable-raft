# RaftWriteLatencyFastBurn / RaftWriteLatencySlowBurn

**SLO:** 99% of successful writes are answered within 50ms (server-side,
from receiving `Propose` to replying), over 30 days.
**Fast burn (page):** more than 14.4% of successful writes took over 50ms in
the last hour and the last 5 minutes. **Slow burn (ticket):** more than 6%
over 6 hours and 30 minutes.

## Impact

Writes succeed but slowly. Client deadlines shorter than the observed
latency turn slow writes into client-side failures.

## Triage (read-only)

1. How slow, and since when?
   ```promql
   histogram_quantile(0.99, sum by (le) (rate(raft_propose_duration_seconds_bucket{result="ok"}[1m])))
   histogram_quantile(0.50, sum by (le) (rate(raft_propose_duration_seconds_bucket{result="ok"}[1m])))
   ```
   - Only p99 up, p50 normal → occasional stalls: fsync (**C5**) or
     elections.
   - Everything up → step 2.
2. Where does the time go? A write waits for the leader's fsync, then for
   the first follower to append and fsync.
   ```promql
   histogram_quantile(0.99, sum by (instance, op, le) (rate(raft_storage_sync_seconds_bucket[1m])))
   histogram_quantile(0.99, sum by (instance, peer, le) (rate(raft_peer_rpc_duration_seconds_bucket{rpc="append_entries"}[1m])))
   ```
   - fsync p99 high on the leader or both followers → **C5**.
   - Peer RPC latency high from the leader to every follower (the leader is
     slow) → **C4**. High to one follower only: writes commit with the
     other one, so this is not the cause of high write latency.
3. Is it load?
   ```promql
   sum(rate(raft_proposals_total[1m]))
   ```
   Well above the 50-200 writes/s measured so far (the saturation rate
   has not been measured) → **C7**.

Causes, signals and mitigations: [causes.md](causes.md).
