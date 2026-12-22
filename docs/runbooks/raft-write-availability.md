# RaftWriteAvailabilityFastBurn / RaftWriteAvailabilitySlowBurn

**SLO:** 99.9% of writes that reach a leader commit (`PROPOSE_OK`) over 30
days. Failures are `PROPOSE_TIMEOUT` (no commit within 1s) and
`PROPOSE_LEADERSHIP_LOST` (the leader stepped down first). `NOT_LEADER`
redirects are not failures.
**Fast burn (page):** more than 1.44% of writes failed over the last hour and
the last 5 minutes. **Slow burn (ticket):** more than 0.6% over 6 hours and 30
minutes.

## Impact

Clients see failed writes whose outcome is unknown: the entry may still
commit later. Clients must retry idempotently.

## Blind spot

This SLI is measured by the server. Writes that never reach a node
(connection refused, pod gone mid-request, no leader to send to) are not
counted here. Check the leader-availability SLI alongside this one.

## Triage (read-only)

1. Which failure, and on which node?
   ```promql
   sum by (instance, result) (rate(raft_proposals_total[1m]))
   ```
   - `leadership_lost` → the leader changed while writes were in flight.
     Look for elections: go to the leader-availability runbook, step 3.
   - `timeout` with no elections → the leader cannot get a majority to
     acknowledge in time: step 2.
2. Can the leader reach a majority?
   ```promql
   sum by (instance, peer) (rate(raft_peer_rpc_errors_total[1m]))
   histogram_quantile(0.99, sum by (instance, peer, le) (rate(raft_peer_rpc_duration_seconds_bucket{rpc="append_entries"}[1m])))
   raft_commit_index
   raft_last_log_index
   ```
   - Errors to both followers → leader isolated (**C3**) or followers down
     (**C1/C2**).
   - High latency to the followers → **C4**.
   - Commit index stuck while the last log index grows → nothing is being
     acknowledged; check followers' fsync (**C5**).
3. Is it load?
   ```promql
   sum(rate(raft_proposals_total[1m]))
   ```
   Well above the 50-200 writes/s measured so far (the saturation rate
   has not been measured) → **C7**.

Causes, signals and mitigations: [causes.md](causes.md).
