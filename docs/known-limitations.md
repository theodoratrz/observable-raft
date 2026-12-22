# Known limitations

## A node that steps down keeps its old election timer

When a leader or candidate sees a higher term and steps down to follower,
it does not restart its election timer: the timer keeps running from when
it was last restarted (for a leader, when it won). So a node that steps
down can stand for election again almost at once. This matches a strict
reading of the Raft paper's Figure 2, which restarts a follower's timer
only on AppendEntries from the current leader or on granting a vote.
etcd raft and HashiCorp raft both start a fresh randomized timer on every
step-down (`becomeFollower` → `reset` in etcd; `runFollower` in HashiCorp).

It is not the cause of the election storms after a follower restart
(`docs/results.md`): those come from the restarted node raising the term
while its peers cannot resolve it. A fresh timer would make each gap in a
storm longer, not remove the storm. Behaviour is not changed; the timer
left at each step-down is logged ("Stepping down to follower",
`timer_remaining_ms`).

## No pre-vote: a node that cannot hear the leader raises the term

The nodes do not implement pre-vote (Raft thesis §9.6). Check-quorum was
added in Fix E (7b997d7). A node that stops hearing from the leader times out, increments its term and
asks for votes. When it can reach the others again, its higher term makes
the leader step down, even if that node cannot win (its log is behind) and
the old leader was healthy. Pre-vote is not implemented; this is the
evidence of what it costs. Term growth per run (highest term seen at the
end minus the leader's term at the start), from `results/chaos/`:

| Scenario | Set | Term growth, r1 / r2 / r3 | What raised it |
|---|---|---|---|
| kill-follower | prefix, hypothesis, fixA, fixB | 0 / 48 / 50, 0 / 59 / 45, 0 / 52 / 46, 0 / 50 / 56 | r2 and r3: the restarted follower, for the ~14s it was not in DNS (r1 restarted at once: no growth) |
| partition-follower | fixB | 63 / 146 / 102 | the partitioned follower, during the 30s fault and after the heal |
| partition-follower | fixD | 60 / 59 / 61 | the partitioned follower during the fault; one forced election at the heal (DNS gap closed, so no storm after it) |
| quorum-loss | prefix | 79 / 46 / 92 | the two restarted nodes while they were not in DNS |
| quorum-loss | fixB | 104 / 83 / 86 | the same |
| quorum-loss | fixD | 20 / 18 / 8 | a restarted node whose timer fired before the leader's first heartbeat (r1, r2: it deposed the leader); see `docs/results.md` |
| kill-follower | fixD | 0 / 0 / 0 | none: with the DNS gap closed the restarted follower heard the leader in time |
| kill-leader | every set | 1 / 1 / 1 | one ordinary election |
| partition-leader | fixC | 3 / 1 / 1 | one election (r1: one more after the heal, term +3); the cut-off leader stayed leader and did not stand |
| partition-leader | fixE | 61 / 58 / 59 | with check-quorum the cut-off leader steps down and then stands for election throughout the partition; one forced election at the heal |
| final (Fix E build) | kill-follower, slow-follower, slow-leader | 0 / 0 / 0 each | none |
| final (Fix E build) | kill-leader | 1 / 2 / 1 | one election (r2: one more candidacy round) |
| final (Fix E build) | partition-follower | 59 / 60 / 62 | the cut-off follower during the fault; one forced election at the heal |
| final (Fix E build) | partition-leader | 61 / 59 / 62 | the cut-off leader after its check-quorum step-down; one forced election at the heal |
| final (Fix E build) | quorum-loss | 68 / 66 / 80 | the lone leader after its check-quorum step-down, standing for election until the others came back; then the returning nodes |
| partition-follower | prefix | 3 / 2 / 2 | low only because the pre-fix node sent RPCs one at a time with no deadline, so the partitioned node blocked and stopped starting elections |

Rolling restarts for deploys do the same: the term went from 807 to 813
(hypothesis deploy), 917 to 1,065 (Fix A), 1,166 to 1,308 (Fix B) and
2,014 to 2,039 (Fix C and the timeout-logging build, two restarts) and
2,270 to 2,273 (Fix E).

In the kill-follower runs the leader was forced to step down 22 to 35
times per storm, and writes waited for a leader each time (see the
kill-follower latency section of `docs/results.md`).

Two causes add up here. One is in the cluster setup: the headless service
published a pod in DNS only once it was Ready, about 14s after a restart,
so the restarted node could reach its peers but they could not reach it.
Fix D (`publishNotReadyAddresses: true` on the service) removes that gap;
its runs (set fixD) measured term growth 0 / 0 / 0 in kill-follower. The other is in the protocol:
without pre-vote, any node that is cut off from the leader (a real
partition, not only DNS) still raises the term and disrupts the cluster
when it comes back. Fix D does not change that: partition-follower still
grew the term by about 60 per run on Fix D, and in quorum-loss a restarted
node whose timer fired before the leader's first heartbeat deposed the
leader in two of three runs.

Check-quorum adds to it. A leader cut off from the majority now steps
down, so it also stands for election until it can reach the others again.
On the final build, partition-leader grows the term by about 60 per run
(it was 1 to 3 on Fix C) and quorum-loss by 66 to 80 (8 to 20 on Fix D).
In exchange, partition-leader went from about 1,500 failed writes per run
to about 30. Pre-vote would stop the growth: a node would only raise its
term after learning that a majority would vote for it. It is not
implemented.

## Client failover after server_timeout is tested by unit tests only

Fix E's client half (`python_client/loadgen.py`: after `server_timeout`,
forget the leader and try the next node) has never run in a chaos run.
`server_timeout_retries` was 0 in all 24 runs on the Fix E build (fixE and
final), because check-quorum makes a cut-off leader step down before its
1s propose timeout. Its unit tests (`python_client/test_loadgen.py`) are
the only evidence that it works.

## A slow leader keeps its leadership

With 200ms of delay on the leader's traffic (slow-leader), write p99 is
600ms for as long as the fault lasts: the write latency SLO is broken, and
no failed write or election happens. Raft only replaces a leader that
stops answering, not one that is slow. Check-quorum does not trigger
either. Its window is the longest election timeout (600ms), chosen so that
a slow but working leader is kept, and the final set confirmed it (no
step-down in 3 runs). A 30s fault is also too short to reach the
burn-rate alert thresholds (no latency alert fired in the final set).

## A restarted node can wait about 5s to be reachable

In quorum-loss, the leader could not reconnect to a restarted peer for 4.6
to 5.0s after the peer was back (Fix D r1, r2; final r3), while in other
runs it took under 0.5s. Connect failures are logged at debug level, so
the cause is not in the logs. It fits CoreDNS's negative cache (kubernetes
plugin TTL 5s under `cache 30`): a "no such name" answer cached just before
the pod's record appeared would last up to 5s. This is not proven, and the
CoreDNS settings were not changed.

## Terraform has drifted from the manifests since Fix D

Fix D added `publishNotReadyAddresses: true` to the headless raft service
in `k8s/raft-service.yaml`. The Terraform equivalent (`terraform/raft.tf`)
does not set `publish_not_ready_addresses`. A cluster built with
Terraform therefore has the DNS gap that caused the election storms
before Fix D. All measurements were taken on clusters deployed with
`scripts/deploy-k3s.sh`. The Terraform has not been changed.

## The write SLIs do not see writes that never reach a leader

The write availability SLI counts failed proposals on the servers. In
quorum-loss on the final build the servers counted about 31 failures per
run where the client counted 1,415 to 1,673: once the lone leader stepped
down, writes failed on the client (no leader to propose to) and never
became proposals. The leader availability SLI and its alerts still cover
this case. `docs/slo.md` lists it as a known blind spot.
