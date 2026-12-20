# Chaos results

Measured results of the chaos runs in `results/chaos/`. Every number here
comes from a saved run; the commands to reproduce them are in the README.
The full per-scenario tables are added as each result set completes.

## Kill-follower latency: what p99 depends on

Write p99 in the kill-follower scenario depends on one thing: whether the
restarted follower set off an election storm. It does not separate builds,
so it is not compared across them.

| Case | Runs | Write p99 |
|---|---|---|
| No election (follower restarted in under 1s, no CrashLoop delay) | prefix-r1, hypothesis-r1, fixA-r1, fixB-r1 | 10, 12, 13, 12 ms |
| Election storm (22 to 27 elections won in about 14s) | prefix-r2, prefix-r3, hypothesis-r2, hypothesis-r3, fixA-r2, fixA-r3, fixB-r2, fixB-r3 | 13, 14, 376, 135, 149, 176, 49, 250 ms |

Run folders: `results/chaos/*-kill-follower-<set>-r<N>`. 7,500 writes at
50/s per run; p99 is over the requests that succeeded.

**Why the storm happens.** A restarted pod is not in DNS until it passes
its readiness probe, about 14s after it starts. In that window it can reach
its peers but they cannot resolve it, so it never hears from the leader,
times out and asks for votes with a higher term. The leader steps down on
seeing that term; the restarted node cannot win (its log is behind), so a
survivor wins the next election, and the cycle repeats until the pod is
resolvable. With no pre-vote, nothing stops a node that cannot hear the
leader from raising the term.

**Why p99 varies so much across storms.** Every slow request (over
100ms) in these runs falls inside the storm, and they arrive in bursts:
each burst starts when the restarted node raises the term and ends at the
next election win. In between, writes wait for a leader. That gap is what
is left of the old leader's election timer, which is restarted when a node
becomes leader but not when it steps down. Its length therefore depends on
the timeouts drawn.

| Run | Median gap, step-down to next win | Gaps over 100ms | Writes over 100ms | p99 |
|---|---|---|---|---|
| prefix-r2 | 39 ms (max 43) | 0 of 24 | 0 | 13 ms |
| prefix-r3 | 20 ms (max 113) | 9 of 25 | 18 | 14 ms |
| hypothesis-r2 | 271 ms | 23 of 35 | 349 | 376 ms |
| hypothesis-r3 | 99 ms | 7 of 24 | 85 | 135 ms |
| fixA-r2 | 127 ms | 15 of 27 | 119 | 149 ms |
| fixA-r3 | 112 ms | 22 of 24 | 125 | 176 ms |
| fixB-r2 | 106 ms | 16 of 25 | 42 | 49 ms |
| fixB-r3 | 195 ms | 20 of 30 | 216 | 250 ms |

**The pre-fix baseline had short timeouts by chance.** Up to commit
4639430 each node drew its election timeout once, when the process
started. The pods in the pre-fix set happened to draw timeouts short enough
that the old leader stood again within one 100ms tick of almost every
step-down (median gap 39ms, longest 43ms, in prefix-r2). This is inferred from the gap
lengths: those builds did not log the timeouts. The hypothesis build has
the same once-per-process timeouts but different draws, and shows long
gaps. From 4639430 on, a timeout is drawn for every election (300 to
600ms), as the Raft paper specifies, so the gap varies from storm to storm.
Every deploy restarts the pods, which is why p99 appears to follow the
image revision.

From commit d1a2ec5 on, the nodes log every election timeout that can start
an election and, at each step-down, how much of the timer is left, so these
gaps are measured directly rather than inferred.

## Fix D prediction (written before the Fix D runs)

Fix D sets `publishNotReadyAddresses: true` on the headless service, so a
restarted pod is in DNS as soon as it runs. If the DNS gap is the cause of
the storms, then in the Fix D kill-follower runs:

- no election takes place after the follower restarts (0 elections won
  after the restart), and
- write p99 is back to about 12ms, the no-election case above.

If elections still happen, or p99 stays well above that, this will be
reported as an unexplained regression, not explained away.

## Result sets and the code they ran

| Set | Scenarios ×3 | Raft image in the cluster | Notes |
|---|---|---|---|
| fixC | partition-leader, slow-leader | d1a2ec5 | Fix C (960f7b1) plus election-timeout logging (d1a2ec5); the logging changes no behaviour |
| fixD | kill-follower, partition-follower, quorum-loss | d1a2ec5 | Fix D is a Service change only (`publishNotReadyAddresses: true`), applied with `kubectl apply`; the pods were not restarted. Each run's meta.json records the setting as read from the cluster |

## Fix C: partition-leader and slow-leader (set fixC)

Fix C drops a peer's channel after 3 deadline expiries in a row and adds
HTTP/2 keepalive. On Fix B, writes kept failing for about 22s after a
partition of the leader healed (failures until 53s after a 30s fault),
because the channels to the old leader stayed half-open. Three runs per scenario, 7,500 writes at 50/s, 30s fault.

| Run | Failed writes | Failures from / to (s after inject) | Client impact | New leader at |
|---|---|---|---|---|
| partition-leader fixB-r1 | 2,615 | 0 to 53 | 54.0 s | 1.35 s |
| partition-leader fixB-r2 | 2,644 | 0 to 53 | 53.7 s | 1.25 s |
| partition-leader fixB-r3 | 2,627 | 0 to 53 | 53.9 s | 1.12 s |
| partition-leader fixC-r1 | 1,503 | 0 to 30 | 30.9 s | 1.33 s |
| partition-leader fixC-r2 | 1,503 | 0 to 30 | 30.9 s | 1.23 s |
| partition-leader fixC-r3 | 1,502 | -1 to 30 | 30.2 s | 0.61 s |

Failure times are from the load generator's per-second counts, so they
are accurate to about a second (fixC-r3's inject fell just before a second
boundary). The fault is healed at 30s.

Measured: the failures after the heal are gone in all three Fix C runs, and
the old leader steps down within a second of the heal. Not fixed: for the
whole 30s partition the old leader keeps accepting writes it cannot commit
(1,452 or 1,453 `server_timeout` and 50 `leadership_lost` per run), because
it does not step down without a quorum and the client does not leave it on
a timeout. That is Fix E.

slow-leader (200ms delay on the leader's traffic) is unchanged from Fix B:
0 failed writes and p99 600 or 601ms in all three runs, against 0 failed
and 599 to 600ms on Fix B. No channel was dropped in these runs, so a slow
but live peer is not reconnected.
