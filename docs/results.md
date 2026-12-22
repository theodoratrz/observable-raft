# Chaos results

Measured results of the chaos runs in `results/chaos/`. Every number here
comes from a saved run; the commands to reproduce them are in the README.
The sections are in the order the work was done. The last section, the
final set, is all seven scenarios on the final build. The README summarises
it.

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
| prefix | all 7 | 9779904 | the first build: peer RPCs sent one at a time, no deadline (git head 7c1fff9 only changed the chaos scripts) |
| hypothesis | kill-follower | 71ec406 | a test build that dropped a peer channel after a failed RPC, reverted in 1490d51 |
| fixA | kill-follower, kill-leader | f74f499 | Fix A: a new random election timeout for every election (4639430), one sender task per peer and a 250ms deadline on every peer RPC (f74f499) |
| fixB | all 7 | 117b93f | Fix B: 200ms connect timeout, new peer channel after a failed RPC |
| fixC | partition-leader, slow-leader | d1a2ec5 | Fix C (960f7b1) plus election-timeout logging (d1a2ec5); the logging changes no behaviour |
| fixD | kill-follower, partition-follower, quorum-loss | d1a2ec5 | Fix D is a Service change only (`publishNotReadyAddresses: true`), applied with `kubectl apply`; the pods were not restarted. Each run's meta.json records the setting as read from the cluster |
| fixE | partition-leader | c3463f9 | Fix E: check-quorum (7b997d7) and the loadgen retrying on server_timeout (c3463f9); both images built from c3463f9 |
| final | all 7 | c3463f9 | the frozen final build, git 9d6ddd6; no code changed during the set |

Each run's `meta.json` records the git commit, whether the tree was dirty,
and the raft and loadgen image revisions read from the cluster. No run in
any set had a dirty tree.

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

## Fix D: kill-follower, partition-follower, quorum-loss (set fixD)

Fix D publishes raft pods in DNS before they are Ready. All nine runs ran on
git 32969e5 (clean tree) with raft image d1a2ec5, and each meta.json records
`raft_service_publish_not_ready_addresses: true` as read from the cluster.
Three runs per scenario, 7,500 writes at 50/s. The fixB rows are the same
scenarios on the previous build, for comparison.

**The prediction held.** In all three kill-follower runs no election took
place after the restart, no write failed, and p99 was 13, 12 and 12ms.
That includes r2 and r3, whose follower took 10.2s and 24.5s to restart:
the kubelet CrashLoop back-off is still there, as expected, but it no
longer causes elections.

| Run | Restart | Elections won after inject | Failed writes | p99 / max | Term growth |
|---|---|---|---|---|---|
| kill-follower fixB-r1 | 0.3 s | 0 | 0 | 12 / 34 ms | 0 |
| kill-follower fixB-r2 | 11.0 s | 25 | 5 | 49 / 212 ms | 50 |
| kill-follower fixB-r3 | 25.2 s | 27 | 4 | 250 / 492 ms | 56 |
| kill-follower fixD-r1 | 0.9 s | 0 | 0 | 13 / 152 ms | 0 |
| kill-follower fixD-r2 | 10.2 s | 0 | 0 | 12 / 54 ms | 0 |
| kill-follower fixD-r3 | 24.5 s | 0 | 0 | 12 / 52 ms | 0 |

partition-follower (one follower cut off for 30s):

| Run | Failed writes | Elections won | Leaderless | p99 / max | Term growth |
|---|---|---|---|---|---|
| partition-follower fixB-r1 | 1 | 3 | 2 s | 14 / 396 ms | 63 |
| partition-follower fixB-r2 | 4 | 43 | 22 s | 205 / 516 ms | 146 |
| partition-follower fixB-r3 | 1 | 22 | 9 s | 58 / 391 ms | 102 |
| partition-follower fixD-r1 | 0 | 1 | 0 s | 13 / 80 ms | 60 |
| partition-follower fixD-r2 | 0 | 1 | 0 s | 13 / 67 ms | 59 |
| partition-follower fixD-r3 | 0 | 1 | 0 s | 13 / 53 ms | 61 |

The partitioned node still raises the term by about 60 during the fault
(no pre-vote, see `docs/known-limitations.md`), and its higher term still
forces one election at the heal. Within the 15s scrape resolution that
election left no gap and failed no writes. The post-heal storms of Fix B
are gone.

quorum-loss (both followers killed; the leader keeps running):

| Run | Failed writes (server-counted) | Last second with failures (s after inject) | p99 / max | Term growth |
|---|---|---|---|---|
| quorum-loss fixB-r1 | 2,627 (0) | 53 | 1,058 / 2,000 ms | 104 |
| quorum-loss fixB-r2 | 2,160 (1,561) | 44 | 927 / 1,984 ms | 83 |
| quorum-loss fixB-r3 | 2,179 (1,583) | 54 | 929 / 1,989 ms | 86 |
| quorum-loss fixD-r1 | 1,663 (1,549) | 33 | 828 / 1,988 ms | 20 |
| quorum-loss fixD-r2 | 1,662 (1,565) | 33 | 829 / 1,972 ms | 18 |
| quorum-loss fixD-r3 | 1,464 (1,474) | 30 | 230 / 990 ms | 8 |

"Last second with failures" is the start of the last load-generator second
with a failed write. Requests in that second have a 2s client deadline,
so writes are back about 2s later. The killed pods restart about 31s
after the kill (kubelet back-off). Fix D's "1st election" figure in the
chaos table (36, 36 and 43s) is not the recovery time. In r3 the old leader
kept its leadership and writes resumed as soon as node 2 was back, before
any election.

What is left in quorum-loss, from the node logs (all three runs):

- r1, r2: the restarted node 2's election timer expired 0.6s after it
  started, before the leader's first heartbeat reached it. It stood for
  election and its higher term deposed the leader (no pre-vote). The leader
  then needed a channel to node 2 to win again, and its reconnects kept
  failing until +36.0s, 5.0s and 4.6s after node 2 was back. Connect
  failures are logged at debug level, so the cause is not in the logs. It
  is consistent with CoreDNS's negative cache (kubernetes plugin TTL 5s
  under `cache 30`): an NXDOMAIN cached just before the record appeared
  would last up to 5s. This is not proven, and no DNS query logs were taken.
  In r3 the leader reached node 2 0.4s after it came back.
- r3: node 2 got the heartbeat before its timer fired, so the leader kept
  its term and writes resumed at about +31s. When node 3 came back at +42.5s
  its timer did fire, and it set off 4 elections in 1.7s with no failed
  writes (p99 230ms).
- The server-counted failures are a little above the client's in r3
  (1,474 against 1,464). The two count differently: the server counts
  failed proposals and the client counts failed requests. This was not
  investigated further.

fsync: no fsync over 250ms in any run. The highest bucket was ≤250ms in
quorum-loss fixD-r2 and ≤100ms or less in the others.

## Fix E: partition-leader (set fixE)

Fix E has two parts. On the server, check-quorum (7b997d7): a leader that
has not heard from a majority within 600ms steps down, keeping its term.
On the client (the load generator, c3463f9), a `server_timeout` makes it
forget the leader and try the next node within the same deadline. All
three runs used git c3463f9 (clean tree) with the raft and loadgen images
both built from it. Three runs, 7,500 writes at 50/s, the leader
partitioned for 30s.

| Run | Failed writes | Failure reasons | Failures from / to (s after inject) | New leader at | Old leader steps down at | p99 / max | Term growth |
|---|---|---|---|---|---|---|---|
| partition-leader fixC-r1 | 1,503 | server_timeout, leadership_lost | 0 to 30 | 1.33 s | at the heal | 13 / 45 ms | 3 |
| partition-leader fixC-r2 | 1,503 | the same | 0 to 30 | 1.23 s | at the heal | 13 / 46 ms | 1 |
| partition-leader fixC-r3 | 1,502 | the same | -1 to 30 | 0.61 s | at the heal | 12 / 62 ms | 1 |
| partition-leader fixE-r1 | 30 | 30 leadership_lost | -1 to 0 | 0.46 s | 0.67 s | 12 / 210 ms | 61 |
| partition-leader fixE-r2 | 30 | 30 leadership_lost | 0 to 1 | 1.22 s | 1.33 s | 13 / 88 ms | 58 |
| partition-leader fixE-r3 | 31 | 31 leadership_lost | 0 to 0 | 0.98 s | 1.23 s | 13 / 83 ms | 59 |

The failure seconds come from the load generator's per-second counts and
are accurate to about a second. The step-down times come from the old
leader's "Check-quorum" log line. Term growth for Fix C is the highest
term at the end minus the leader's term at the start, as in
`docs/known-limitations.md`.

Measured:

- Failed writes per run went from about 1,500 to 30 or 31, all within
  about a second of the partition. They are the writes the old leader had
  accepted but not committed when it stepped down. They fail as
  `leadership_lost` with an unknown outcome and are not retried, by design.
- The old leader steps down 0.67 to 1.33s after the fault: the 600ms
  window plus however long the partition takes to stop its replies.
  Until then, new writes still reach it.
- Not exercised: the client part of Fix E. No run had a `server_timeout`
  (server_timeout_retries 0), because the old leader stepped down before
  its 1s propose timeout. The client change is covered by its unit tests
  only. There is no chaos measurement of it.
- Cost: the old leader now stands for election throughout the partition,
  as a partitioned follower does, and the term grows by about 60 per run
  instead of 1 to 3 (no pre-vote, `docs/known-limitations.md`). At the heal its
  higher term forces one election (30.2, 30.9 and 30.7s after the fault).
  No write failed then.
- slow-leader was not rerun on Fix E. The 600ms window was chosen so a
  200ms-delayed leader keeps its quorum, but that is not measured yet.

fsync: none over 250ms. The highest bucket was ≤250ms in fixE-r1 and ≤50ms
in r2 and r3.

## Final set: all seven scenarios on the Fix E build (set final)

21 runs, 3 per scenario, run as one suite from 00:13 to 03:00 UTC on
2026-12-22 (`results/chaos/suite-final-20261222T001300Z.log`). Code frozen:
git 9d6ddd6, clean tree, raft and loadgen images both built from c3463f9,
`publishNotReadyAddresses: true` in every run. 0 runs failed, and 0
iCloud-evicted files before or after any run. Load in every run: 50
writes/s open loop, 7,500 writes, a 2s client deadline per write. The
fault is injected at 60s and network faults last 30s.

Every run, as `scripts/chaos_analyze.py table results/chaos/*-final-r*`
prints it:

| run | target | restart s | 1st election s | won / candidacies | leaderless s | failed / sent (server-counted) | p99 / max ms | SLO broken in window | alerts fired after inject (delay) | already firing at inject | 6h burn at inject (leader / writes) | term after | fsync >250ms / max |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| kill-follower final-r1 | 1 | 0.9 | - | 0 / 0 | 0 | 0 / 7500 (0) | 9 / 52 | held | none | none | 0.00 / 0.00 | 2451 | 0 / ≤50ms |
| kill-follower final-r2 | 1 | 14.2 | - | 0 / 0 | 0 | 0 / 7500 (0) | 10 / 108 | held | none | none | 0.00 / 0.00 | 2451 | 0 / ≤50ms |
| kill-follower final-r3 | 1 | 23.3 | - | 0 / 0 | 0 | 0 / 7500 (0) | 9 / 29 | held | none | none | 0.00 / 0.00 | 2451 | 0 / ≤10ms |
| kill-leader final-r1 | 0 | 0.8 | 0.62 | 1 / 1 | 0 | 0 / 7500 (0) | 15 / 579 | held | none | none | 0.00 / 0.00 | 2452 | 0 / ≤250ms |
| kill-leader final-r2 | 2 | 0.8 | 0.97 | 1 / 12 | 1 | 0 / 7500 (0) | 17 / 900 | leader | none | none | 0.00 / 0.00 | 2454 | 0 / ≤250ms |
| kill-leader final-r3 | 1 | 0.9 | 0.51 | 1 / 1 | 0 | 0 / 7500 (0) | 13 / 457 | held | none | none | 0.05 / 0.00 | 2455 | 0 / ≤25ms |
| partition-follower final-r1 | 0 | - | 30.70 | 1 / 298 | 1 | 1 / 7500 (1) | 12 / 74 | leader | none | none | 0.05 / 0.00 | 2514 | 0 / ≤50ms |
| partition-follower final-r2 | 0 | - | 30.19 | 1 / 298 | 1 | 0 / 7500 (0) | 14 / 49 | leader | none | none | 0.09 / 0.02 | 2574 | 0 / ≤25ms |
| partition-follower final-r3 | 0 | - | 30.66 | 1 / 297 | 1 | 0 / 7500 (0) | 12 / 70 | leader | none | none | 0.14 / 0.02 | 2636 | 0 / ≤25ms |
| partition-leader final-r1 | 2 | - | 1.04 | 2 / 297 | 1 | 31 / 7500 (31) | 13 / 73 | leader, writes | none | none | 0.19 / 0.01 | 2697 | 0 / ≤25ms |
| partition-leader final-r2 | 0 | - | 1.36 | 2 / 296 | 0 | 29 / 7500 (29) | 12 / 67 | writes | none | none | 0.23 / 0.41 | 2756 | 0 / ≤25ms |
| partition-leader final-r3 | 2 | - | 1.35 | 2 / 298 | 0 | 30 / 7500 (30) | 13 / 96 | writes | none | none | 0.23 / 0.72 | 2818 | 0 / ≤25ms |
| slow-follower final-r1 | 1 | - | - | 0 / 0 | 0 | 0 / 7500 (0) | 13 / 29 | held | none | none | 0.23 / 0.98 | 2818 | 0 / ≤25ms |
| slow-follower final-r2 | 1 | - | - | 0 / 0 | 0 | 0 / 7500 (0) | 13 / 36 | held | none | none | 0.23 / 0.91 | 2818 | 0 / ≤25ms |
| slow-follower final-r3 | 1 | - | - | 0 / 0 | 0 | 0 / 7500 (0) | 13 / 33 | held | none | none | 0.23 / 0.84 | 2818 | 0 / ≤25ms |
| slow-leader final-r1 | 0 | - | - | 0 / 0 | 0 | 0 / 7500 (0) | 600 / 645 | latency | none | none | 0.23 / 0.79 | 2818 | 0 / ≤25ms |
| slow-leader final-r2 | 0 | - | - | 0 / 0 | 0 | 0 / 7500 (0) | 601 / 652 | latency | none | none | 0.23 / 0.74 | 2818 | 0 / ≤25ms |
| slow-leader final-r3 | 0 | - | - | 0 / 0 | 0 | 0 / 7500 (0) | 601 / 651 | latency | none | none | 0.23 / 0.70 | 2818 | 0 / ≤25ms |
| quorum-loss final-r1 | 1,2 | 30.8 | 31.46 | 5 / 313 | 34 | 1429 / 7500 (31) | 801 / 2001 | leader, writes | none | none | 0.23 / 0.66 | 2886 | 0 / ≤25ms |
| quorum-loss final-r2 | 1,2 | 30.7 | 31.24 | 4 / 313 | 32 | 1415 / 7500 (31) | 804 / 1964 | leader, writes | LeaderAvailabilityFastBurn 29s (sink 31s) | none | 1.81 / 0.85 | 2952 | 0 / ≤25ms |
| quorum-loss final-r3 | 1,2 | 31.1 | 36.37 | 3 / 382 | 37 | 1673 / 7500 (30) | 807 / 1990 | leader, writes | LeaderAvailabilityFastBurn 14s (sink 22s) | none | 3.29 / 1.02 | 3032 | 0 / ≤50ms |

Column notes: "restart s" is how long the killed container took to come
back. "1st election s" is the first election won after the fault. "Won /
candidacies" counts elections won and started during the load. "Server-counted"
is the servers' own count of failed proposals. "SLO broken in window" means the
SLI was below target over the run's own window, not over 30 days. "fsync"
is the number of fsyncs over 250ms and the highest histogram bucket reached.

Check-quorum step-downs inside each run's window, from the node logs: one
per partition-leader run (the cut-off leader, at +1.07, +1.41 and +1.38s)
and one per quorum-loss run (the lone leader, at about +1.56s). There were
none in any other run, slow-leader included.

What the runs show:

- kill-follower: no election and no failed write in any run, including r2
  and r3, whose container took 14.2s and 23.3s to restart (kubelet
  CrashLoop back-off). p99 9 to 10ms.
- kill-leader: a new leader 0.51 to 0.97s after the kill and no failed
  write. r2 took 12 candidacies to elect one leader and had 1s without a
  leader. p99 was 13 to 17ms and the slowest write took 457 to 900ms.
- partition-follower: 1, 0 and 0 failed writes. The term grew by 59 to 62
  per run (the cut-off node standing for election), and its return forced
  one election at the heal. r1's one failed write (`leadership_lost`) came
  at that election.
- partition-leader: 31, 29 and 30 failed writes, all `leadership_lost`,
  all in the first second. These are writes the cut-off leader had
  accepted before check-quorum made it step down.
- slow-follower: no failed write, p99 13ms.
- slow-leader: no failed write, no election and no check-quorum step-down.
  The 600ms window held with 200ms of delay on the leader's traffic. p99
  was 600 to 601ms, so the latency SLO is broken during the fault. Every
  write waits on the slow leader and nothing in Raft moves leadership away
  from a slow but live leader. No latency alert fired: 30s of slow writes
  is too little of a 1h or 6h window to reach the burn-rate thresholds.
  On Fix C, 2 of 3 runs fired the slow-burn latency alert.
- quorum-loss: 1,429, 1,415 and 1,673 failed writes. The lone leader
  stepped down by check-quorum at about +1.56s, so failures moved from the
  server's count to the client's: about 31 `leadership_lost`, then
  `client_deadline` (1,202 to 1,461) and `rpc_deadline` (about 182). The
  server counted only about 31. Writes resumed at the first election after
  the restart, at +31.5, +31.2 and +36.4s. r3 shows the 5s reconnect gap
  described in the Fix D section. In r1 one more write failed at +42.9s,
  when the third node came back and forced an election (no pre-vote).

The client failover of Fix E (retry on another node after
`server_timeout`) did not run in any of the 21 runs:
`server_timeout_retries` was 0 in every summary. With check-quorum the
cut-off leader steps down before its 1s propose timeout, so no write ever
got `server_timeout`. The client failover is tested by unit tests only.

Term growth in the final set: 0 for kill-follower, slow-follower and
slow-leader, 1 or 2 for kill-leader, 59 to 62 for the partitions, and 66
to 80 for quorum-loss. See `docs/known-limitations.md`.

### Disk space per run

The suite does not record disk space, and no earlier set did. For this set
a separate sampler (not part of the repo's scripts) wrote free space on the
Mac's data volume and in the k3d node every 60s to
`results/chaos/disk-final-20261222T001256Z.log`. The sample nearest each
run's start (at or before it):

| Run | Disk sample (UTC) | Mac free | Mac used | Docker VM free | VM used |
|---|---|---|---|---|---|
| kill-follower-final-r1 | 00:12:57Z | 44.9 GiB | 78% | 182.3 GiB | 15% |
| kill-follower-final-r2 | 00:20:57Z | 43.8 GiB | 78% | 182.3 GiB | 15% |
| kill-follower-final-r3 | 00:28:58Z | 42.8 GiB | 79% | 182.3 GiB | 15% |
| kill-leader-final-r1 | 00:37:59Z | 42.9 GiB | 79% | 182.3 GiB | 15% |
| kill-leader-final-r2 | 00:46:00Z | 42.8 GiB | 79% | 182.3 GiB | 15% |
| kill-leader-final-r3 | 00:54:01Z | 42.7 GiB | 79% | 182.3 GiB | 15% |
| partition-follower-final-r1 | 01:02:02Z | 42.8 GiB | 79% | 182.4 GiB | 15% |
| partition-follower-final-r2 | 01:10:02Z | 42.8 GiB | 79% | 182.4 GiB | 15% |
| partition-follower-final-r3 | 01:18:03Z | 42.7 GiB | 79% | 182.4 GiB | 15% |
| partition-leader-final-r1 | 01:27:04Z | 42.7 GiB | 79% | 182.3 GiB | 15% |
| partition-leader-final-r2 | 01:35:05Z | 42.7 GiB | 79% | 182.3 GiB | 15% |
| partition-leader-final-r3 | 01:43:06Z | 42.7 GiB | 79% | 182.3 GiB | 15% |
| slow-follower-final-r1 | 01:51:06Z | 42.7 GiB | 79% | 182.3 GiB | 15% |
| slow-follower-final-r2 | 01:59:07Z | 42.7 GiB | 79% | 182.3 GiB | 15% |
| slow-follower-final-r3 | 02:07:08Z | 42.7 GiB | 79% | 182.3 GiB | 15% |
| slow-leader-final-r1 | 02:15:09Z | 42.7 GiB | 79% | 182.3 GiB | 15% |
| slow-leader-final-r2 | 02:24:10Z | 42.7 GiB | 79% | 182.3 GiB | 15% |
| slow-leader-final-r3 | 02:32:11Z | 42.7 GiB | 79% | 182.3 GiB | 15% |
| quorum-loss-final-r1 | 02:40:11Z | 42.6 GiB | 79% | 182.3 GiB | 15% |
| quorum-loss-final-r2 | 02:48:12Z | 42.7 GiB | 79% | 182.3 GiB | 15% |
| quorum-loss-final-r3 | 02:56:13Z | 42.6 GiB | 79% | 182.3 GiB | 15% |

Free space on the Mac fell from 44.9 to 42.6 GiB during the set, not from
anything in the repo (5.9MB of raw run output in total). The Docker VM
stayed at 15% used.

## fsync across all chaos runs

None of the 90 chaos runs in `results/chaos/` (every set, 3 runs per
scenario) had an fsync over 250ms. The highest histogram bucket reached
was ≤250ms in 4 runs, ≤100ms in 4, and ≤50ms or lower in the other 82. So
the 0.5 to 2.5s fsync stalls seen in the Phase 1 load probes
(`docs/slo.md`) did not recur during Phase 2. They were not reproduced or
explained, only not seen again.
