# Service level objectives

What "working" means for this Raft cluster, how it is measured, and how
alerts fire when it stops working. Implementation:
[`monitoring/rules/raft-slo.rules.yml`](../monitoring/rules/raft-slo.rules.yml)
(tested by `promtool test rules`, see [Testing](#testing)). Responses:
[`docs/runbooks/`](runbooks/).

This is a three-node lab cluster on one laptop, with no real users. The
targets below are chosen the way they would be for a real service (from what
a client of a replicated log needs, then checked against measurement), but
the numbers that justify them come from this hardware and should not be read
as production capacity.

## Who the user is

A client that appends commands to the replicated log with `Propose` and
needs to know they are durable (stored on a majority). It cares about two
things: that a write it sends commits, and how long that takes. Everything
else (elections, terms, heartbeats) matters only through those two.

## SLIs

| SLI | Good event | Valid events | Measured where |
| --- | --- | --- | --- |
| **Leader availability** | a 1-second evaluation in which a majority of nodes report knowing a leader *in the same term* | every 1-second evaluation | Prometheus, from `raft_leader_known` and `raft_current_term` scraped every 1s |
| **Write availability** | `Propose` answered `PROPOSE_OK` | `Propose` answered `OK`, `TIMEOUT` or `LEADERSHIP_LOST` (redirects excluded) | server: `raft_proposals_total{result}` |
| **Write latency** | successful `Propose` answered within 50 ms | successful `Propose` | server: `raft_propose_duration_seconds{result="ok"}` |

### Why these three

- **Leader availability** is the precondition for any write. It is also
  the only SLI that sees an outage with *no* traffic, and the only one that
  sees writes that never reach a node: when no leader exists, clients get
  redirects or connection errors that the server-side write SLIs exclude or
  never see. Requiring a majority *in the same term* means a partitioned
  node that keeps raising its own term (or a stale leader in an old term)
  cannot make the cluster look healthy or unhealthy on its own; this is
  covered by unit tests.
- **Write availability** is what the client experiences per request once a
  leader exists. `NOT_LEADER` answers are excluded because a correct client
  follows the hint and retries; counting them would punish clients for
  picking the wrong node, not the service for failing.
- **Write latency** is measured on successful writes only, so a fast failure
  cannot improve it. 50 ms is a histogram bucket boundary, so the SLI is
  exact rather than interpolated.

### Known blind spots

- The write SLIs are server-side. A request that dies with its pod, or one
  that never finds a leader, is invisible to them. The load generator
  measures the client view; `docs/results.md` reports both, and the gap
  between them.
- Leader availability is sampled once per second; an election shorter than
  that can be missed.
- Ratios over a window only cover the data Prometheus holds. After a
  Prometheus restart, a "6h" window may contain 10 minutes, which makes
  burn-rate alerts more sensitive than designed until the window fills.
  Prometheus has a persistent volume to make that rare.

## SLOs

| SLO | Target | Window | Error budget |
| --- | --- | --- | --- |
| Leader availability | 99.9% | 30 days, rolling | 43.2 minutes without a majority leader |
| Write availability | 99.9% | 30 days, rolling | 1 failed write in 1,000 |
| Write latency | 99% of successful writes ≤ 50 ms | 30 days, rolling | 1 slow write in 100 |

### Why these targets

The targets come from what a client needs, checked against a measured
baseline; they were not lowered to fit the measurements.

**Baseline** (`results/raw/20261218T125622Z-baseline-50rps.*`): 50 writes/s
for 10 minutes, open loop, load generator running inside the cluster.
Hardware and settings: see [Environment](#environment-of-the-numbers).

| | Client (load generator) | Server (Prometheus) |
| --- | --- | --- |
| Writes | 30,000 sent, 30,000 committed, 0 failed | 30,000 OK, 0 timeout, 0 leadership lost |
| Latency | p50 5.3 ms, p99 12.6 ms, p99.9 16.8 ms, max 49.9 ms | p99 6.3 ms (histogram estimate); 100% ≤ 50 ms |
| Leader | 1 redirect (first request) | majority leader 100% of the 600 s; 0 elections |
| Disk | | 0 of ~30,000 fsyncs per node over 250 ms |

Reproduce:
```bash
./scripts/run-load.sh --build --rate 50 --duration 600 --label baseline-50rps
kubectl -n raft-system port-forward svc/prometheus 9090:9090 &
scripts/prom_window.py --loadgen results/raw/<stamp>-baseline-50rps.jsonl
```

Short probes before the baseline (60 s each, same setup) showed the system
does **not** hold these SLOs at higher rates on this host:

| Rate | Failed | Main reason | Client p99 / p99.9 |
| --- | --- | --- | --- |
| 50/s | 0 of 3,000 | | 14.8 / 40.0 ms |
| 100/s | 326 of 6,000 (5.4%) | `leadership_lost` (315) | 78.3 / 475.7 ms |
| 200/s | 174 of 12,000 (1.5%) | `leadership_lost` (174) | 21.7 / 507.6 ms |

The failures came from leader elections under load. Prometheus showed
fsyncs taking 0.5 to 2.5 s on this Docker Desktop / k3d host during those
probes (most take under 10 ms); the leader fsyncs while holding the node
lock, so a stall stops its heartbeats and the followers' 300-600 ms election
timeout expires. This is cause **C5** in the runbooks. None of the 90
Phase 2 chaos runs had an fsync over 250ms (`docs/results.md`), so these
stalls were seen only in the Phase 1 probes. 60 s probes are too short to give rates with any
precision; they show the failure mode exists, not how often it happens.

Caveat on the fsync figures: they were read with a live query
(`raft_storage_sync_seconds` buckets over the last 10 minutes) from the
Prometheus instance that existed then, which had no persistent volume and
was replaced minutes later when this monitoring stack was deployed. The
probe output files are kept; the fsync data behind this paragraph is not.
Phase 2 re-measures it and saves the Prometheus output with each run.

**Leader availability 99.9%.** 43 minutes a month without a leader. A
single election on a healthy cluster should take about a second (measured in
Phase 2), so the budget allows for thousands of ordinary failovers but not
for an outage of an hour. 99.99% (4.3 minutes a month) is not credible for
three pods on one laptop: one host reboot, or one sustained loss of quorum,
uses it up. Lower (99%, 7.2 hours) would let a cluster without a leader for
an afternoon still meet its objective.

**Write availability 99.9%.** Kept equal to leader availability: once a
leader exists, a write should fail only if the leader loses its majority
mid-write. 0 failures in 30,000 at baseline puts the observed failure rate
below 0.01% at 95% confidence (rule of three: 3 / 30,000), ten times inside
the budget. At 100 writes/s and above it was violated in the probes, which
is the point of having it.

**Write latency 99% within 50 ms.** At baseline the slowest of 30,000
writes took 49.9 ms on the client and the p99.9 was 16.8 ms, so 50 ms is
about three times the normal tail and only breached when something is
wrong: an election, a slow follower, an fsync stall. 99% rather than 99.9%
because the disk tail on this host (single fsyncs of 0.5-2.5 s) would make a
99.9% latency objective measure the laptop's disk more than the service.

## Environment of the numbers

Every load run stores its environment next to its output
(`results/raw/*.env.json`). For the baseline: Apple M4 (10 cores, 16 GB),
macOS; Docker Desktop VM with 10 CPUs and 7.7 GiB; k3d v5.9.0 with one k3s
v1.35.5 server node; three Raft pods limited to 500m CPU and 128 MiB each,
1 GiB local-path volumes; load generator pod requesting 1 CPU (limit 2);
Prometheus v3.5.0, Alertmanager v0.28.1. Four idle containers from another
project were running on the same Docker VM (under 0.4% CPU each).

## Alerting: multi-window, multi-burn-rate

Each SLO has two alerts, following the Google SRE Workbook, chapter 5,
"Alerting on SLOs". Burn rate is how fast the budget is being spent: 1× uses
exactly the whole budget in 30 days.

| Alert | Condition | Severity | Budget spent before it fires |
| --- | --- | --- | --- |
| `*FastBurn` | burn rate > 14.4× over **1h** and over **5m** | page | 2% of the 30-day budget |
| `*SlowBurn` | burn rate > 6× over **6h** and over **30m** | ticket | 5% of the 30-day budget |

- The **long window** sets how much budget must be spent before anyone is
  disturbed, so a 2-second election never pages.
- The **short window** (1/12 of the long one) makes the alert stop shortly
  after the problem stops, instead of firing for the rest of the hour.
- A fast-burn page inhibits the matching slow-burn ticket in Alertmanager.
- `RaftNodeDown` (scrape failing for 1 minute, ticket) is the one non-SLO
  alert. One node down does not hurt clients, but it removes the margin
  against a second failure, so someone should look.

What this means in practice for leader availability: a complete loss of
leadership pages once it has lasted about **52 seconds** (1.44% of an hour).
The unit tests pin this down at 15-second resolution: no page 30 seconds
into an outage, a page by 2 minutes, the page clears 6 minutes after
recovery while the slow-burn ticket stays, and a single partitioned node
never pages. Short elections therefore spend budget without paging, which
is the intent; whether they add up to a slow burn is measured in Phase 2.

For write latency at 50% slow writes, the fast-burn alert fires after
**about 17 minutes**, because the 1-hour window needs more than 14.4% slow
writes. This is the trade-off of burn-rate alerting: partial degradation is
detected later than total failure, in proportion to how much budget it uses.

### Delivery

Prometheus evaluates the SLI every 1 s and the alert rules every 5 s, and
sends to Alertmanager, which groups for 5 s (`group_wait`) and posts to
`alert-sink`, an in-cluster webhook receiver that records arrival times. In
production, `page` would route to a pager and `ticket` to a queue; here both
go to the sink.

## Dashboard

Grafana → **Raft SLOs** (generated by
[`monitoring/grafana/gen_slo_dashboard.py`](../monitoring/grafana/gen_slo_dashboard.py)):
for each SLO the 30-day value against its target, error budget remaining,
1h/6h burn rate with the page and ticket thresholds drawn in, and the 5-minute
error ratio; on top, whether a majority currently agrees on a leader and which
alerts are firing.

## A bug the baseline found in this alerting

The first version of the leader SLI recorded "no majority leader" whenever
there was no data. After a Prometheus restart, the rule ran for 5 seconds
before the first scrape (12:55:59-12:56:03 UTC), recorded five zeros, and,
with almost no history in the windows, that was a 100% error ratio: the
fast-burn **page fired on a healthy cluster** and reached the alert sink
(firing 12:56:10, resolved after 5 minutes; the slow-burn ticket lasted until
13:08). All three nodes were up and scraped throughout.

Fix: the SLI records 0 only once `up{job="raft"}` exists, i.e. once
Prometheus has tried to scrape the nodes; a real total outage still records
0 because failed scrapes set `up` to 0. A promtool test reproduces the
restart (it fails against the old rule and passes against the new one).
After redeploying, the 5 zero samples already stored on Prometheus's volume
caused one more slow-burn ticket (13:08:38-13:09:58) until enough good
samples diluted them; no new zero samples were recorded after the restart.

## Testing

```bash
# Rule unit tests (synthetic series; when each alert fires and stops)
docker run --rm -v "$PWD/monitoring:/m:ro" --entrypoint promtool \
  prom/prometheus:v3.5.0 test rules /m/rules/raft-slo.rules.test.yml

# Config checks
docker run --rm -v "$PWD/monitoring/prometheus.yml:/etc/prometheus-config/prometheus.yml:ro" \
  -v "$PWD/monitoring/rules:/etc/prometheus-rules:ro" --entrypoint promtool \
  prom/prometheus:v3.5.0 check config /etc/prometheus-config/prometheus.yml
docker run --rm -v "$PWD/monitoring:/m:ro" --entrypoint amtool \
  prom/alertmanager:v0.28.1 check-config /m/alertmanager.yml
```

All of these run in CI. Whether the alerts fire on *real* failures, and how
long they take, is measured in Phase 2 (`docs/results.md`).
