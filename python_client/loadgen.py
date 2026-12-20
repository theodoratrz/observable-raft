"""
Open-loop write load generator for the Raft cluster.

Requests are *scheduled* at a fixed rate, whatever happens to earlier
requests. A closed loop (send, wait, send) would slow down exactly when the
system does and hide the latency it is meant to measure (coordinated
omission). Latency is measured from each request's scheduled send time, so
time spent queued behind a slow client counts too.

Each request is one logical client write:
- NOT_LEADER: follow the leader hint and retry (redirect, not a failure);
- UNAVAILABLE (connection refused, DNS failure, connection reset): try the
  next node. Usually nothing was written; if the connection dropped after a
  dying leader appended the entry, the retry can write it twice. Commands
  are unique and never read back, so that does not change the counts;
- PROPOSE_TIMEOUT: the node may be a leader cut off from its followers,
  so the cached leader is forgotten and the write is tried on the next node
  (the hint-following above then finds the real leader), within the same
  deadline. If the deadline runs out first the write counts as
  server_timeout. As with UNAVAILABLE, the first attempt may still commit,
  so a retried write can be stored twice; commands are unique and never
  read back, so the counts are unaffected. Retries are counted in the
  summary (server_timeout_retries);
- PROPOSE_LEADERSHIP_LOST / DEADLINE_EXCEEDED: counted as failed and NOT
  retried, because the write may still have been applied;
- the whole request, redirects included, must finish within --deadline.

Output (stdout, one JSON object per line):
- {"type": "second", ...} per-second counts, for chaos timelines;
- {"type": "event", ...} with --events: one line per request that failed or
  took longer than --slow-ms, with its scheduled wall-clock time (ms
  precision), for measuring disruption windows in chaos runs;
- {"type": "summary", ...} at the end: totals, achieved rate, latency
  percentiles of successful writes, failures by reason.

Usage:
    python loadgen.py --nodes 1=raft-cluster-0.raft:50051 2=... --rate 100 --duration 60
"""
from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import platform
import sys
import time
from collections import Counter, defaultdict
from dataclasses import dataclass, field

import grpc

import raft_pb2
import raft_pb2_grpc

# Transport errors that are retried on another node (see module docstring).
RETRYABLE_CODES = {grpc.StatusCode.UNAVAILABLE}


@dataclass
class Stats:
    started: Counter = field(default_factory=Counter)  # per second
    ok: Counter = field(default_factory=Counter)
    failed: Counter = field(default_factory=Counter)
    reasons: Counter = field(default_factory=Counter)
    per_second_reasons: dict = field(default_factory=lambda: defaultdict(Counter))
    ok_latencies: list = field(default_factory=list)
    per_second_latency_max: dict = field(default_factory=dict)
    redirects: int = 0
    server_timeout_retries: int = 0
    skipped_in_flight_cap: int = 0
    events: list = field(default_factory=list)  # (scheduled_wall, latency_s, outcome)


def percentile(sorted_values: list[float], p: float) -> float | None:
    """Nearest-rank percentile; None if there are no values."""
    if not sorted_values:
        return None
    rank = max(1, math.ceil(p / 100 * len(sorted_values)))
    return sorted_values[rank - 1]


class Cluster:
    def __init__(self, nodes: dict[int, str], attempt_timeout: float):
        self.ids = sorted(nodes)
        self.channels = {i: grpc.aio.insecure_channel(a) for i, a in nodes.items()}
        self.stubs = {i: raft_pb2_grpc.RaftServiceStub(c) for i, c in self.channels.items()}
        self.leader = self.ids[0]
        self.attempt_timeout = attempt_timeout

    def next_after(self, node_id: int) -> int:
        return self.ids[(self.ids.index(node_id) + 1) % len(self.ids)]

    async def write(self, command: bytes, deadline: float, stats: Stats) -> str:
        """Returns "ok" or a failure reason."""
        target = self.leader
        timed_out = False  # a node answered PROPOSE_TIMEOUT for this write
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return "server_timeout" if timed_out else "client_deadline"
            try:
                resp = await self.stubs[target].Propose(
                    raft_pb2.ProposeRequest(command=command),
                    timeout=min(remaining, self.attempt_timeout),
                )
            except grpc.aio.AioRpcError as e:
                if e.code() in RETRYABLE_CODES:
                    target = self.next_after(target)
                    await asyncio.sleep(min(0.02, max(0.0, deadline - time.monotonic())))
                    continue
                if e.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
                    # The attempt's timeout is capped at the request's
                    # remaining budget; if that budget is gone, it is the
                    # end-to-end deadline that expired.
                    if time.monotonic() >= deadline:
                        return "server_timeout" if timed_out else "client_deadline"
                    return "rpc_deadline"
                return f"rpc_{e.code().name.lower()}"

            if resp.result == raft_pb2.PROPOSE_OK:
                self.leader = target
                return "ok"
            if resp.result == raft_pb2.PROPOSE_NOT_LEADER:
                stats.redirects += 1
                if resp.has_leader and resp.leader_id in self.stubs and resp.leader_id != target:
                    target = resp.leader_id
                else:
                    # No leader known yet (election in progress): back off briefly.
                    target = self.next_after(target)
                    await asyncio.sleep(min(0.02, max(0.0, deadline - time.monotonic())))
                continue
            if resp.result == raft_pb2.PROPOSE_TIMEOUT:
                # Leader unknown: stop sending new writes to this node too.
                timed_out = True
                stats.server_timeout_retries += 1
                if self.leader == target:
                    self.leader = self.next_after(target)
                target = self.next_after(target)
                await asyncio.sleep(min(0.02, max(0.0, deadline - time.monotonic())))
                continue
            return "leadership_lost"

    async def close(self) -> None:
        await asyncio.gather(*(c.close() for c in self.channels.values()))


def is_event(reason: str, latency_s: float, slow_s: float | None) -> bool:
    """With --events (slow_s set), a request is logged if it failed or was slow."""
    return slow_s is not None and (reason != "ok" or latency_s > slow_s)


async def one_request(cluster, n, scheduled, t0, deadline_s, stats, sem, wall0=0.0, slow_s=None):
    second = int(scheduled - t0)
    try:
        reason = await cluster.write(f"load-{n}".encode(), scheduled + deadline_s, stats)
    finally:
        sem.release()
    latency = time.monotonic() - scheduled
    if is_event(reason, latency, slow_s):
        stats.events.append((wall0 + (scheduled - t0), latency, reason))
    if reason == "ok":
        stats.ok[second] += 1
        stats.ok_latencies.append(latency)
        stats.per_second_latency_max[second] = max(stats.per_second_latency_max.get(second, 0.0), latency)
    else:
        stats.failed[second] += 1
        stats.reasons[reason] += 1
        stats.per_second_reasons[second][reason] += 1


async def run(args) -> dict:
    nodes = {}
    for entry in args.nodes:
        node_id, addr = entry.split("=", 1)
        nodes[int(node_id)] = addr

    cluster = Cluster(nodes, attempt_timeout=args.attempt_timeout)
    stats = Stats()
    sem = asyncio.Semaphore(args.max_in_flight)
    tasks = set()
    interval = 1.0 / args.rate
    slow_s = args.slow_ms / 1000 if args.events else None
    total = int(args.rate * args.duration)
    wall_start = time.time()
    t0 = time.monotonic()

    try:
        for n in range(total):
            scheduled = t0 + n * interval
            delay = scheduled - time.monotonic()
            if delay > 0:
                await asyncio.sleep(delay)
            second = int(scheduled - t0)
            stats.started[second] += 1
            if sem.locked():
                # The client itself is saturated; record it rather than
                # silently sending less than the requested rate.
                if slow_s is not None:
                    stats.events.append((wall_start + (scheduled - t0), 0.0, "client_in_flight_cap"))
                stats.skipped_in_flight_cap += 1
                stats.failed[second] += 1
                stats.reasons["client_in_flight_cap"] += 1
                stats.per_second_reasons[second]["client_in_flight_cap"] += 1
                continue
            await sem.acquire()
            task = asyncio.create_task(
                one_request(cluster, n, scheduled, t0, args.deadline, stats, sem, wall_start, slow_s)
            )
            tasks.add(task)
            task.add_done_callback(tasks.discard)
        send_elapsed = time.monotonic() - t0
        if tasks:
            await asyncio.gather(*tasks)
    finally:
        await cluster.close()

    seconds = sorted(set(stats.started))
    for s in seconds:
        print(json.dumps({
            "type": "second",
            "t": s,
            "wall": round(wall_start + s, 3),
            "started": stats.started[s],
            "ok": stats.ok[s],
            "failed": stats.failed[s],
            "reasons": dict(stats.per_second_reasons.get(s, {})),
            "max_latency_ms": round(stats.per_second_latency_max.get(s, 0.0) * 1000, 2),
        }))

    for wall, latency, outcome in sorted(stats.events):
        print(json.dumps({
            "type": "event",
            "sched": round(wall, 3),
            "latency_ms": round(latency * 1000, 2),
            "outcome": outcome,
        }))

    lat = sorted(stats.ok_latencies)
    ms = lambda v: None if v is None else round(v * 1000, 3)  # noqa: E731
    ok_total = sum(stats.ok.values())
    failed_total = sum(stats.failed.values())
    summary = {
        "type": "summary",
        "wall_start": round(wall_start, 3),
        "target_rate": args.rate,
        "duration_s": args.duration,
        "sent": total,
        "ok": ok_total,
        "failed": failed_total,
        "error_ratio": round(failed_total / total, 6) if total else None,
        "achieved_send_rate": round(total / send_elapsed, 2) if send_elapsed else None,
        "goodput_rps": round(ok_total / args.duration, 2),
        "redirects": stats.redirects,
        "server_timeout_retries": stats.server_timeout_retries,
        "failure_reasons": dict(stats.reasons),
        "latency_ms": {
            "p50": ms(percentile(lat, 50)),
            "p90": ms(percentile(lat, 90)),
            "p99": ms(percentile(lat, 99)),
            "p99.9": ms(percentile(lat, 99.9)),
            "max": ms(lat[-1] if lat else None),
        },
        "settings": {
            "deadline_s": args.deadline,
            "attempt_timeout_s": args.attempt_timeout,
            "max_in_flight": args.max_in_flight,
            "events": args.events,
            "slow_ms": args.slow_ms,
            "nodes": args.nodes,
        },
        "client": {
            "python": platform.python_version(),
            "grpcio": grpc.__version__,
            "host": platform.node(),
            "cpus": os.cpu_count(),
        },
    }
    print(json.dumps(summary))
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--nodes", nargs="+", required=True, help="id=host:port for every node")
    parser.add_argument("--rate", type=float, required=True, help="requests per second (scheduled)")
    parser.add_argument("--duration", type=float, required=True, help="seconds to send for")
    parser.add_argument("--deadline", type=float, default=2.0, help="end-to-end budget per write, seconds")
    parser.add_argument("--attempt-timeout", type=float, default=1.5, help="gRPC deadline per attempt, seconds")
    parser.add_argument("--max-in-flight", type=int, default=2000)
    parser.add_argument("--events", action="store_true", help="log each failed or slow request")
    parser.add_argument("--slow-ms", type=float, default=100.0, help="'slow' threshold for --events")
    args = parser.parse_args()
    if args.rate <= 0 or args.duration <= 0:
        parser.error("--rate and --duration must be positive")
    asyncio.run(run(args))


if __name__ == "__main__":
    sys.exit(main())
