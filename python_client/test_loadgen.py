"""Tests for loadgen.py against fake in-process gRPC nodes (stdlib unittest,
no extra dependencies). Run: python -m unittest -v test_loadgen"""
from __future__ import annotations

import argparse
import asyncio
import contextlib
import io
import json
import time
import unittest

import grpc

import loadgen
import raft_pb2
import raft_pb2_grpc


class FakeNode(raft_pb2_grpc.RaftServiceServicer):
    """Answers Propose with a scripted behaviour."""

    def __init__(self, behaviour: str, leader_id: int = 0, delay: float = 0.0):
        self.behaviour = behaviour
        self.leader_id = leader_id
        self.delay = delay
        self.calls = 0

    async def Propose(self, request, context):
        self.calls += 1
        if self.delay:
            await asyncio.sleep(self.delay)
        if self.behaviour == "leader":
            return raft_pb2.ProposeResponse(result=raft_pb2.PROPOSE_OK, index=self.calls, term=1)
        if self.behaviour == "follower":
            return raft_pb2.ProposeResponse(
                result=raft_pb2.PROPOSE_NOT_LEADER, has_leader=self.leader_id != 0, leader_id=self.leader_id
            )
        if self.behaviour == "timeout":
            return raft_pb2.ProposeResponse(result=raft_pb2.PROPOSE_TIMEOUT)
        await context.abort(grpc.StatusCode.UNAVAILABLE, "down")


async def start(nodes: dict[int, FakeNode]):
    servers, addrs = [], {}
    for node_id, node in nodes.items():
        server = grpc.aio.server()
        raft_pb2_grpc.add_RaftServiceServicer_to_server(node, server)
        port = server.add_insecure_port("127.0.0.1:0")
        await server.start()
        servers.append(server)
        addrs[node_id] = f"127.0.0.1:{port}"
    return servers, addrs


def args_for(addrs, rate=200, duration=0.5, deadline=1.0, events=False, slow_ms=100.0):
    return argparse.Namespace(
        nodes=[f"{i}={a}" for i, a in addrs.items()],
        rate=rate,
        duration=duration,
        deadline=deadline,
        attempt_timeout=deadline,
        max_in_flight=1000,
        events=events,
        slow_ms=slow_ms,
    )


async def run_quiet(args):
    with contextlib.redirect_stdout(io.StringIO()) as out:
        summary = await loadgen.run(args)
    lines = [json.loads(line) for line in out.getvalue().splitlines()]
    return summary, lines


class LoadgenTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        # IsolatedAsyncioTestCase runs the loop in asyncio debug mode, which
        # records a stack trace for every Future, reading .py sources through
        # linecache on the event loop. When a source is slow to read (here:
        # grpc's .py files evicted by iCloud, because imports only use the
        # .pyc) that read blocked the loop for 0.6-0.8s, twice, inside the
        # timed window, and requests failed their 1s deadline. loadgen itself
        # runs with debug off (asyncio.run), so the tests do too.
        asyncio.get_running_loop().set_debug(False)

    async def test_follows_leader_hint(self):
        nodes = {1: FakeNode("follower", leader_id=3), 2: FakeNode("follower", leader_id=3), 3: FakeNode("leader")}
        servers, addrs = await start(nodes)
        try:
            summary, _ = await run_quiet(args_for(addrs))
        finally:
            await asyncio.gather(*(s.stop(None) for s in servers))
        self.assertEqual(summary["failed"], 0, summary["failure_reasons"])
        self.assertEqual(summary["ok"], summary["sent"])
        # Every write ends at the leader exactly once; every visit to a
        # follower is counted as a redirect. (How many requests are already
        # in flight before the first redirect completes depends on
        # scheduling, so the count itself is not asserted here; see
        # test_remembers_leader_after_redirect.)
        self.assertEqual(nodes[3].calls, summary["sent"])
        self.assertEqual(summary["redirects"], nodes[1].calls + nodes[2].calls)

    async def test_remembers_leader_after_redirect(self):
        nodes = {1: FakeNode("follower", leader_id=3), 2: FakeNode("follower", leader_id=3), 3: FakeNode("leader")}
        servers, addrs = await start(nodes)
        cluster = loadgen.Cluster(addrs, attempt_timeout=1.0)
        stats = loadgen.Stats()
        try:
            results = [await cluster.write(b"x", time.monotonic() + 1.0, stats) for _ in range(3)]
        finally:
            await cluster.close()
            await asyncio.gather(*(s.stop(None) for s in servers))
        self.assertEqual(results, ["ok"] * 3)
        self.assertEqual(stats.redirects, 1)  # only the first write is redirected
        self.assertEqual((nodes[1].calls, nodes[2].calls, nodes[3].calls), (1, 0, 3))

    async def test_unavailable_node_is_skipped(self):
        nodes = {1: FakeNode("down"), 2: FakeNode("leader")}
        servers, addrs = await start(nodes)
        try:
            summary, _ = await run_quiet(args_for(addrs, rate=50))
        finally:
            await asyncio.gather(*(s.stop(None) for s in servers))
        self.assertEqual(summary["failed"], 0, summary["failure_reasons"])

    async def test_server_timeout_alone_fails_as_server_timeout_at_the_deadline(self):
        nodes = {1: FakeNode("timeout")}
        servers, addrs = await start(nodes)
        try:
            summary, _ = await run_quiet(args_for(addrs, rate=20, duration=0.5, deadline=0.3))
        finally:
            await asyncio.gather(*(s.stop(None) for s in servers))
        self.assertEqual(summary["ok"], 0)
        self.assertEqual(summary["failure_reasons"], {"server_timeout": summary["sent"]})
        # Retried (with the 20ms back-off) until the deadline, not once.
        self.assertGreater(nodes[1].calls, 2 * summary["sent"])
        self.assertEqual(summary["server_timeout_retries"], nodes[1].calls)

    async def test_server_timeout_tries_another_node_and_forgets_the_leader(self):
        # Node 1 is a leader cut off from its followers; node 2 is the new one.
        nodes = {1: FakeNode("timeout"), 2: FakeNode("leader")}
        servers, addrs = await start(nodes)
        cluster = loadgen.Cluster(addrs, attempt_timeout=1.0)
        stats = loadgen.Stats()
        try:
            results = [await cluster.write(b"x", time.monotonic() + 1.0, stats) for _ in range(3)]
        finally:
            await cluster.close()
            await asyncio.gather(*(s.stop(None) for s in servers))
        self.assertEqual(results, ["ok"] * 3)
        self.assertEqual(stats.server_timeout_retries, 1)
        # Only the first write went to node 1; later ones go to node 2.
        self.assertEqual((nodes[1].calls, nodes[2].calls), (1, 3))

    async def test_server_timeout_then_hint_reaches_the_leader(self):
        # After a timeout on 1, node 2 (a follower) points at the leader, 3.
        nodes = {1: FakeNode("timeout"), 2: FakeNode("follower", leader_id=3), 3: FakeNode("leader")}
        servers, addrs = await start(nodes)
        cluster = loadgen.Cluster(addrs, attempt_timeout=1.0)
        stats = loadgen.Stats()
        try:
            result = await cluster.write(b"x", time.monotonic() + 1.0, stats)
        finally:
            await cluster.close()
            await asyncio.gather(*(s.stop(None) for s in servers))
        self.assertEqual(result, "ok")
        self.assertEqual((nodes[1].calls, nodes[2].calls, nodes[3].calls), (1, 1, 1))
        self.assertEqual(cluster.leader, 3)

    async def test_no_leader_fails_at_client_deadline(self):
        nodes = {1: FakeNode("follower"), 2: FakeNode("follower")}
        servers, addrs = await start(nodes)
        try:
            summary, _ = await run_quiet(args_for(addrs, rate=10, duration=0.3, deadline=0.2))
        finally:
            await asyncio.gather(*(s.stop(None) for s in servers))
        self.assertEqual(summary["ok"], 0)
        self.assertEqual(set(summary["failure_reasons"]), {"client_deadline"})

    async def test_open_loop_keeps_sending_while_requests_are_slow(self):
        # Each write takes 300ms; at 100 rps a closed loop would send ~2
        # requests in 0.5s. Open loop must schedule all 50.
        nodes = {1: FakeNode("leader", delay=0.3)}
        servers, addrs = await start(nodes)
        try:
            t = time.monotonic()
            summary, lines = await run_quiet(args_for(addrs, rate=100, duration=0.5))
            elapsed = time.monotonic() - t
        finally:
            await asyncio.gather(*(s.stop(None) for s in servers))
        self.assertEqual(summary["sent"], 50)
        self.assertEqual(summary["ok"], 50)
        self.assertLess(elapsed, 1.5)
        self.assertGreaterEqual(summary["latency_ms"]["p50"], 300)
        self.assertEqual(lines[-1]["type"], "summary")


    async def test_events_record_failures_and_slow_requests_only(self):
        slow = FakeNode("leader", delay=0.15)
        servers, addrs = await start({1: slow})
        try:
            summary, lines = await run_quiet(args_for(addrs, rate=20, duration=0.5, events=True, slow_ms=100))
        finally:
            await asyncio.gather(*(s.stop(None) for s in servers))
        events = [line for line in lines if line["type"] == "event"]
        self.assertEqual(len(events), summary["sent"])  # every request took ~150ms
        self.assertTrue(all(e["outcome"] == "ok" and e["latency_ms"] >= 100 for e in events))
        self.assertEqual([e["sched"] for e in events], sorted(e["sched"] for e in events))

    async def test_no_events_without_flag(self):
        servers, addrs = await start({1: FakeNode("timeout")})
        try:
            _, lines = await run_quiet(args_for(addrs, rate=20, duration=0.5, events=False))
        finally:
            await asyncio.gather(*(s.stop(None) for s in servers))
        self.assertFalse([line for line in lines if line["type"] == "event"])


class EventFilterTests(unittest.TestCase):
    # The fast/slow split is tested on the pure function: whether a real
    # request takes under 100ms depends on the machine, not on the code.
    def test_failures_and_slow_requests_only(self):
        self.assertFalse(loadgen.is_event("ok", 0.099, 0.1))
        self.assertTrue(loadgen.is_event("ok", 0.101, 0.1))
        self.assertTrue(loadgen.is_event("server_timeout", 0.001, 0.1))
        self.assertTrue(loadgen.is_event("client_in_flight_cap", 0.0, 0.1))

    def test_nothing_without_events_flag(self):
        self.assertFalse(loadgen.is_event("server_timeout", 5.0, None))


class PercentileTests(unittest.TestCase):
    def test_nearest_rank(self):
        values = [float(v) for v in range(1, 101)]
        self.assertEqual(loadgen.percentile(values, 50), 50)
        self.assertEqual(loadgen.percentile(values, 99), 99)
        self.assertEqual(loadgen.percentile(values, 100), 100)
        self.assertIsNone(loadgen.percentile([], 50))


if __name__ == "__main__":
    unittest.main()
