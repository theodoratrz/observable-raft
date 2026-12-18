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


def args_for(addrs, rate=200, duration=0.5, deadline=1.0):
    return argparse.Namespace(
        nodes=[f"{i}={a}" for i, a in addrs.items()],
        rate=rate,
        duration=duration,
        deadline=deadline,
        attempt_timeout=deadline,
        max_in_flight=1000,
    )


async def run_quiet(args):
    with contextlib.redirect_stdout(io.StringIO()) as out:
        summary = await loadgen.run(args)
    lines = [json.loads(line) for line in out.getvalue().splitlines()]
    return summary, lines


class LoadgenTests(unittest.IsolatedAsyncioTestCase):
    async def test_follows_leader_hint(self):
        nodes = {1: FakeNode("follower", leader_id=3), 2: FakeNode("follower", leader_id=3), 3: FakeNode("leader")}
        servers, addrs = await start(nodes)
        try:
            summary, _ = await run_quiet(args_for(addrs))
        finally:
            await asyncio.gather(*(s.stop(None) for s in servers))
        self.assertEqual(summary["failed"], 0, summary["failure_reasons"])
        self.assertEqual(summary["ok"], summary["sent"])
        # Only the first request should need a redirect; later ones go
        # straight to the remembered leader.
        self.assertLessEqual(summary["redirects"], 5)
        self.assertGreater(nodes[3].calls, 0)

    async def test_unavailable_node_is_skipped(self):
        nodes = {1: FakeNode("down"), 2: FakeNode("leader")}
        servers, addrs = await start(nodes)
        try:
            summary, _ = await run_quiet(args_for(addrs, rate=50))
        finally:
            await asyncio.gather(*(s.stop(None) for s in servers))
        self.assertEqual(summary["failed"], 0, summary["failure_reasons"])

    async def test_server_timeout_is_a_failure_and_not_retried(self):
        nodes = {1: FakeNode("timeout")}
        servers, addrs = await start(nodes)
        try:
            summary, _ = await run_quiet(args_for(addrs, rate=20, duration=0.5))
        finally:
            await asyncio.gather(*(s.stop(None) for s in servers))
        self.assertEqual(summary["ok"], 0)
        self.assertEqual(summary["failure_reasons"], {"server_timeout": summary["sent"]})
        self.assertEqual(nodes[1].calls, summary["sent"])  # one attempt each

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


class PercentileTests(unittest.TestCase):
    def test_nearest_rank(self):
        values = [float(v) for v in range(1, 101)]
        self.assertEqual(loadgen.percentile(values, 50), 50)
        self.assertEqual(loadgen.percentile(values, 99), 99)
        self.assertEqual(loadgen.percentile(values, 100), 100)
        self.assertIsNone(loadgen.percentile([], 50))


if __name__ == "__main__":
    unittest.main()
