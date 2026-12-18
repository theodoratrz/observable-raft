"""
Send N writes to the cluster, following NOT_LEADER hints to the leader.

Usage:
    python propose.py --nodes 1=127.0.0.1:50061 2=127.0.0.1:50062 3=127.0.0.1:50063 --count 50

Prints one JSON line summarising the results, e.g.
    {"sent": 50, "ok": 50, "failed": 0, "last_index": 57, "leader": 2}
Exits non-zero if any write did not commit.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sys

import grpc

import raft_pb2
from raft_client import RaftNodeClient


def parse_nodes(entries: list[str]) -> dict[int, str]:
    nodes = {}
    for entry in entries:
        node_id, addr = entry.split("=", 1)
        nodes[int(node_id)] = addr
    return nodes


async def propose_with_redirect(
    clients: dict[int, RaftNodeClient], leader: int, command: bytes, attempts: int = 10
) -> tuple[raft_pb2.ProposeResponse | None, int]:
    """Tries `leader` first; on NOT_LEADER follows the hint, on transport
    errors tries the next node. Returns (response, node_that_answered)."""
    ids = sorted(clients)
    target = leader
    for _ in range(attempts):
        try:
            resp = await clients[target].propose(command)
        except grpc.aio.AioRpcError:
            target = ids[(ids.index(target) + 1) % len(ids)]
            await asyncio.sleep(0.05)
            continue
        if resp.result == raft_pb2.PROPOSE_NOT_LEADER:
            if resp.has_leader and resp.leader_id in clients:
                target = resp.leader_id
            else:
                target = ids[(ids.index(target) + 1) % len(ids)]
                await asyncio.sleep(0.05)
            continue
        return resp, target
    return None, target


async def run(nodes: dict[int, str], count: int, prefix: str) -> dict:
    clients = {i: RaftNodeClient(addr, timeout=2.0) for i, addr in nodes.items()}
    leader = min(nodes)
    ok = failed = 0
    last_index = 0
    try:
        for n in range(count):
            resp, leader = await propose_with_redirect(clients, leader, f"{prefix}-{n}".encode())
            if resp is not None and resp.result == raft_pb2.PROPOSE_OK:
                ok += 1
                last_index = max(last_index, resp.index)
            else:
                failed += 1
    finally:
        await asyncio.gather(*(c.close() for c in clients.values()))
    return {"sent": count, "ok": ok, "failed": failed, "last_index": last_index, "leader": leader}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nodes", nargs="+", required=True, help="id=host:port for every node")
    parser.add_argument("--count", type=int, default=10)
    parser.add_argument("--prefix", default="write")
    args = parser.parse_args()
    summary = asyncio.run(run(parse_nodes(args.nodes), args.count, args.prefix))
    print(json.dumps(summary))
    sys.exit(0 if summary["failed"] == 0 else 1)


if __name__ == "__main__":
    main()
