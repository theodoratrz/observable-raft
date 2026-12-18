"""
Async gRPC client for talking to a Raft node's client-facing GetStatus RPC.

Uses grpc.aio so calls to multiple nodes can be issued concurrently with
asyncio.gather() instead of blocking one-at-a-time -- see monitor.py.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass

import grpc

import raft_pb2
import raft_pb2_grpc


@dataclass
class NodeStatus:
    address: str
    node_id: int
    role: str
    current_term: int
    commit_index: int
    last_log_index: int
    leader_id: int | None
    error: str | None = None

    @property
    def ok(self) -> bool:
        return self.error is None


class RaftNodeClient:
    """A single node's async gRPC connection. One instance per node address."""

    def __init__(self, address: str, timeout: float = 1.0):
        self.address = address
        self.timeout = timeout
        self._channel: grpc.aio.Channel | None = None
        self._stub: raft_pb2_grpc.RaftServiceStub | None = None

    async def _ensure_channel(self) -> raft_pb2_grpc.RaftServiceStub:
        if self._stub is None:
            self._channel = grpc.aio.insecure_channel(self.address)
            self._stub = raft_pb2_grpc.RaftServiceStub(self._channel)
        return self._stub

    async def get_status(self) -> NodeStatus:
        try:
            stub = await self._ensure_channel()
            resp = await stub.GetStatus(raft_pb2.StatusRequest(), timeout=self.timeout)
            return NodeStatus(
                address=self.address,
                node_id=resp.node_id,
                role=resp.role,
                current_term=resp.current_term,
                commit_index=resp.commit_index,
                last_log_index=resp.last_log_index,
                leader_id=resp.leader_id if resp.has_leader else None,
            )
        except grpc.aio.AioRpcError as e:
            return NodeStatus(
                address=self.address,
                node_id=-1,
                role="unreachable",
                current_term=0,
                commit_index=0,
                last_log_index=0,
                leader_id=None,
                error=e.details() or str(e.code()),
            )

    async def propose(self, command: bytes) -> raft_pb2.ProposeResponse:
        """Sends a write. Raises grpc.aio.AioRpcError on transport failures
        (node unreachable, deadline exceeded); any answer from the node,
        including NOT_LEADER, is returned as a ProposeResponse."""
        stub = await self._ensure_channel()
        return await stub.Propose(raft_pb2.ProposeRequest(command=command), timeout=self.timeout)

    async def close(self) -> None:
        if self._channel is not None:
            await self._channel.close()


class RaftCluster:
    """
    Fans out to every node concurrently. This is the concurrency showcase:
    querying N nodes sequentially would take N round-trips; asyncio.gather
    issues them all at once and returns as soon as the slowest one answers.
    """

    def __init__(self, addresses: list[str], timeout: float = 1.0):
        self.clients = [RaftNodeClient(addr, timeout=timeout) for addr in addresses]

    async def get_cluster_status(self) -> list[NodeStatus]:
        return await asyncio.gather(*(c.get_status() for c in self.clients))

    async def close(self) -> None:
        await asyncio.gather(*(c.close() for c in self.clients))
