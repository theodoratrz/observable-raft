# Python async gRPC client

A small `asyncio`-based client that talks to the Rust Raft nodes over gRPC,
demonstrating concurrent I/O against multiple peers instead of a blocking
one-at-a-time client.

It calls a new client-facing RPC, `GetStatus`, added to `raft.proto`
alongside the internal `RequestVoteRpc`/`AppendEntriesRpc` used by the nodes
to talk to each other. It's read-only and safe to poll at any rate.

## Setup

```bash
cd python_client
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
./generate.sh   # generates raft_pb2.py / raft_pb2_grpc.py from ../src/raft.proto
```

## Usage

Against the local 3-node demo (`cargo run` from the repo root, no env vars):

```bash
python3 monitor.py
```

Against a cluster running elsewhere (e.g. port-forwarded from k3s):

```bash
python3 monitor.py --nodes 127.0.0.1:50051 127.0.0.1:50052 127.0.0.1:50053
python3 monitor.py --once            # single poll, no live table
python3 monitor.py --interval 0.25   # faster refresh
```

## How the concurrency works

`RaftCluster.get_cluster_status()` fans out with `asyncio.gather`:

```python
async def get_cluster_status(self) -> list[NodeStatus]:
    return await asyncio.gather(*(c.get_status() for c in self.clients))
```

Each node gets its own `grpc.aio.Channel`, and all three `GetStatus` calls
are in flight at once. Wall-clock time for a poll is bounded by the slowest
node (or the per-call timeout, default 1s) -- not the sum of all of them.
That matters in particular when a node is down: with 3 nodes and a 1s
timeout, a fully-unreachable cluster still reports back in ~1s rather than ~3s.

`raft_client.py` has no `rich`/CLI dependency and can be imported directly if
you want to script against `GetStatus` yourself (e.g. in a test or a small
health check).
