"""
Live cluster monitor: concurrently polls every node's GetStatus RPC on a
fixed interval and renders the results as a table that refreshes in place.

Usage:
    python monitor.py
    python monitor.py --nodes 127.0.0.1:50051 127.0.0.1:50052 127.0.0.1:50053
    python monitor.py --interval 0.5 --once

Each refresh cycle awaits every node concurrently (asyncio.gather), not
sequentially -- with 3 nodes and a 1s per-node timeout, a fully-down cluster
still reports back in ~1s, not ~3s.
"""
from __future__ import annotations

import argparse
import asyncio
import dataclasses
import json
import os

from rich.console import Console
from rich.live import Live
from rich.table import Table

from raft_client import NodeStatus, RaftCluster

DEFAULT_NODES = [
    "127.0.0.1:50051",
    "127.0.0.1:50052",
    "127.0.0.1:50053",
]


def render_table(statuses: list[NodeStatus]) -> Table:
    table = Table(title="Raft Cluster Status")
    table.add_column("Address")
    table.add_column("Node ID")
    table.add_column("Role")
    table.add_column("Term")
    table.add_column("Commit Idx")
    table.add_column("Last Log Idx")
    table.add_column("Believes Leader Is")

    role_styles = {"leader": "bold green", "candidate": "yellow", "follower": "cyan"}

    for s in statuses:
        if not s.ok:
            table.add_row(s.address, "-", f"[red]unreachable[/red]", "-", "-", "-", s.error or "")
            continue

        style = role_styles.get(s.role, "white")
        table.add_row(
            s.address,
            str(s.node_id),
            f"[{style}]{s.role}[/{style}]",
            str(s.current_term),
            str(s.commit_index),
            str(s.last_log_index),
            str(s.leader_id) if s.leader_id is not None else "unknown",
        )
    return table


async def watch(addresses: list[str], interval: float, once: bool, as_json: bool = False) -> None:
    cluster = RaftCluster(addresses)
    console = Console()
    try:
        if as_json:
            statuses = await cluster.get_cluster_status()
            print(json.dumps([dataclasses.asdict(s) for s in statuses]))
            return
        if once:
            statuses = await cluster.get_cluster_status()
            console.print(render_table(statuses))
            return

        with Live(console=console, refresh_per_second=4) as live:
            while True:
                statuses = await cluster.get_cluster_status()
                live.update(render_table(statuses))
                await asyncio.sleep(interval)
    finally:
        await cluster.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--nodes",
        nargs="+",
        default=os.environ.get("RAFT_NODES", ",".join(DEFAULT_NODES)).split(","),
        help="gRPC addresses of every node, e.g. 127.0.0.1:50051 127.0.0.1:50052",
    )
    parser.add_argument("--interval", type=float, default=1.0, help="Seconds between polls")
    parser.add_argument("--once", action="store_true", help="Poll once and exit instead of watching")
    parser.add_argument("--json", action="store_true", help="Poll once and print JSON (for scripts)")
    args = parser.parse_args()

    asyncio.run(watch(args.nodes, args.interval, args.once, args.json))


if __name__ == "__main__":
    main()
