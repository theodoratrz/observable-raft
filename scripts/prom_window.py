#!/usr/bin/env python3
"""
Server-side view of a time window, from Prometheus: the three SLIs, write
counts by result, elections, slow fsyncs, and alerts that fired.

Usage:
    scripts/prom_window.py --start <unix> --end <unix> [--prometheus http://localhost:9090]
    scripts/prom_window.py --loadgen results/raw/<run>.jsonl   # window of a load run

Needs Prometheus reachable, e.g.
    kubectl -n raft-system port-forward svc/prometheus 9090:9090
Prints one JSON object. Stdlib only.
"""
from __future__ import annotations

import argparse
import json
import math
import sys
import urllib.parse
import urllib.request


def query(base: str, expr: str, at: float) -> list[dict]:
    url = f"{base}/api/v1/query?" + urllib.parse.urlencode({"query": expr, "time": f"{at:.3f}"})
    with urllib.request.urlopen(url, timeout=30) as resp:
        body = json.load(resp)
    if body.get("status") != "success":
        raise RuntimeError(f"query failed: {expr}: {body}")
    return body["data"]["result"]


def scalar(base: str, expr: str, at: float) -> float | None:
    result = query(base, expr, at)
    if not result:
        return None
    value = float(result[0]["value"][1])
    return None if math.isnan(value) else value


def query_range(base: str, expr: str, start: float, end: float, step: float) -> list[dict]:
    url = f"{base}/api/v1/query_range?" + urllib.parse.urlencode(
        {"query": expr, "start": f"{start:.3f}", "end": f"{end:.3f}", "step": f"{step}"}
    )
    with urllib.request.urlopen(url, timeout=60) as resp:
        return json.load(resp)["data"]["result"]


def max_bucket_bound(buckets: dict[str, float]) -> float | None:
    """Upper bound on the largest observation in a window, from cumulative
    histogram bucket increases {le: count}: the smallest bucket that holds
    every observation. None if there were no observations; inf if some fell
    above the highest finite bucket."""
    bounds = sorted((float(le), count) for le, count in buckets.items())
    if not bounds:
        return None
    total = bounds[-1][1]  # le="+Inf"
    if total < 0.5:  # increase() can extrapolate to small fractions
        return None
    for le, count in bounds:
        if count >= total - 0.5:
            return le
    return math.inf


def fsync_by_instance(base: str, w: str, end: float) -> dict:
    """raft_fsync_seconds (the sync call alone) per instance."""
    per: dict[str, dict] = {}
    for r in query(base, f"sum by (instance, le) (increase(raft_fsync_seconds_bucket[{w}]))", end):
        inst = r["metric"].get("instance", "")
        per.setdefault(inst, {})[r["metric"]["le"]] = float(r["value"][1])
    out = {}
    for inst, buckets in sorted(per.items()):
        total = buckets.get("+Inf", 0.0)
        bound = max_bucket_bound(buckets)
        out[inst] = {
            "calls": round(total, 3),
            "over_250ms": round(total - buckets.get("0.25", 0.0), 3),
            "max_at_most_s": None if bound is None else ("+Inf" if math.isinf(bound) else bound),
        }
    return out


def window_report(base: str, start: float, end: float) -> dict:
    seconds = max(1, int(round(end - start)))
    w = f"{seconds}s"

    def by_label(expr: str, label: str) -> dict:
        return {r["metric"].get(label, ""): round(float(r["value"][1]), 3) for r in query(base, expr, end)}

    writes = by_label(f"sum by (result) (increase(raft_proposals_total[{w}]))", "result")
    attempted = sum(v for k, v in writes.items() if k != "not_leader")
    failed = writes.get("timeout", 0) + writes.get("leadership_lost", 0)

    # Alerts: any sample of ALERTS{alertstate="firing"} inside the window,
    # with the first time it was seen firing.
    fired = {}
    for series in query_range(base, 'ALERTS{alertstate="firing"}', start, end + 120, 5):
        name = series["metric"]["alertname"]
        first = float(series["values"][0][0])
        fired[name] = min(first, fired.get(name, first))

    return {
        "window": {"start": start, "end": end, "seconds": seconds},
        "leader_availability": scalar(base, f"avg_over_time(raft:sli_leader_available[{w}])", end),
        "leaderless_seconds": scalar(base, f"count_over_time((raft:sli_leader_available == 0)[{w}:1s])", end) or 0,
        "writes_by_result": writes,
        "write_availability": round(1 - failed / attempted, 6) if attempted else None,
        "write_latency_le_50ms": scalar(
            base,
            f'sum(increase(raft_propose_duration_seconds_bucket{{result="ok",le="0.05"}}[{w}]))'
            f' / sum(increase(raft_propose_duration_seconds_count{{result="ok"}}[{w}]))',
            end,
        ),
        "server_p99_ms": (lambda v: None if v is None else round(v * 1000, 3))(scalar(
            base,
            f'histogram_quantile(0.99, sum by (le) (increase(raft_propose_duration_seconds_bucket{{result="ok"}}[{w}])))',
            end,
        )),
        "elections": by_label(f"increase(raft_elections_won[{w}])", "instance"),
        "max_term": scalar(base, "max(raft_current_term)", end),
        "fsyncs_over_250ms": by_label(
            f'sum by (instance) (increase(raft_storage_sync_seconds_count[{w}]))'
            f' - sum by (instance) (increase(raft_storage_sync_seconds_bucket{{le="0.25"}}[{w}]))',
            "instance",
        ),
        "fsyncs_total": by_label(f"sum by (instance) (increase(raft_storage_sync_seconds_count[{w}]))", "instance"),
        # fsync_* use raft_fsync_seconds, the sync call alone; the two above
        # use raft_storage_sync_seconds (write + sync).
        "fsync": fsync_by_instance(base, w, end),
        "alerts_fired_first_seen": fired,
        "notes": "increase() extrapolates to the window edges, so counts can be fractional.",
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--prometheus", default="http://localhost:9090")
    parser.add_argument("--start", type=float)
    parser.add_argument("--end", type=float)
    parser.add_argument("--loadgen", help="loadgen .jsonl file; uses its summary's start and duration")
    args = parser.parse_args()
    if args.loadgen:
        with open(args.loadgen) as f:
            summary = [json.loads(line) for line in f if '"summary"' in line][-1]
        args.start = summary["wall_start"]
        args.end = summary["wall_start"] + summary["duration_s"]
    if args.start is None or args.end is None:
        parser.error("give --start and --end, or --loadgen")
    json.dump(window_report(args.prometheus.rstrip("/"), args.start, args.end), sys.stdout, indent=2)
    print()


if __name__ == "__main__":
    main()
