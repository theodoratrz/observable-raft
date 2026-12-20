"""Tests for chaos_analyze.py on a synthetic run directory (stdlib unittest).
Run: python3 -m unittest -v scripts/test_chaos_analyze.py"""
from __future__ import annotations

import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import chaos_analyze as ca  # noqa: E402

T = 1_797_600_000.0  # injection time


def stamp(t: float) -> str:
    import datetime as dt
    d = dt.datetime.fromtimestamp(t, dt.timezone.utc)
    return d.strftime("%Y-%m-%dT%H:%M:%S.") + f"{round((t % 1) * 1e9):09d}Z"


def tracing(msg: str, **fields) -> str:
    """A line as tracing_subscriber::fmt() prints it, ANSI colours included."""
    kv = " ".join(f"\x1b[3m{k}\x1b[0m\x1b[2m=\x1b[0m{v}" for k, v in fields.items())
    return f"\x1b[2m2026-12-18T00:00:00.000000Z\x1b[0m \x1b[32m INFO\x1b[0m \x1b[2mraft::node\x1b[0m\x1b[2m:\x1b[0m {msg} {kv}"


def write_json(path: str, value) -> None:
    with open(path, "w") as f:
        json.dump(value, f)


def write_run(d: str, *, new_leader: bool = True) -> None:
    os.makedirs(os.path.join(d, "logs"))
    meta = {
        "scenario": "kill-leader", "label": "", "target": "raft-cluster-0",
        "settings": {"rate": 50, "pre_s": 60, "hold_s": 30, "post_s": 60, "delay_ms": 200, "grace_s": 30},
        "leader_before": {"pod": "raft-cluster-0", "term": 106},
        "run_start": T - 70, "inject": T, "inject_done": T + 0.05, "heal": None,
    }
    write_json(os.path.join(d, "meta.json"), meta)
    start = T - 60
    load = [
        {"type": "second", "t": 0},
        {"type": "event", "sched": T - 30, "latency_ms": 5.0, "outcome": "rpc_deadline"},  # before: unrelated
        {"type": "event", "sched": T - 0.2, "latency_ms": 900.0, "outcome": "leadership_lost"},  # in flight at inject
        {"type": "event", "sched": T + 0.1, "latency_ms": 700.0, "outcome": "ok"},  # slow
        {"type": "event", "sched": T + 0.3, "latency_ms": 1000.0, "outcome": "client_deadline"},
        {"type": "event", "sched": T + 0.5, "latency_ms": 800.0, "outcome": "client_deadline"},
        {"type": "summary", "wall_start": start, "duration_s": 150, "sent": 7500, "ok": 7496, "failed": 4,
         "error_ratio": 0.000533, "failure_reasons": {"rpc_deadline": 1, "leadership_lost": 1, "client_deadline": 2},
         "latency_ms": {"p50": 5.0, "p99": 20.0, "max": 1000.0}, "settings": {"slow_ms": 100.0}},
    ]
    with open(os.path.join(d, "load.jsonl"), "w") as f:
        f.writelines(json.dumps(x) + "\n" for x in load)
    prom = {
        "leader_availability": 1 - 2 / 150, "leaderless_seconds": 2,
        "writes_by_result": {"ok": 7496, "timeout": 0, "leadership_lost": 1, "not_leader": 3},
        "write_availability": 0.999867, "write_latency_le_50ms": 0.999, "server_p99_ms": 7.0,
        "elections": {}, "max_term": 107, "fsyncs_over_250ms": {},
        "alerts_fired_first_seen": {"RaftNodeDown": T + 75.0, "OldAlert": T - 3600},
        "fsync": {
            "raft-cluster-1.raft:9090": {"calls": 9000.0, "over_250ms": 2.0, "max_at_most_s": 1.0},
            "raft-cluster-2.raft:9090": {"calls": 9000.0, "over_250ms": 0.0, "max_at_most_s": 0.01},
        },
    }
    write_json(os.path.join(d, "prom.json"), prom)
    alerts = [
        {"status": "firing", "alertname": "RaftNodeDown", "received_at": T + 80.5},
        {"status": "firing", "alertname": "RaftNodeDown", "received_at": T + 90.0},
        {"status": "firing", "alertname": "Stale", "received_at": T - 999},  # before this run
        {"status": "resolved", "alertname": "Other", "received_at": T + 10},
    ]
    write_json(os.path.join(d, "alerts.json"), alerts)
    logs = {
        "raft-cluster-0.previous.log": [(T - 500, tracing("Node became leader", node_id=1, term=106))],
        "raft-cluster-0.log": [
            (T + 1.5, tracing("Starting single Raft node")),
            (T + 1.6, tracing("Restored persistent Raft state", term=107)),
        ],
        "raft-cluster-1.log": [(T + 0.4, tracing("Candidate sending RequestVote", node_id=2, current_term=107))],
        "raft-cluster-2.log": [],
    }
    logs["raft-cluster-1.log"] += [
        (T + 0.2, tracing("Slow fsync", node_id=2, op='"append"', call='"sync_data"', seconds=0.31)),
        (T + 0.25, tracing("Slow fsync", node_id=2, op='"meta"', call='"dir_sync_all"', seconds=0.92)),
        (T - 900, tracing("Slow fsync", node_id=2, op='"append"', call='"sync_data"', seconds=4.0)),  # before load
    ]
    if new_leader:
        logs["raft-cluster-1.log"].append((T + 0.812, tracing("Node became leader", node_id=2, term=107)))
    for name, lines in logs.items():
        with open(os.path.join(d, "logs", name), "w") as f:
            f.writelines(f"{stamp(t)} {text}\n" for t, text in lines)


class AnalyzeTests(unittest.TestCase):
    def test_kill_leader_run(self):
        with tempfile.TemporaryDirectory() as d:
            write_run(d)
            a = ca.analyze(d)
        nl = a["leadership"]["new_leader"]
        self.assertEqual((nl["pod"], nl["node_id"], nl["term"]), ("raft-cluster-1", 2, 107))
        self.assertAlmostEqual(nl["seconds_after_inject"], 0.812, places=3)
        self.assertEqual(a["leadership"]["candidacies_after_inject"], 1)
        # the election before the run's load window is not counted
        self.assertEqual(len(a["leadership"]["elections_won_during_load"]), 1)

        tp = a["target_process"]
        self.assertFalse(tp["shutdown_signal_logged"])
        self.assertTrue(tp["restarted"] and tp["restored_persistent_state"])
        self.assertAlmostEqual(tp["seconds_to_restart"], 1.5, places=3)

        c = a["client"]
        self.assertEqual(c["failed_before_inject"], 1)
        self.assertEqual(c["failed_after_inject"], 3)
        self.assertEqual(c["failed_after_inject_by_reason"], {"leadership_lost": 1, "client_deadline": 2})
        self.assertEqual(c["slow_ok_after_inject_over_100ms"], 1)
        self.assertAlmostEqual(c["impact_seconds"], 1.3, places=3)  # T+0.3 + 1.0s
        self.assertAlmostEqual(c["first_failure_sched_after_inject"], -0.2, places=3)

        s = a["slo"]
        self.assertAlmostEqual(s["leader_availability"]["budget_30d_used_pct"], 100 * 2 / 2592, places=3)
        self.assertFalse(s["leader_availability"]["held_in_window"])  # 98.7% over 150s
        self.assertTrue(s["write_availability"]["held_in_window"])
        self.assertEqual(s["write_availability"]["server_failed"], 1)
        self.assertTrue(s["write_latency"]["held_in_window"])

        al = a["alerts"]
        self.assertEqual(al["fired_prometheus"], {"RaftNodeDown": {"first_firing": T + 75.0, "seconds_after_inject": 75.0}})
        self.assertEqual(al["delivered_to_sink"], {"RaftNodeDown": {"received_at": T + 80.5, "seconds_after_inject": 80.5}})
        self.assertIn("first election after inject: raft-cluster-1 term 107 after 0.812s (1 won during load)", ca.brief(a))

        f = a["fsync"]
        self.assertEqual(f["max_s_any_pod"], 0.92)
        one = f["per_pod"]["raft-cluster-1"]
        self.assertEqual((one["over_250ms_logged"], one["over_250ms_prometheus"]), (2, 2.0))
        self.assertEqual((one["max_s_logged"], one["max_at_most_s_prometheus"]), (0.92, 1.0))
        self.assertEqual(one["slow_calls"][1]["call"], "dir_sync_all")
        two = f["per_pod"]["raft-cluster-2"]
        self.assertEqual((two["over_250ms_logged"], two["max_s_logged"], two["max_at_most_s_prometheus"]), (0, None, 0.01))
        self.assertIn("slowest fsync 0.92s", ca.brief(a))

    def test_no_election(self):
        with tempfile.TemporaryDirectory() as d:
            write_run(d, new_leader=False)
            a = ca.analyze(d)
        self.assertIsNone(a["leadership"]["new_leader"])
        self.assertIn("no election", ca.brief(a))


class TableTests(unittest.TestCase):
    def test_row_from_saved_analysis(self):
        with tempfile.TemporaryDirectory() as d:
            write_run(d)
            write_json(os.path.join(d, "burn.json"), {
                str(T): {"leader_availability:error_ratio_6h": 0.0005, "write_availability:error_ratio_6h": 0.002},
                str(T + 100): {"leader_availability:error_ratio_6h": 0.9, "write_availability:error_ratio_6h": 0.9}})
            prom = ca.load_json(os.path.join(d, "prom.json"))
            prom["alerts_fired_first_seen"]["RaftEarlier"] = T - 30  # firing before inject
            write_json(os.path.join(d, "prom.json"), prom)
            write_json(os.path.join(d, "analysis.json"), ca.analyze(d))
            lines = ca.table([d]).splitlines()
        self.assertEqual(len(lines), 3)
        cells = [c.strip() for c in lines[2].strip("|").split("|")]
        row = dict(zip(ca.TABLE_HEADER, cells))
        self.assertEqual(row["run"], "kill-leader " + os.path.basename(d))  # no label: the folder name
        self.assertEqual(row["target"], "0")
        self.assertEqual(row["1st election s"], "0.81")
        self.assertEqual(row["failed / sent (server-counted)"], "3 / 7500 (1)")
        self.assertEqual(row["alerts fired after inject (delay)"], "NodeDown 75s (sink 80s)")
        self.assertEqual(row["already firing at inject"], "Earlier")
        # the context at injection, not the one at the end; burn rate = ratio / (1 - objective)
        self.assertEqual(row["6h burn at inject (leader / writes)"], "0.50 / 2.00")
        self.assertEqual(row["fsync >250ms / max"], "2 / ≤1000ms")

    def test_row_without_burn_context(self):
        with tempfile.TemporaryDirectory() as d:
            write_run(d)
            write_json(os.path.join(d, "analysis.json"), ca.analyze(d))
            row = dict(zip(ca.TABLE_HEADER, [c.strip() for c in ca.table([d]).splitlines()[2].strip("|").split("|")]))
        self.assertEqual(row["6h burn at inject (leader / writes)"], "n/a / n/a")


class ParseTests(unittest.TestCase):
    def test_timestamps(self):
        self.assertAlmostEqual(ca.parse_timestamp("2026-12-18T15:00:00.123456789Z") % 60, 0.123456789, places=6)
        self.assertEqual(ca.parse_timestamp("2026-12-18T15:00:00Z"), ca.parse_timestamp("2026-12-18T16:00:00+01:00"))
        with self.assertRaises(ValueError):
            ca.parse_timestamp("not-a-time")

    def test_pod_of_instance(self):
        self.assertEqual(ca.pod_of("raft-cluster-2.raft:9090"), "raft-cluster-2")


if __name__ == "__main__":
    unittest.main()
