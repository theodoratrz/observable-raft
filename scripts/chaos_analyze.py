#!/usr/bin/env python3
"""
Helpers for scripts/chaos.sh, and the analysis of one chaos run.

Subcommands:
    leader  --prometheus URL          print "<pod> <term>" of the current leader
    steady  --prometheus URL          exit 1 unless the cluster is in steady state
    context --prometheus URL --at T.. burn-rate context (error ratios) at times T
    analyze <run dir>                 analysis.json for a run (offline, from files)
    brief   <analysis.json>           one-paragraph human summary
    table   <run dir>...              markdown table, one row per run (docs/results.md)

All times are Unix seconds on the Docker VM clock, the clock used by pod log
timestamps, loadgen and Prometheus. Stdlib only.
"""
from __future__ import annotations

import argparse
import datetime as dt
import glob
import json
import os
import re
import sys
import urllib.parse
import urllib.request

# docs/slo.md
OBJECTIVES = {"leader_availability": 0.999, "write_availability": 0.999, "write_latency": 0.99}
DAYS_30 = 30 * 86400
# Fast-burn page: burn rate >= 14.4 over both 1h and 5m (docs/slo.md). For the
# leader SLI that is this many leaderless seconds inside each window.
FAST_BURN = 14.4
LEADERLESS_SECONDS_TO_PAGE = {"1h": FAST_BURN * 0.001 * 3600, "5m": FAST_BURN * 0.001 * 300}

ANSI = re.compile(r"\x1b\[[0-9;]*m")
LOG_PATTERNS = {
    "became_leader": re.compile(r"Node became leader.*?node_id=(\d+).*?term=(\d+)"),
    "candidate": re.compile(r"Candidate sending RequestVote.*?node_id=(\d+).*?current_term=(\d+)"),
    "shutdown_signal": re.compile(r"Shutdown signal received"),
    "restored_state": re.compile(r"Restored persistent Raft state"),
    "starting": re.compile(r"Starting single Raft node"),
    "slow_fsync": re.compile(r'Slow fsync.*?op="?(\w+)"?.*?call="?(\w+)"?.*?seconds=([0-9.eE+-]+)'),
}


# ---- Prometheus ----------------------------------------------------------------

def prom_query(base: str, expr: str, at: float | None = None) -> list[dict]:
    params = {"query": expr}
    if at is not None:
        params["time"] = f"{at:.3f}"
    with urllib.request.urlopen(f"{base}/api/v1/query?" + urllib.parse.urlencode(params), timeout=30) as resp:
        body = json.load(resp)
    if body.get("status") != "success":
        raise RuntimeError(f"query failed: {expr}: {body}")
    return body["data"]["result"]


def pod_of(instance: str) -> str:
    return instance.split(".", 1)[0].split(":", 1)[0]


def current_leader(base: str) -> tuple[str, int]:
    """The leader with the highest term (a partitioned old leader can still
    report raft_is_leader=1 in an older term)."""
    terms = {r["metric"]["instance"]: int(float(r["value"][1])) for r in prom_query(base, "raft_current_term")}
    leaders = [r["metric"]["instance"] for r in prom_query(base, "raft_is_leader == 1")]
    if not leaders:
        raise SystemExit("no leader reported by any node")
    best = max(leaders, key=lambda i: terms.get(i, -1))
    return pod_of(best), terms.get(best, -1)


def steady(base: str) -> None:
    pod, term = current_leader(base)
    worst = prom_query(base, "min_over_time(raft:sli_leader_available[2m])")
    up = prom_query(base, 'count(up{job="raft"} == 1)')
    problems = []
    if not worst or float(worst[0]["value"][1]) < 1:
        problems.append("a leaderless second in the last 2 minutes")
    if not up or int(float(up[0]["value"][1])) != 3:
        problems.append("not all 3 Raft targets are up")
    if problems:
        raise SystemExit("not in steady state: " + "; ".join(problems))
    print(f"steady: leader {pod} term {term}, 3/3 targets up, no leaderless second in 2m")


def context(base: str, times: list[float]) -> dict:
    out = {}
    for t in times:
        snap = {}
        for slo in ("leader_availability", "write_availability", "write_latency"):
            for w in ("5m", "1h", "6h"):
                r = prom_query(base, f"raft:{slo}:error_ratio_{w}", t)
                snap[f"{slo}:error_ratio_{w}"] = float(r[0]["value"][1]) if r else None
        out[f"{t:.3f}"] = snap
    return out


# ---- logs ------------------------------------------------------------------------

def parse_timestamp(s: str) -> float:
    """RFC 3339 with up to nanoseconds, as kubectl logs --timestamps prints."""
    m = re.fullmatch(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d+))?(Z|[+-]\d\d:\d\d)", s)
    if not m:
        raise ValueError(f"bad timestamp: {s!r}")
    base, frac, tz = m.groups()
    tz = "+00:00" if tz == "Z" else tz
    t = dt.datetime.fromisoformat(base + tz).timestamp()
    return t + (float("0." + frac) if frac else 0.0)


def parse_logs(paths: list[str]) -> list[dict]:
    """Interesting lines from raft pod logs written with --timestamps."""
    events = []
    for path in paths:
        name = os.path.basename(path)
        pod = name.split(".", 1)[0]
        container = "previous" if name.endswith(".previous.log") else "current"
        with open(path, errors="replace") as f:
            for line in f:
                stamp, _, rest = line.rstrip("\n").partition(" ")
                try:
                    t = parse_timestamp(stamp)
                except ValueError:
                    continue
                text = ANSI.sub("", rest)
                for kind, pattern in LOG_PATTERNS.items():
                    m = pattern.search(text)
                    if m:
                        e = {"t": t, "pod": pod, "container": container, "kind": kind}
                        if kind in ("became_leader", "candidate"):
                            e["node_id"], e["term"] = int(m.group(1)), int(m.group(2))
                        elif kind == "slow_fsync":
                            e["op"], e["call"], e["seconds"] = m.group(1), m.group(2), float(m.group(3))
                        events.append(e)
    events.sort(key=lambda e: e["t"])
    return events


# ---- analysis ----------------------------------------------------------------------

def load_json(path: str):
    with open(path) as f:
        return json.load(f)


def read_jsonl(path: str) -> list[dict]:
    with open(path) as f:
        return [json.loads(line) for line in f if line.strip().startswith("{")]


def r3(v):
    return None if v is None else round(v, 3)


def analyze(run_dir: str) -> dict:
    meta = load_json(os.path.join(run_dir, "meta.json"))
    load = read_jsonl(os.path.join(run_dir, "load.jsonl"))
    prom = load_json(os.path.join(run_dir, "prom.json"))
    alerts = load_json(os.path.join(run_dir, "alerts.json"))
    burn_path = os.path.join(run_dir, "burn.json")
    burn = load_json(burn_path) if os.path.exists(burn_path) else None
    logs = parse_logs(sorted(glob.glob(os.path.join(run_dir, "logs", "*.log"))))

    inject = meta["inject"]
    summary = next(line for line in load if line["type"] == "summary")
    events = [line for line in load if line["type"] == "event"]
    slow_ms = summary["settings"]["slow_ms"]
    load_start = summary["wall_start"]
    load_end = load_start + summary["duration_s"]

    # -- leadership
    elections = [e for e in logs if e["kind"] == "became_leader" and load_start <= e["t"] <= load_end + 5]
    after = [e for e in elections if e["t"] >= inject]
    new_leader = None
    if after:
        e = after[0]
        new_leader = {"node_id": e["node_id"], "pod": e["pod"], "term": e["term"],
                      "at": r3(e["t"]), "seconds_after_inject": r3(e["t"] - inject)}
    candidacies = [e for e in logs if e["kind"] == "candidate" and inject <= e["t"] <= load_end + 5]
    target_logs = [e for e in logs if e["pod"] in meta["target"].split(",")]

    # -- client
    def bad(e):
        return e["outcome"] != "ok"

    def affected(e):  # still in flight at or after the injection
        return e["sched"] + e["latency_ms"] / 1000 >= inject

    hit = [e for e in events if affected(e)]
    hit_bad = [e for e in hit if bad(e)]
    before_bad = [e for e in events if not affected(e) and bad(e)]
    reasons: dict[str, int] = {}
    for e in hit_bad:
        reasons[e["outcome"]] = reasons.get(e["outcome"], 0) + 1
    impact_end = max((e["sched"] + e["latency_ms"] / 1000 for e in hit), default=None)
    client = {
        "sent": summary["sent"],
        "ok": summary["ok"],
        "failed": summary["failed"],
        "failure_reasons": summary["failure_reasons"],
        "failed_before_inject": len(before_bad),
        "failed_after_inject": len(hit_bad),
        "failed_after_inject_by_reason": reasons,
        f"slow_ok_after_inject_over_{slow_ms:g}ms": len([e for e in hit if not bad(e)]),
        "first_failure_sched_after_inject": r3(min((e["sched"] - inject for e in hit_bad), default=None)),
        "impact_seconds": r3(None if impact_end is None else impact_end - inject),
        "impact_definition": f"from injection to the completion of the last request that failed or took > {slow_ms:g}ms",
        "latency_ms": summary["latency_ms"],
        "error_ratio": summary["error_ratio"],
    }

    # -- SLOs: the run window against each objective, and the share of a
    # 30-day error budget this run used.
    rate = meta["settings"]["rate"]
    writes = prom.get("writes_by_result") or {}
    server_failed = writes.get("timeout", 0) + writes.get("leadership_lost", 0)
    server_ok = writes.get("ok", 0)
    leaderless = prom.get("leaderless_seconds") or 0
    le50 = prom.get("write_latency_le_50ms")
    slo = {
        "leader_availability": {
            "objective": OBJECTIVES["leader_availability"],
            "window_value": prom.get("leader_availability"),
            "leaderless_seconds": leaderless,
            "budget_30d_used_pct": r3(100 * leaderless / (DAYS_30 * (1 - OBJECTIVES["leader_availability"]))),
        },
        "write_availability": {
            "objective": OBJECTIVES["write_availability"],
            "window_value_server": prom.get("write_availability"),
            "window_value_client": r3(summary["ok"] / summary["sent"]) if summary["sent"] else None,
            "server_failed": r3(server_failed),
            # Budget in requests depends on 30 days of traffic; assumes this
            # run's rate for the whole month.
            "budget_30d_used_pct_at_run_rate": r3(
                100 * server_failed / (rate * DAYS_30 * (1 - OBJECTIVES["write_availability"]))),
        },
        "write_latency": {
            "objective": OBJECTIVES["write_latency"],
            "window_value": le50,
            "server_slow": None if le50 is None else r3(server_ok * (1 - le50)),
            "budget_30d_used_pct_at_run_rate": None if le50 is None else r3(
                100 * server_ok * (1 - le50) / (rate * DAYS_30 * (1 - OBJECTIVES["write_latency"]))),
        },
    }
    for name, s in slo.items():
        v = s.get("window_value", s.get("window_value_server"))
        s["held_in_window"] = None if v is None else v >= s["objective"]

    # -- alerts
    fired_prom = {name: {"first_firing": r3(t), "seconds_after_inject": r3(t - inject)}
                  for name, t in (prom.get("alerts_fired_first_seen") or {}).items() if t >= meta["run_start"]}
    fired_sink: dict[str, dict] = {}
    for a in alerts:
        if a.get("status") == "firing" and a["received_at"] >= meta["run_start"]:
            name = a["alertname"]
            if name not in fired_sink or a["received_at"] < fired_sink[name]["received_at"]:
                fired_sink[name] = {"received_at": r3(a["received_at"]),
                                    "seconds_after_inject": r3(a["received_at"] - inject)}

    return {
        "run": os.path.basename(os.path.normpath(run_dir)),
        "scenario": meta["scenario"],
        "settings": meta["settings"],
        "target": meta["target"],
        "leader_before": meta["leader_before"],
        "times": {"load_start": r3(load_start), "inject": r3(inject), "inject_done": r3(meta.get("inject_done")),
                  "heal": r3(meta.get("heal")), "load_end": r3(load_end)},
        "leadership": {
            "new_leader": new_leader,
            "elections_won_during_load": [{"pod": e["pod"], "term": e["term"], "seconds_after_inject": r3(e["t"] - inject)}
                                          for e in elections],
            "candidacies_after_inject": len(candidacies),
            "leaderless_seconds_prometheus": leaderless,
            "note": "Prometheus samples the leader SLI every 1s, so leaderless periods are 1s-quantised; "
                    "new_leader.seconds_after_inject comes from the pod log timestamp.",
        },
        "target_process": {
            "shutdown_signal_logged": any(e["kind"] == "shutdown_signal" for e in target_logs),
            "restarted": any(e["kind"] == "starting" and e["t"] >= inject for e in target_logs),
            "restored_persistent_state": any(e["kind"] == "restored_state" and e["t"] >= inject for e in target_logs),
            "seconds_to_restart": r3(min((e["t"] - inject for e in target_logs
                                          if e["kind"] == "starting" and e["t"] >= inject), default=None)),
        },
        "client": client,
        "slo": slo,
        "alerts": {
            "fired_prometheus": fired_prom,
            "delivered_to_sink": fired_sink,
            "leaderless_seconds_needed_to_page": LEADERLESS_SECONDS_TO_PAGE,
            "burn_context": burn,
        },
        "server": {k: prom.get(k) for k in ("server_p99_ms", "elections", "max_term", "fsyncs_over_250ms")},
        "fsync": fsync_summary(logs, prom, load_start, load_end),
    }


def fsync_summary(logs: list[dict], prom: dict, start: float, end: float) -> dict:
    """fsync calls (the sync alone) per pod during the load: exact durations
    of those over 250ms from the "Slow fsync" log lines, and the histogram's
    call count, count over 250ms and bound on the max from Prometheus."""
    slow = [e for e in logs if e["kind"] == "slow_fsync" and start <= e["t"] <= end + 5]
    pods = sorted({pod_of(i) for i in (prom.get("fsync") or {})} | {e["pod"] for e in slow})
    per_pod = {}
    for pod in pods:
        mine = [e for e in slow if e["pod"] == pod]
        hist = next((v for i, v in (prom.get("fsync") or {}).items() if pod_of(i) == pod), {})
        per_pod[pod] = {
            "calls": hist.get("calls"),
            "over_250ms_prometheus": hist.get("over_250ms"),
            "over_250ms_logged": len(mine),
            "max_s_logged": r3(max((e["seconds"] for e in mine), default=None)),
            "max_at_most_s_prometheus": hist.get("max_at_most_s"),
            "slow_calls": [{"seconds": r3(e["seconds"]), "op": e["op"], "call": e["call"], "at": r3(e["t"])} for e in mine],
        }
    worst = max((e["seconds"] for e in slow), default=None)
    return {"per_pod": per_pod, "max_s_any_pod": r3(worst),
            "note": "max_s_logged is exact but only covers calls over 250ms; below that the "
                    "histogram bound max_at_most_s_prometheus is the only figure."}


def brief(a: dict) -> str:
    nl = a["leadership"]["new_leader"]
    c = a["client"]
    fired = sorted(a["alerts"]["fired_prometheus"])
    return (
        f"{a['scenario']} on {a['target']} (leader before: {a['leader_before']['pod']} term {a['leader_before']['term']}): "
        + (f"first election after inject: {nl['pod']} term {nl['term']} after {nl['seconds_after_inject']}s "
           f"({len(a['leadership']['elections_won_during_load'])} won during load); " if nl else "no election; ")
        + f"leaderless {a['leadership']['leaderless_seconds_prometheus']}s (Prometheus); "
        + f"client failed {c['failed']}/{c['sent']} ({c['failed_after_inject']} after inject, "
        + f"by reason {c['failed_after_inject_by_reason']}); impact {c['impact_seconds']}s; "
        + "SLO held in window: " + ", ".join(f"{k}={v['held_in_window']}" for k, v in a["slo"].items()) + "; "
        + (f"alerts fired: {', '.join(fired)}" if fired else "no alert fired")
        + (f"; slowest fsync {a['fsync']['max_s_any_pod']}s" if a.get("fsync", {}).get("max_s_any_pod") else "; no fsync over 250ms")
    )


def table_row(a: dict, label: str) -> list[str]:
    """One run as table cells. Every figure comes from its analysis.json."""
    lead, tp, c, al = a["leadership"], a["target_process"], a["client"], a["alerts"]
    nl = lead["new_leader"]
    lat = c["latency_ms"]
    broken = [k for k, v in a["slo"].items() if not v["held_in_window"]]
    caused = sorted(k for k, v in al["fired_prometheus"].items() if v["seconds_after_inject"] >= 0)
    before = sorted(k for k, v in al["fired_prometheus"].items() if v["seconds_after_inject"] < 0)
    delivered = {k: v["seconds_after_inject"] for k, v in al["delivered_to_sink"].items()}
    # chaos.sh asks for the context at the injection time first, then at the end.
    ctx = al["burn_context"] or {}
    burn = ctx[min(ctx, key=float)] if ctx else {}

    def fired(name: str) -> str:
        s = f"{short_alert(name)} {al['fired_prometheus'][name]['seconds_after_inject']:.0f}s"
        return s + (f" (sink {delivered[name]:.0f}s)" if name in delivered else " (no notification)")

    def burn_rate(sli: str) -> str:
        ratio = burn.get(f"{sli}:error_ratio_6h")
        return "n/a" if ratio is None else f"{ratio / (1 - OBJECTIVES[sli]):.2f}"

    fs = a["fsync"]
    over = sum(v["over_250ms_logged"] for v in fs["per_pod"].values())
    bound = max((v["max_at_most_s_prometheus"] or 0) for v in fs["per_pod"].values())
    return [
        label,
        ",".join(t.removeprefix("raft-cluster-") for t in a["target"].split(",")) if a["target"] else "-",
        "-" if tp.get("seconds_to_restart") is None else f"{tp['seconds_to_restart']:.1f}",
        "-" if nl is None else f"{nl['seconds_after_inject']:.2f}",
        f"{len(lead['elections_won_during_load'])} / {lead['candidacies_after_inject']}",
        f"{lead['leaderless_seconds_prometheus']:.0f}",
        f"{c['failed_after_inject']} / {c['sent']} ({a['slo']['write_availability']['server_failed']:.0f})",
        f"{lat['p99']:.0f} / {lat['max']:.0f}",
        ", ".join(SLO_SHORT[k] for k in broken) or "held",
        "; ".join(fired(n) for n in caused) or "none",
        ", ".join(short_alert(n) for n in before) or "none",
        f"{burn_rate('leader_availability')} / {burn_rate('write_availability')}",
        f"{a['server']['max_term']:.0f}",
        f"{over} / ≤{bound * 1000:.0f}ms",
    ]


SLO_SHORT = {"leader_availability": "leader", "write_availability": "writes", "write_latency": "latency"}
TABLE_HEADER = [
    "run", "target", "restart s", "1st election s", "won / candidacies", "leaderless s",
    "failed / sent (server-counted)", "p99 / max ms", "SLO broken in window", "alerts fired after inject (delay)",
    "already firing at inject", "6h burn at inject (leader / writes)", "term after",
    "fsync >250ms / max",
]


def short_alert(name: str) -> str:
    return name.removeprefix("Raft")


def table(run_dirs: list[str]) -> str:
    lines = ["| " + " | ".join(TABLE_HEADER) + " |", "|" + "---|" * len(TABLE_HEADER)]
    for d in run_dirs:
        a = load_json(os.path.join(d, "analysis.json"))
        label = load_json(os.path.join(d, "meta.json")).get("label") or os.path.basename(d.rstrip("/"))
        label = f"{a['scenario']} {label}"
        lines.append("| " + " | ".join(table_row(a, label)) + " |")
    return "\n".join(lines)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    for name in ("leader", "steady", "context"):
        s = sub.add_parser(name)
        s.add_argument("--prometheus", default="http://localhost:9090")
        if name == "context":
            s.add_argument("--at", type=float, action="append", required=True)
    sub.add_parser("analyze").add_argument("run_dir")
    sub.add_parser("brief").add_argument("analysis")
    sub.add_parser("table").add_argument("run_dirs", nargs="+")
    args = p.parse_args()
    if args.cmd == "leader":
        pod, term = current_leader(args.prometheus.rstrip("/"))
        print(pod, term)
    elif args.cmd == "steady":
        steady(args.prometheus.rstrip("/"))
    elif args.cmd == "context":
        json.dump(context(args.prometheus.rstrip("/"), args.at), sys.stdout, indent=2)
        print()
    elif args.cmd == "analyze":
        json.dump(analyze(args.run_dir), sys.stdout, indent=2)
        print()
    elif args.cmd == "table":
        print(table(args.run_dirs))
    else:
        print(brief(load_json(args.analysis)))


if __name__ == "__main__":
    main()
