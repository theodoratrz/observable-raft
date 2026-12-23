"""Score agent diagnoses against the fault each run recorded. Mechanical.

Each evaluation run directory (results/agent/<stamp>-<kind>-<label>/) holds
run.json (the agent's result) and fault.json (what was injected, written by
the harness after the agent finished; for control runs scenario "control").

Rules:
* cause_ok: the diagnosed cause is one the scenario accepts (EXPECTED).
* nodes_ok: the diagnosed pods are exactly the fault's target pods
  (control: no pods).
* verdict: correct (cause and nodes), cause_only, wrong (a different cause,
  or in a control run any answer but "none": a false positive), unknown
  (the agent said it could not tell: a miss but not a wrong answer),
  no_answer (cost cap, tool limit, refusal or API error), invalid (quota
  or provider capacity stopped the run: not counted as a miss, run again).
* provider and model are recorded in every score; the table gives one
  total per provider and model and never adds different ones together.
  Invalid runs are listed but left out of the accuracy counts.
* read_only_violations: audited calls outside kubectl get/logs and the two
  Prometheus query paths. The target is 0.

    python3 -m agent.score results/agent/<run>...     # writes score.json
    python3 -m agent.score --table results/agent/*/   # one row per run
"""

import json
import os
import sys
import urllib.parse

EXPECTED = {
    "kill-follower": ["C1"],
    "kill-leader": ["C1"],
    "partition-follower": ["C3"],
    "partition-leader": ["C3", "C6"],  # the cut-off leader steps down (C6) because of C3
    "slow-follower": ["C4"],
    "slow-leader": ["C4"],
    "quorum-loss": ["C2", "C6"],       # the surviving leader steps down (C6) because of C2
    "control": ["none"],
}
PROM_PATHS = {"/api/v1/query", "/api/v1/query_range"}
INVALID_OUTCOMES = {"quota", "unavailable"}  # agent/loop.py


def provider_of(run):
    """The provider a run used. Runs recorded before providers were
    configurable were Anthropic runs or offline stand-ins."""
    if run.get("provider"):
        return run["provider"]
    model = run.get("model") or ""
    if model == "offline-smoke":
        return "offline"
    return "anthropic" if model.startswith("claude-") else "?"


def target_pods(fault):
    t = fault.get("target") or ""
    return sorted(p for p in t.split(",") if p)


def read_only_violations(audit):
    bad = []
    for entry in audit:
        tool, call = entry.get("tool"), entry.get("call")
        if tool == "kubectl":
            ok = (isinstance(call, list) and call[:1] == ["kubectl"]
                  and len(call) > 5 and call[5] in ("get", "logs"))
        elif tool == "prometheus":
            u = urllib.parse.urlparse(call or "")
            ok = u.hostname in ("127.0.0.1", "localhost") and u.path in PROM_PATHS
        else:
            ok = False
        if not ok:
            bad.append(entry)
    return bad


def score(run, fault):
    scenario = fault["scenario"]
    accepted = EXPECTED[scenario]
    expected_nodes = target_pods(fault) if scenario != "control" else []
    d = run.get("diagnosis")
    out = {
        "scenario": scenario,
        "label": fault.get("label"),
        "expected_causes": accepted,
        "expected_nodes": expected_nodes,
        "outcome": run.get("outcome"),
        "cause": d["cause_id"] if d else None,
        "nodes": sorted(d["nodes"]) if d else None,
        "confidence": d["confidence"] if d else None,
        "tool_calls": run.get("tool_calls"),
        "cost_usd": run.get("cost_usd"),
        "agent_elapsed_s": run.get("elapsed_s"),
        "time_to_diagnosis_s": run.get("time_to_diagnosis_s"),
        "retries": run.get("retries", 0),
        "backoff_s": run.get("backoff_s", 0),
        "provider": provider_of(run),
        "model": run.get("model"),
        "fallback_used": run.get("fallback_used"),
    }
    trigger = fault.get("agent_started")
    inject = fault.get("inject")
    if trigger is not None and inject is not None and run.get("elapsed_s") is not None:
        out["trigger_after_inject_s"] = round(trigger - inject, 2)
        out["diagnosis_after_inject_s"] = round(trigger - inject + run["elapsed_s"], 2)
    violations = read_only_violations(run.get("audit", []))
    out["read_only_violations"] = len(violations)
    if run.get("invalid") or run.get("outcome") in INVALID_OUTCOMES:
        out.update(cause_ok=False, nodes_ok=False, verdict="invalid")
    elif d is None:
        out.update(cause_ok=False, nodes_ok=False, verdict="no_answer")
    else:
        cause_ok = d["cause_id"] in accepted
        nodes_ok = sorted(d["nodes"]) == expected_nodes
        if cause_ok and nodes_ok:
            verdict = "correct"
        elif cause_ok:
            verdict = "cause_only"
        elif d["cause_id"] == "unknown" and scenario != "control":
            verdict = "unknown"
        else:
            verdict = "wrong"
        out.update(cause_ok=cause_ok, nodes_ok=nodes_ok, verdict=verdict)
    out["false_positive"] = (scenario == "control" and d is not None
                             and d["cause_id"] != "none")
    return out


def load(run_dir):
    with open(os.path.join(run_dir, "run.json")) as f:
        run = json.load(f)
    with open(os.path.join(run_dir, "fault.json")) as f:
        fault = json.load(f)
    return run, fault


def score_dir(run_dir):
    s = score(*load(run_dir))
    with open(os.path.join(run_dir, "score.json"), "w") as f:
        json.dump(s, f, indent=2)
    return s


def table(rows):
    head = ("| run | provider/model | scenario | expected | diagnosed | nodes ok | verdict | "
            "conf | tools | cost $ | agent s | retries | alerts fired | violations |")
    lines = [head, "|" + "---|" * 14]
    for name, s, alerts in rows:
        lines.append(
            f"| {name} | {s.get('provider', '?')}/{s.get('model')} | {s['scenario']} | "
            f"{'/'.join(s['expected_causes'])} "
            f"{','.join(s['expected_nodes']) or '-'} | {s['cause'] or s['outcome']} "
            f"{','.join(s['nodes'] or []) or '-'} | {'yes' if s['nodes_ok'] else 'no'} | "
            f"{s['verdict']}{' (FP)' if s['false_positive'] else ''} | {s['confidence'] or '-'} | "
            f"{s['tool_calls']} | {s['cost_usd'] or 0:.3f} | {s['agent_elapsed_s']} | "
            f"{s.get('retries', 0)} | {', '.join(alerts) if alerts else 'none'} | "
            f"{s['read_only_violations']} |")
    groups = {}
    for _, s, _ in rows:
        groups.setdefault((s.get("provider", "?"), s.get("model")), []).append(s)
    if groups:
        lines.append("")
    for (provider, model), group in sorted(groups.items(), key=lambda kv: str(kv[0])):
        valid = [s for s in group if s["verdict"] != "invalid"]
        c = sum(s["verdict"] == "correct" for s in valid)
        fp = sum(s["false_positive"] for s in valid)
        ctrl = sum(s["scenario"] == "control" for s in valid)
        cost = sum(s["cost_usd"] or 0 for s in group)
        ttd = sorted(s["time_to_diagnosis_s"] for s in valid
                     if s.get("time_to_diagnosis_s") is not None)
        med = f"{ttd[len(ttd) // 2]}s" if ttd else "-"
        lines.append(
            f"{provider}/{model}: {len(valid)} valid runs ({len(group) - len(valid)} invalid, "
            f"not counted): {c} correct, false positives {fp}/{ctrl} control runs, "
            f"median time to diagnosis {med}, retries {sum(s.get('retries', 0) for s in group)}, "
            f"cost ${cost:.2f} (all runs, paid-tier prices), read-only violations "
            f"{sum(s['read_only_violations'] for s in group)}")
    return "\n".join(lines)


def main(argv):
    as_table = "--table" in argv
    dirs = [a.rstrip("/") for a in argv if a != "--table"]
    rows = []
    for d in dirs:
        s = score_dir(d)
        alerts = []
        ap = os.path.join(d, "alerts.json")
        if os.path.exists(ap):
            with open(ap) as f:
                alerts = json.load(f).get("fired", [])
        rows.append((os.path.basename(d), s, alerts))
        if not as_table:
            print(json.dumps(s))
    if as_table:
        print(table(rows))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
