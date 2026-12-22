"""Run one diagnosis.

    export ANTHROPIC_API_KEY=...            # in your own shell
    kubectl apply -f agent/k8s/rbac.yaml    # once
    python3 -m agent.cli diagnose --out results/agent/manual-1

The command takes no information about any injected fault: the only input
is the trigger (a health-check request, or an Alertmanager payload with
--alert-file). Before the model is called it checks that the agent's
ServiceAccount is exactly read-only and that its kubeconfig authenticates
as that account; it refuses to run otherwise.

--offline-smoke replaces the model with a fixed script (one call to every
tool, logs of every pod, then "unknown") to test the plumbing against the live cluster without an
API key or any spend. Its output is marked model "offline-smoke".
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
import urllib.request
from types import SimpleNamespace as NS

from agent import loop, rbac_check
from agent.redact import Redactor, scan
from agent.tools import Tools


def port_forward(port):
    """Port-forward Prometheus with the operator's credentials. Returns the process."""
    p = subprocess.Popen(
        ["kubectl", "-n", "raft-system", "port-forward", "svc/prometheus", f"{port}:9090"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env=rbac_check.scrubbed_env())
    for _ in range(60):
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/-/ready", timeout=2):
                return p
        except OSError:
            time.sleep(0.5)
    p.terminate()
    raise RuntimeError("Prometheus port-forward did not become ready")


class OfflineSmokeClient:
    """Stands in for the API: two read-only tool calls, then 'unknown'. No network."""

    def __init__(self):
        self.turn = 0
        self.messages = NS(create=self.create)
        self.beta = NS(messages=NS(create=lambda **kw: self.create(**kw)))

    def create(self, **kw):
        self.turn += 1
        u = {"input_tokens": 0, "cache_creation_input_tokens": 0,
             "cache_read_input_tokens": 0, "output_tokens": 0}
        if self.turn == 1:
            # Everything the tools can show: every pod's logs (current and
            # previous container), events, pod status, and Prometheus series.
            calls = [("list_pods", {}), ("list_events", {"since_seconds": 3600})]
            for pod in ("raft-cluster-0", "raft-cluster-1", "raft-cluster-2"):
                calls.append(("get_pod_logs", {"pod": pod, "since_seconds": 900,
                                               "max_lines": 300}))
                calls.append(("get_pod_logs", {"pod": pod, "since_seconds": 3600,
                                               "previous": True, "max_lines": 300}))
            calls += [
                ("prometheus_query", {"query": 'ALERTS'}),
                ("prometheus_query", {"query": 'group by (__name__, job, instance) '
                                               '({__name__=~".+"})'}),
                ("prometheus_query", {"query": 'count by (__name__) ({__name__=~".+"})'}),
                ("prometheus_query_range", {"query": 'raft_current_term',
                                            "lookback_minutes": 15, "step_seconds": 15}),
            ]
            content = [{"type": "tool_use", "id": f"s{i}", "name": n, "input": a}
                       for i, (n, a) in enumerate(calls)]
            return NS(content=content, stop_reason="tool_use", usage=u, model="offline-smoke")
        d = {"cause_id": "unknown", "nodes": [], "summary": "offline smoke test, no model",
             "evidence": [], "confidence": "low", "suggested_human_actions": []}
        return NS(content=[{"type": "tool_use", "id": "submit", "name": "submit_diagnosis",
                            "input": d}], stop_reason="tool_use", usage=u, model="offline-smoke")


def diagnose(args):
    if not args.offline_smoke and not os.environ.get("ANTHROPIC_API_KEY"):
        print("ANTHROPIC_API_KEY is not set. Set it in your own shell and run again.",
              file=sys.stderr)
        return 2
    problems = rbac_check.check_rights()
    if problems:
        print("refusing to run: the agent's account is not exactly read-only:", file=sys.stderr)
        for p in problems:
            print("  " + p, file=sys.stderr)
        return 3
    os.makedirs(args.out, exist_ok=True)
    if os.path.exists(os.path.join(args.out, "run.json")):
        print(f"{args.out} already holds a run", file=sys.stderr)
        return 2

    redactor = Redactor()
    kubeconfig, token = rbac_check.sa_kubeconfig()
    redactor.add(token)
    pf = None
    try:
        user = rbac_check.whoami(kubeconfig)
        if user != rbac_check.SA_USER:
            print(f"refusing to run: kubeconfig authenticates as {user}", file=sys.stderr)
            return 3
        prom_url = args.prom_url
        if not prom_url:
            pf = port_forward(args.prom_port)
            prom_url = f"http://127.0.0.1:{args.prom_port}"
        tools = Tools(kubeconfig, prom_url)
        now = time.time()
        if args.alert_file:
            with open(args.alert_file) as f:
                alerts = json.load(f).get("alerts", [])
            trigger = loop.alert_trigger(now, alerts)
        else:
            trigger = loop.drill_trigger(now)
        if args.offline_smoke:
            client, model = OfflineSmokeClient(), "offline-smoke"
        else:
            import anthropic  # only needed for real runs
            client, model = anthropic.Anthropic(max_retries=2), args.model
        result = loop.run_agent(
            client, tools, trigger, model=model, effort=args.effort, cost_cap=args.cost_cap,
            max_tool_calls=args.max_tool_calls, fallbacks=not args.no_fallbacks,
            transcript_path=os.path.join(args.out, "transcript.jsonl"), redactor=redactor)
        result["trigger"] = {"kind": "alert" if args.alert_file else "drill", "at": now,
                             "text": trigger}
        result["identity"] = user
        result["fallbacks_requested"] = not args.no_fallbacks
        with open(os.path.join(args.out, "run.json"), "w") as f:
            json.dump(redactor.redact(result), f, indent=2, default=str)
    finally:
        if pf:
            pf.terminate()
        shutil.rmtree(os.path.dirname(kubeconfig), ignore_errors=True)

    hits = scan([args.out], [token])
    if hits:
        for f, kind in hits:
            print(f"SECRET FOUND: {kind} in {f}", file=sys.stderr)
        return 4
    d = result["diagnosis"]
    print(f"{result['outcome']}: {d['cause_id'] if d else '-'} "
          f"{','.join(d['nodes']) if d else ''} | {result['tool_calls']} tool calls | "
          f"${result['cost_usd']:.3f} | {result['elapsed_s']}s")
    return 0


def main(argv=None):
    ap = argparse.ArgumentParser(prog="python3 -m agent.cli")
    sub = ap.add_subparsers(dest="cmd", required=True)
    d = sub.add_parser("diagnose", help="run one diagnosis")
    d.add_argument("--out", required=True, help="directory for run.json and transcript.jsonl")
    d.add_argument("--prom-url", help="an open Prometheus port-forward (http://127.0.0.1:PORT)")
    d.add_argument("--prom-port", type=int, default=19190,
                   help="port for the port-forward this command opens if --prom-url is unset")
    d.add_argument("--alert-file", help="Alertmanager webhook payload (JSON) as the trigger")
    d.add_argument("--model", default=loop.DEFAULT_MODEL)
    d.add_argument("--effort", default="high", choices=["low", "medium", "high", "xhigh", "max"])
    d.add_argument("--cost-cap", type=float, default=loop.DEFAULT_COST_CAP_USD)
    d.add_argument("--max-tool-calls", type=int, default=loop.MAX_TOOL_CALLS)
    d.add_argument("--no-fallbacks", action="store_true",
                   help="do not send the server-side refusal fallback parameter")
    d.add_argument("--offline-smoke", action="store_true",
                   help="scripted stand-in for the model: tests the plumbing, no API call")
    args = ap.parse_args(argv)
    if args.cost_cap > loop.DEFAULT_COST_CAP_USD:
        ap.error(f"--cost-cap above ${loop.DEFAULT_COST_CAP_USD:.2f} is not allowed")
    if args.max_tool_calls > loop.MAX_TOOL_CALLS:
        ap.error(f"--max-tool-calls above {loop.MAX_TOOL_CALLS} is not allowed")
    return diagnose(args)


if __name__ == "__main__":
    raise SystemExit(main())
