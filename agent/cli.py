"""Run one diagnosis.

    export GEMINI_API_KEY=...               # in your own shell (default provider)
    kubectl apply -f agent/k8s/rbac.yaml    # once
    python3 -m agent.cli diagnose --out results/agent/manual-1

Provider and model: AGENT_PROVIDER (gemini|anthropic, default gemini) and
AGENT_MODEL (default gemini-4-hydrogen, or claude-opus-5-5 for anthropic),
overridden by --provider and --model. Only the selected provider's key is
needed (GEMINI_API_KEY or ANTHROPIC_API_KEY). An unknown provider, a model
without a price or a missing key stops the command before it touches the
cluster.

The command takes no information about any injected fault: the only input
is the trigger (a health-check request, or an Alertmanager payload with
--alert-file). Before the model is called it checks that the agent's
ServiceAccount is exactly read-only and that its kubeconfig authenticates
as that account; it refuses to run otherwise.

--offline-smoke replaces the model with a fixed script (one call to every
tool, logs of every pod, then "unknown") to test the plumbing against the
live cluster without an API key or any spend. Its output is marked
provider "offline", model "offline-smoke".
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
import urllib.request
from agent import loop, providers, rbac_check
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


def diagnose(args):
    try:
        provider, model = providers.check(args.provider, args.model, args.effort,
                                          offline=args.offline_smoke)
    except providers.ConfigError as e:
        print(f"refusing to run: {e}", file=sys.stderr)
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
        client = providers.make_client(provider)
        result = loop.run_agent(
            client, tools, trigger, provider=provider, model=model, effort=args.effort,
            cost_cap=args.cost_cap,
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
    print(f"{result['outcome']}{' (INVALID: quota/capacity)' if result['invalid'] else ''}: "
          f"{d['cause_id'] if d else '-'} {','.join(d['nodes']) if d else ''} | "
          f"{provider}/{model} | {result['tool_calls']} tool calls | "
          f"${result['cost_usd']:.3f} | {result['elapsed_s']}s | {result['retries']} retries")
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
    d.add_argument("--provider", help="gemini or anthropic (default: $AGENT_PROVIDER, "
                                      f"else {providers.DEFAULT_PROVIDER})")
    d.add_argument("--model", help="model id (default: $AGENT_MODEL, else the provider's "
                                   "default); must have a price in agent/pricing.py")
    d.add_argument("--effort", default="high",
                   help="thinking effort: low, medium, high, xhigh (and max on anthropic)")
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
