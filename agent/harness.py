"""Evaluation harness: control runs and chaos drills, scored mechanically.

    export GEMINI_API_KEY=...                           # your shell
    python3 -m agent.harness control --label c1         # healthy cluster
    python3 -m agent.harness drill kill-leader --label r1
    python3 -m agent.harness suite --label eval1        # 3 controls, then 7 x 3 drills

Provider and model come from AGENT_PROVIDER / AGENT_MODEL or --provider /
--model (default gemini, gemini-4-hydrogen) and are checked, with the key,
before the port-forward and before any injection. Every agent process is
given --provider and --model explicitly, so a change to the environment
during a suite cannot change the model.

A drill starts scripts/chaos.sh in the background, waits for the fault to
be in place (the `injected` marker), waits --trigger-after seconds more and
runs `python3 -m agent.cli diagnose` as a separate process. The agent gets
the same trigger text in drills and control runs and nothing about the
fault. Only after the agent has finished does the harness read the chaos
run's meta.json and write fault.json next to the agent's run.json, then
score the run, record which alerts fired during the fault, and scan the
run directory for secrets.

Before every run the harness waits until the cluster is quiet (all three
nodes up, a leader, no term change and no firing alert in the last 10
minutes) and refuses to start with iCloud-evicted files in the repository.
A suite stops before a run if the spend so far plus one more run's cap
would pass --suite-cap.

Quota and resume. A run that quota or capacity stopped (outcome "quota" or
"unavailable") is scored "invalid", not as a miss; the suite stops there.
Run the same suite command again (after the quota resets) and it resumes:
results/agent/suite-<label>.json records the suite's provider, model and
effort, runs with a valid score are skipped, invalid ones are run again,
and the harness refuses to continue with a different provider, model or
effort. The spend of earlier invocations counts towards --suite-cap. Runs use --no-fallbacks unless --fallbacks is
given, so every request is answered by the model under test.

--offline-smoke runs the scripted stand-in instead of the model, during
the fault and again after the chaos run ends (in <run>/after/), to check
that nothing the tools return reveals how the fault was injected.

Writes results/agent/<UTC stamp>-<scenario|control>-<label>/:
  run.json, transcript.jsonl   the agent's result and transcript (redacted)
  fault.json                   what was injected (written after the agent)
  alerts.json                  alerts firing in Prometheus during the run
  score.json                   agent/score.py
  agent.out, chaos.out         stdout/stderr of the two processes
"""

import argparse
import glob
import json
import os
import platform
import subprocess
import sys
import time
import urllib.parse
import urllib.request

from agent import cli, providers, rbac_check, score
from agent.loop import DEFAULT_COST_CAP_USD
from agent.redact import scan

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
RESULTS = os.path.join(ROOT, "results", "agent")
SCENARIOS = ["kill-follower", "kill-leader", "partition-follower", "partition-leader",
             "slow-follower", "slow-leader", "quorum-loss"]  # quorum-loss last, as in chaos-suite
HARNESS_PROM_PORT = 19191
QUIET_CHECKS = {
    "all_up": 'count(up{job="raft"} == 1)',
    "leader": 'max(raft_is_leader)',
    "term_changes_10m": 'changes(max(raft_current_term)[10m:15s])',
    "firing_alerts": 'count(ALERTS{alertstate="firing"}) or vector(0)',
}


def stamp():
    return time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())


def prom_query(prom, q, at=None):
    params = {"query": q}
    if at is not None:
        params["time"] = f"{at:.3f}"
    url = f"{prom}/api/v1/query?{urllib.parse.urlencode(params)}"
    with urllib.request.urlopen(url, timeout=20) as r:
        return json.loads(r.read().decode())["data"]["result"]


def scalar(result):
    return float(result[0]["value"][1]) if result else None


def is_quiet(values):
    return (values.get("all_up") == 3 and values.get("leader") == 1
            and values.get("term_changes_10m") == 0 and values.get("firing_alerts") == 0)


def wait_quiet(prom, timeout_s=7200, poll_s=30, log=print, query=prom_query):
    start = time.time()
    while True:
        values = {k: scalar(query(prom, q)) for k, q in QUIET_CHECKS.items()}
        if is_quiet(values):
            return {"waited_s": round(time.time() - start, 1), "checks": values}
        if time.time() - start > timeout_s:
            raise RuntimeError(f"cluster not quiet after {timeout_s}s: {values}")
        log(f"waiting for a quiet cluster: {values}")
        time.sleep(poll_s)


def dataless_count():
    if platform.system() != "Darwin":
        return 0
    out = subprocess.run(["find", ".", "-flags", "+dataless"], cwd=ROOT,
                         capture_output=True, text=True).stdout
    return len([l for l in out.splitlines() if l])


def alerts_fired(prom, start, end):
    """Alert names firing at any point in [start, end], with severities."""
    q = f'max_over_time(ALERTS{{alertstate="firing"}}[{max(int(end - start), 1)}s])'
    res = prom_query(prom, q, at=end)
    rows = sorted({(r["metric"].get("alertname"), r["metric"].get("severity")) for r in res})
    return {"window": [start, end], "fired": [a for a, _ in rows],
            "pages": [a for a, s in rows if s == "page"],
            "detail": [{"alertname": a, "severity": s} for a, s in rows]}


# Evaluation setting: no server-side refusal fallback, so every request in
# every run is answered by the one model under test. A refusal ends the run
# (outcome "refusal", scored no_answer). --fallbacks turns it back on.
OPTIONS = {"fallbacks": False, "offline_smoke": False, "provider": None}


def run_agent_process(out_dir, prom, model, effort):
    env = dict(os.environ)  # the agent needs its provider's key; chaos.sh never gets it
    cmd = [sys.executable, "-m", "agent.cli", "diagnose", "--out", out_dir, "--prom-url", prom,
           "--effort", effort]
    if not OPTIONS["offline_smoke"]:
        cmd += ["--provider", OPTIONS["provider"], "--model", model]
    if not OPTIONS["fallbacks"]:
        cmd.append("--no-fallbacks")
    if OPTIONS["offline_smoke"]:
        cmd.append("--offline-smoke")
    with open(os.path.join(out_dir, "agent.out"), "w") as f:
        return subprocess.run(cmd, cwd=ROOT, env=env, stdout=f, stderr=subprocess.STDOUT).returncode


def finish(out_dir, fault, prom, end_after_s=0):
    """Write fault.json and alerts.json, score, scan. Returns the score."""
    with open(os.path.join(out_dir, "fault.json"), "w") as f:
        json.dump(fault, f, indent=2)
    start = fault.get("inject") or fault["agent_started"]
    end = max(time.time(), start + end_after_s)
    with open(os.path.join(out_dir, "alerts.json"), "w") as f:
        json.dump(alerts_fired(prom, start, end), f, indent=2)
    s = score.score_dir(out_dir)
    hits = scan([out_dir])
    if hits:
        raise RuntimeError(f"secret found in {out_dir}: {hits}")
    return s


def preflight(prom, log):
    n = dataless_count()
    if n:
        raise RuntimeError(f"{n} iCloud-evicted files in the repository; fetch them first")
    problems = rbac_check.check_rights()
    if problems:
        raise RuntimeError(f"agent account is not exactly read-only: {problems}")
    q = wait_quiet(prom, log=log)
    q["evicted_files"] = n
    return q


def control(label, prom, model, effort, log=print):
    quiet = preflight(prom, log)
    out = os.path.join(RESULTS, f"{stamp()}-control-{label}")
    os.makedirs(out)
    started = time.time()
    rc = run_agent_process(out, prom, model, effort)
    fault = {"scenario": "control", "label": label, "target": "", "agent_started": started,
             "agent_exit": rc, "quiet_before": quiet}
    return out, finish(out, fault, prom)


def drill(scenario, label, prom, model, effort, trigger_after, log=print):
    quiet = preflight(prom, log)
    out = os.path.join(RESULTS, f"{stamp()}-{scenario}-{label}")
    os.makedirs(out)
    chaos_label = f"agent-{label}"
    with open(os.path.join(out, "chaos.out"), "w") as chaos_out:
        chaos = subprocess.Popen(["scripts/chaos.sh", scenario, "--label", chaos_label],
                                 cwd=ROOT, env=rbac_check.scrubbed_env(),
                                 stdout=chaos_out, stderr=subprocess.STDOUT)
        marker, chaos_dir = None, None
        deadline = time.time() + 600
        while time.time() < deadline and chaos.poll() is None:
            found = glob.glob(os.path.join(ROOT, "results", "chaos",
                                           f"*-{scenario}-{chaos_label}", "injected"))
            if found:
                marker, chaos_dir = found[0], os.path.dirname(found[0])
                break
            time.sleep(0.5)
        if marker is None:
            chaos.wait()
            raise RuntimeError(f"no injection seen; see {out}/chaos.out")
        time.sleep(trigger_after)
        started = time.time()
        rc = run_agent_process(out, prom, model, effort)
        chaos_rc = chaos.wait()
    if OPTIONS["offline_smoke"]:
        # Leak check: read everything again after the fault has healed and
        # chaos.sh has collected its run, as a slow real run would.
        after = os.path.join(out, "after")
        os.makedirs(after)
        run_agent_process(after, prom, model, effort)
    meta_path = os.path.join(chaos_dir, "meta.json")
    meta = json.load(open(meta_path)) if os.path.exists(meta_path) else {}
    fault = {"scenario": scenario, "label": label, "target": meta.get("target", ""),
             "leader_before": meta.get("leader_before"), "inject": meta.get("inject"),
             "heal": meta.get("heal"), "chaos_dir": os.path.relpath(chaos_dir, ROOT),
             "chaos_exit": chaos_rc, "agent_started": started, "agent_exit": rc,
             "trigger_after_marker_s": trigger_after, "quiet_before": quiet,
             "clock_note": "inject/heal: Docker VM clock; agent_started: host clock"}
    if chaos_rc != 0 or not meta:
        fault["problem"] = "chaos run failed; score not meaningful"
    return out, finish(out, fault, prom)


def build_plan(args):
    """[(scenario or "control", label)] in run order: controls first, quorum-loss last."""
    if args.cmd == "control":
        return [("control", args.label)]
    if args.cmd == "drill":
        return [(args.scenario, args.label)]
    plan = [("control", f"{args.label}-c{i + 1}") for i in range(args.controls)]
    order = [x for x in SCENARIOS if x in (args.only or SCENARIOS)]
    plan += [(x, f"{args.label}-r{i + 1}") for i in range(args.runs) for x in order
             if x != "quorum-loss"]
    plan += [("quorum-loss", f"{args.label}-r{i + 1}") for i in range(args.runs)
             if "quorum-loss" in order]
    return plan


def spent(paths):
    return sum((read_json(os.path.join(p, "run.json")) or {}).get("cost_usd") or 0
               for p in paths)


def read_json(path):
    try:
        with open(path) as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def suite_state(label, plan, provider, model, effort, results=None):
    """Checks a suite can be (re)started with this provider/model/effort.

    Returns (manifest_path, manifest, done, earlier_dirs): `done` holds the
    plan entries that already have a valid score, `earlier_dirs` every run
    directory of this suite so far (their spend counts towards the cap).
    Raises RuntimeError on any mismatch."""
    results = results or RESULTS
    path = os.path.join(results, f"suite-{label}.json")
    want = {"label": label, "provider": provider, "model": model, "effort": effort}
    manifest = read_json(path)
    if manifest is not None:
        for k in ("provider", "model", "effort"):
            if manifest.get(k) != want[k]:
                raise RuntimeError(
                    f"suite {label} was started with {k}={manifest.get(k)!r}; refusing to "
                    f"continue with {want[k]!r}. Use a new --label for a different {k}.")
    else:
        manifest = {**want, "created": time.time(), "plan": plan}
    done, earlier = set(), []
    for scen, lbl in plan:
        for d in sorted(glob.glob(os.path.join(results, f"*-{scen}-{lbl}"))):
            earlier.append(d)
            run = read_json(os.path.join(d, "run.json")) or {}
            got = (score.provider_of(run), run.get("model"))
            if run and got != (provider, model):
                raise RuntimeError(f"{d} was run with {got[0]}/{got[1]}, not "
                                   f"{provider}/{model}; refusing to mix them in one suite")
            sc = read_json(os.path.join(d, "score.json"))
            if sc and sc.get("verdict") != "invalid":
                done.add((scen, lbl))
    return path, manifest, done, earlier


def main(argv=None):
    ap = argparse.ArgumentParser(prog="python3 -m agent.harness")
    ap.add_argument("--provider", help="gemini or anthropic (default: $AGENT_PROVIDER, "
                                       f"else {providers.DEFAULT_PROVIDER})")
    ap.add_argument("--model", help="default: $AGENT_MODEL, else the provider's default")
    ap.add_argument("--effort", default="high")
    ap.add_argument("--fallbacks", action="store_true",
                    help="send the server-side refusal fallback (off in the evaluation)")
    ap.add_argument("--offline-smoke", action="store_true",
                    help="scripted stand-in for the model (leak checks; no key, no spend)")
    sub = ap.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("control")
    c.add_argument("--label", required=True)
    d = sub.add_parser("drill")
    d.add_argument("scenario", choices=SCENARIOS)
    d.add_argument("--label", required=True)
    d.add_argument("--trigger-after", type=float, default=20.0,
                   help="seconds after the fault is in place (faults last 30s)")
    s = sub.add_parser("suite")
    s.add_argument("--label", required=True)
    s.add_argument("--controls", type=int, default=3)
    s.add_argument("--runs", type=int, default=3)
    s.add_argument("--only", nargs="*", choices=SCENARIOS)
    s.add_argument("--trigger-after", type=float, default=20.0)
    s.add_argument("--suite-cap", type=float, default=30.0,
                   help="stop before a run that could take the suite's spend past this")
    args = ap.parse_args(argv)
    OPTIONS["fallbacks"] = args.fallbacks
    OPTIONS["offline_smoke"] = args.offline_smoke

    # Configuration first: nothing below runs on an unknown provider, an
    # unpriced model or a missing key.
    try:
        provider, model = providers.check(args.provider, args.model, args.effort,
                                          offline=args.offline_smoke)
    except providers.ConfigError as e:
        print(f"refusing to run: {e}", file=sys.stderr)
        return 2
    OPTIONS["provider"] = provider
    plan = build_plan(args)
    os.makedirs(RESULTS, exist_ok=True)
    earlier, skip, manifest_path = [], set(), None
    if args.cmd == "suite":
        try:
            manifest_path, manifest, skip, earlier = suite_state(
                args.label, plan, provider, model, args.effort)
        except RuntimeError as e:
            print(f"refusing to run: {e}", file=sys.stderr)
            return 2
        with open(manifest_path, "w") as f:
            json.dump(manifest, f, indent=2)
        if skip:
            print(f"resuming suite {args.label}: {len(skip)} of {len(plan)} runs already "
                  f"have a valid score", flush=True)
    print(f"provider {provider}, model {model}, effort {args.effort}", flush=True)
    pf = cli.port_forward(HARNESS_PROM_PORT)
    prom = f"http://127.0.0.1:{HARNESS_PROM_PORT}"
    done = []
    try:
        for scen, label in plan:
            if (scen, label) in skip:
                continue
            if args.cmd == "suite" and \
                    spent(earlier + done) + DEFAULT_COST_CAP_USD > args.suite_cap:
                print(f"suite cap: ${spent(earlier + done):.2f} spent; stopping before "
                      f"{scen} {label}")
                break
            if scen == "control":
                out, sc = control(label, prom, model, args.effort)
            else:
                out, sc = drill(scen, label, prom, model, args.effort,
                                getattr(args, "trigger_after", 20.0))
            done.append(out)
            print(f"{os.path.basename(out)}: {sc['verdict']} (diagnosed {sc['cause']} "
                  f"{sc['nodes']}, expected {sc['expected_causes']} {sc['expected_nodes']}) "
                  f"${sc['cost_usd'] or 0:.3f} retries {sc.get('retries', 0)}", flush=True)
            if sc["verdict"] == "invalid":
                print(f"stopping: {scen} {label} could not finish ({sc['outcome']}: quota or "
                      "capacity). It is marked invalid, not a miss. Run the same command "
                      "again to resume once the quota has reset.", flush=True)
                break
    finally:
        pf.terminate()
    shown = sorted(set(earlier + done)) if args.cmd == "suite" else done
    if shown:
        rows = []
        for out in shown:
            if not os.path.exists(os.path.join(out, "score.json")):
                continue
            alerts = json.load(open(os.path.join(out, "alerts.json"))).get("fired", [])
            rows.append((os.path.basename(out), json.load(open(os.path.join(out, "score.json"))),
                         alerts))
        print(score.table(rows))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
