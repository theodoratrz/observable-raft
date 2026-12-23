"""Alertmanager webhook receiver: start one diagnosis per page.

    export GEMINI_API_KEY=...                  # or AGENT_PROVIDER=anthropic + ANTHROPIC_API_KEY
    python3 -m agent.webhook --port 18090      # listens on 127.0.0.1 only

POST an Alertmanager webhook payload to /alert. A diagnosis starts when the
payload has a firing alert in TRIGGERS. Limits on top of each run's own
caps: one run at a time, at least --cooldown seconds between runs, and at
most --max-runs-per-day runs (so at most that many dollars a day). Each run
writes results/agent/<stamp>-alert/ with the payload as alert.json.

Not wired into monitoring/alertmanager.yml: Alertmanager runs in the
cluster and this receiver on the operator's machine. To try it, add a
webhook receiver for url http://host.k3d.internal:18090/alert and run this
with --host 0.0.0.0 (the evaluation uses drill triggers instead, see
agent/harness.py).
"""

import argparse
import json
import os
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from agent import providers
from agent.harness import RESULTS, ROOT, stamp

TRIGGERS = {
    "RaftLeaderAvailabilityFastBurn", "RaftWriteAvailabilityFastBurn",
    "RaftWriteLatencyFastBurn", "RaftNodeDown",
}
MAX_BODY = 1_000_000


class Gate:
    """Decides whether a payload starts a run. Thread-safe; clock injectable."""

    def __init__(self, cooldown_s=900, max_per_day=10, clock=time.time):
        self.cooldown_s = cooldown_s
        self.max_per_day = max_per_day
        self.clock = clock
        self.lock = threading.Lock()
        self.running = False
        self.starts = []

    def triggering(self, payload):
        return [a for a in payload.get("alerts", [])
                if a.get("status") == "firing"
                and a.get("labels", {}).get("alertname") in TRIGGERS]

    def admit(self, payload):
        """Returns (start: bool, reason)."""
        if not self.triggering(payload):
            return False, "no triggering alert"
        with self.lock:
            now = self.clock()
            self.starts = [t for t in self.starts if now - t < 86400]
            if self.running:
                return False, "a diagnosis is already running"
            if self.starts and now - self.starts[-1] < self.cooldown_s:
                return False, "cooldown"
            if len(self.starts) >= self.max_per_day:
                return False, "daily run limit"
            self.running = True
            self.starts.append(now)
            return True, "started"

    def done(self):
        with self.lock:
            self.running = False


def launch(payload, gate):
    out = os.path.join(RESULTS, f"{stamp()}-alert")
    os.makedirs(out, exist_ok=True)
    path = os.path.join(out, "alert.json")
    with open(path, "w") as f:
        json.dump(payload, f, indent=2)

    def work():
        try:
            with open(os.path.join(out, "agent.out"), "w") as f:
                subprocess.run([sys.executable, "-m", "agent.cli", "diagnose", "--out", out,
                                "--alert-file", path], cwd=ROOT, stdout=f,
                               stderr=subprocess.STDOUT)
        finally:
            gate.done()

    threading.Thread(target=work, daemon=True).start()
    return out


def make_handler(gate, launcher=launch):
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            if self.path != "/alert":
                self.send_error(404)
                return
            n = int(self.headers.get("Content-Length") or 0)
            if n <= 0 or n > MAX_BODY:
                self.send_error(413 if n > MAX_BODY else 400)
                return
            try:
                payload = json.loads(self.rfile.read(n))
            except ValueError:
                self.send_error(400)
                return
            start, reason = gate.admit(payload)
            body = {"started": start, "reason": reason}
            if start:
                body["out"] = os.path.relpath(launcher(payload, gate), ROOT)
            data = json.dumps(body).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, fmt, *args):
            sys.stderr.write("webhook: " + fmt % args + "\n")

    return Handler


def main(argv=None):
    ap = argparse.ArgumentParser(prog="python3 -m agent.webhook")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=18090)
    ap.add_argument("--cooldown", type=int, default=900)
    ap.add_argument("--max-runs-per-day", type=int, default=10)
    args = ap.parse_args(argv)
    try:
        provider, model = providers.check()  # AGENT_PROVIDER / AGENT_MODEL, and the key
    except providers.ConfigError as e:
        print(f"refusing to run: {e}", file=sys.stderr)
        return 2
    print(f"provider {provider}, model {model}", flush=True)
    gate = Gate(args.cooldown, args.max_runs_per_day)
    server = ThreadingHTTPServer((args.host, args.port), make_handler(gate))
    print(f"listening on {args.host}:{args.port}/alert", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    raise SystemExit(main())
