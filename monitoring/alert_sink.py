"""
Minimal Alertmanager webhook receiver (stdlib only).

POST /alerts   Alertmanager webhook payload; each alert in it is printed as
               one JSON line with the time it was received, and kept in memory.
GET  /alerts   every alert received so far, as a JSON list.
GET  /healthz  liveness.

It records and nothing else: it cannot act on the cluster.
"""
from __future__ import annotations

import json
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

RECEIVED: list[dict] = []
LOCK = threading.Lock()
MAX_KEPT = 10_000


def record(payload: dict, now: float) -> list[dict]:
    """Flattens one webhook payload into per-alert records."""
    out = []
    for alert in payload.get("alerts", []):
        out.append({
            "received_at": now,
            "status": alert.get("status"),
            "alertname": alert.get("labels", {}).get("alertname"),
            "labels": alert.get("labels", {}),
            "annotations": alert.get("annotations", {}),
            "startsAt": alert.get("startsAt"),
            "endsAt": alert.get("endsAt"),
            "fingerprint": alert.get("fingerprint"),
        })
    return out


class Handler(BaseHTTPRequestHandler):
    def _send(self, code: int, body: bytes, content_type: str = "application/json") -> None:
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):  # noqa: N802 (http.server naming)
        if self.path != "/alerts":
            self._send(404, b"{}")
            return
        length = int(self.headers.get("Content-Length", 0))
        try:
            payload = json.loads(self.rfile.read(length) or b"{}")
        except json.JSONDecodeError:
            self._send(400, b'{"error": "invalid json"}')
            return
        records = record(payload, time.time())
        with LOCK:
            RECEIVED.extend(records)
            del RECEIVED[:-MAX_KEPT]
        for r in records:
            print(json.dumps(r), flush=True)
        self._send(200, b"{}")

    def do_GET(self):  # noqa: N802
        if self.path == "/healthz":
            self._send(200, b"ok", "text/plain")
        elif self.path == "/alerts":
            with LOCK:
                body = json.dumps(RECEIVED).encode()
            self._send(200, body)
        else:
            self._send(404, b"{}")

    def log_message(self, fmt, *args):  # keep stdout for alert records only
        sys.stderr.write("%s - %s\n" % (self.address_string(), fmt % args))


def main() -> None:
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8080
    print(json.dumps({"event": "listening", "port": port}), flush=True)
    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()


if __name__ == "__main__":
    main()
