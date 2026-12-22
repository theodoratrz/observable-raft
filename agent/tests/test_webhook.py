"""Alertmanager webhook receiver: which payloads start a run, and the limits."""

import json
import threading
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer

from agent import webhook


def payload(name="RaftLeaderAvailabilityFastBurn", status="firing"):
    return {"status": status, "alerts": [{"status": status, "labels": {
        "alertname": name, "severity": "page"}, "startsAt": "2026-12-22T00:00:00Z"}]}


class Clock:
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t


class GateTest(unittest.TestCase):
    def test_which_alerts_trigger(self):
        g = webhook.Gate()
        self.assertTrue(g.triggering(payload()))
        self.assertTrue(g.triggering(payload("RaftNodeDown")))
        self.assertFalse(g.triggering(payload("RaftWriteLatencySlowBurn")))
        self.assertFalse(g.triggering(payload(status="resolved")))
        self.assertFalse(g.triggering({"alerts": "nonsense"[:0]}))

    def test_one_at_a_time_cooldown_and_daily_limit(self):
        clock = Clock()
        g = webhook.Gate(cooldown_s=900, max_per_day=2, clock=clock)
        self.assertEqual(g.admit(payload()), (True, "started"))
        self.assertEqual(g.admit(payload()), (False, "a diagnosis is already running"))
        g.done()
        self.assertEqual(g.admit(payload()), (False, "cooldown"))
        clock.t += 901
        self.assertEqual(g.admit(payload()), (True, "started"))
        g.done()
        clock.t += 901
        self.assertEqual(g.admit(payload()), (False, "daily run limit"))
        clock.t += 86400
        self.assertEqual(g.admit(payload()), (True, "started"))


class HttpTest(unittest.TestCase):
    def setUp(self):
        self.launched = []
        self.gate = webhook.Gate(cooldown_s=0)

        def launcher(p, gate):
            self.launched.append(p)
            gate.done()
            return webhook.ROOT + "/results/agent/x-alert"

        self.server = ThreadingHTTPServer(("127.0.0.1", 0),
                                          webhook.make_handler(self.gate, launcher))
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()

    def post(self, path, body):
        req = urllib.request.Request(self.url + path, data=body, method="POST",
                                     headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=5) as r:
            return json.loads(r.read())

    def test_page_starts_a_run(self):
        r = self.post("/alert", json.dumps(payload()).encode())
        self.assertEqual(r, {"started": True, "reason": "started",
                             "out": "results/agent/x-alert"})
        self.assertEqual(len(self.launched), 1)

    def test_other_payloads_do_not(self):
        r = self.post("/alert", json.dumps(payload("Watchdog")).encode())
        self.assertFalse(r["started"])
        self.assertEqual(self.launched, [])
        with self.assertRaises(urllib.error.HTTPError):
            self.post("/alert", b"not json")
        with self.assertRaises(urllib.error.HTTPError):
            self.post("/other", json.dumps(payload()).encode())


if __name__ == "__main__":
    unittest.main()
