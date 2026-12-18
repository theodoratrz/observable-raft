"""Run: python -m unittest -v monitoring/test_alert_sink.py (from the repo root)."""
import json
import threading
import unittest
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).parent))
import alert_sink  # noqa: E402

PAYLOAD = {
    "status": "firing",
    "alerts": [{
        "status": "firing",
        "labels": {"alertname": "RaftLeaderAvailabilityFastBurn", "severity": "page"},
        "annotations": {"summary": "x"},
        "startsAt": "2026-12-18T12:00:00Z",
        "endsAt": "0001-01-01T00:00:00Z",
        "fingerprint": "abc",
    }],
}


class AlertSinkTests(unittest.TestCase):
    def setUp(self):
        alert_sink.RECEIVED.clear()
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), alert_sink.Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def tearDown(self):
        self.server.shutdown()

    def test_records_and_lists_alerts(self):
        req = urllib.request.Request(self.url + "/alerts", data=json.dumps(PAYLOAD).encode(), method="POST")
        self.assertEqual(urllib.request.urlopen(req).status, 200)
        got = json.loads(urllib.request.urlopen(self.url + "/alerts").read())
        self.assertEqual(len(got), 1)
        self.assertEqual(got[0]["alertname"], "RaftLeaderAvailabilityFastBurn")
        self.assertEqual(got[0]["status"], "firing")
        self.assertIn("received_at", got[0])

    def test_rejects_bad_json(self):
        req = urllib.request.Request(self.url + "/alerts", data=b"not json", method="POST")
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            urllib.request.urlopen(req)
        self.assertEqual(ctx.exception.code, 400)


if __name__ == "__main__":
    unittest.main()
