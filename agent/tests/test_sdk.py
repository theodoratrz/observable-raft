"""The loop through the real anthropic SDK, against a local fake API server.

Checks that the pinned SDK accepts the request the loop builds (beta
endpoint, fallbacks, cache_control, thinking, effort, strict tool) and that
the loop handles the SDK's response objects. No network beyond 127.0.0.1,
no key, no spend. Skipped when the SDK is not installed.
"""

import json
import os
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest import mock

try:
    import anthropic
except ImportError:  # pragma: no cover
    anthropic = None

from agent import loop

# Built at runtime so that the repository holds no key-shaped literal.
FAKE_KEY = "sk-" + "ant-" + "test-" + "0" * 24

GOOD = {"cause_id": "C3", "nodes": ["raft-cluster-2"], "summary": "partitioned",
        "evidence": ["rpc errors to node 3"], "confidence": "medium",
        "suggested_human_actions": ["check NetworkPolicies"]}


def message(content, stop="tool_use"):
    return {"id": "msg_test", "type": "message", "role": "assistant",
            "model": "claude-opus-5-5", "content": content, "stop_reason": stop,
            "stop_sequence": None,
            "usage": {"input_tokens": 1200, "output_tokens": 150,
                      "cache_creation_input_tokens": 800, "cache_read_input_tokens": 0}}


class FakeTools:
    calls = []

    def call(self, name, args):
        return '{"pods": []}', False


@unittest.skipIf(anthropic is None, "anthropic SDK not installed")
class SdkTest(unittest.TestCase):
    def setUp(self):
        self.requests = []
        replies = [
            message([{"type": "thinking", "thinking": "check pods", "signature": "sig"},
                     {"type": "tool_use", "id": "toolu_1", "name": "list_pods", "input": {}}]),
            message([{"type": "tool_use", "id": "toolu_2", "name": "submit_diagnosis",
                      "input": GOOD}]),
        ]
        test = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                test.requests.append((self.path, dict(self.headers), body))
                data = json.dumps(replies.pop(0)).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *a):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.base = f"http://127.0.0.1:{self.server.server_address[1]}"

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()

    def test_round_trip(self):
        with mock.patch.dict(os.environ, {"ANTHROPIC_API_KEY": FAKE_KEY}):
            client = anthropic.Anthropic(base_url=self.base, max_retries=0)
            r = loop.run_agent(client, FakeTools(), loop.drill_trigger(1_800_000_000))
        self.assertEqual(r["outcome"], "diagnosed")
        self.assertEqual(r["diagnosis"], GOOD)
        self.assertEqual(len(self.requests), 2)

        path, headers, body = self.requests[0]
        self.assertTrue(path.startswith("/v1/messages"))
        beta = {k.lower(): v for k, v in headers.items()}.get("anthropic-beta", "")
        self.assertIn(loop.FALLBACK_BETA, beta)
        self.assertEqual(body["fallbacks"], "default")
        self.assertEqual(body["model"], "claude-opus-5-5")
        self.assertEqual(body["cache_control"], {"type": "ephemeral"})
        self.assertEqual(body["thinking"], {"type": "adaptive", "display": "summarized"})
        self.assertEqual(body["output_config"], {"effort": "high"})
        submit = next(t for t in body["tools"] if t["name"] == "submit_diagnosis")
        self.assertIs(submit["strict"], True)
        self.assertNotIn("tool_choice", body)

        # The second request replays the assistant turn unchanged (thinking
        # included) and carries the wrapped tool result.
        _, _, body2 = self.requests[1]
        replayed = body2["messages"][1]["content"]
        self.assertEqual([b["type"] for b in replayed], ["thinking", "tool_use"])
        self.assertEqual(replayed[0]["signature"], "sig")
        result = body2["messages"][2]["content"][0]
        self.assertEqual(result["tool_use_id"], "toolu_1")
        self.assertIn('untrusted="true"', result["content"])

        expected = 2 * (1200 * 4 + 800 * 5 + 150 * 20) / 1e6
        self.assertAlmostEqual(r["cost_usd"], expected, places=9)
        self.assertNotIn(FAKE_KEY, json.dumps(r))

    def test_haiku_uses_the_plain_endpoint(self):
        with mock.patch.dict(os.environ, {"ANTHROPIC_API_KEY": FAKE_KEY}):
            client = anthropic.Anthropic(base_url=self.base, max_retries=0)
            loop.run_agent(client, FakeTools(), "t", model="claude-haiku-5-5")
        _, headers, body = self.requests[0]
        self.assertNotIn("fallbacks", body)
        beta = {k.lower(): v for k, v in headers.items()}.get("anthropic-beta", "")
        self.assertNotIn("server-side-fallback", beta)


if __name__ == "__main__":
    unittest.main()
