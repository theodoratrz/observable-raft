"""The loop through the real google-genai SDK, against a local fake API server.

Checks the request the pinned SDK sends for the loop (function
declarations from the shared tool specs, AUTO function calling with
automatic calling off, thinking level, output limit, the shared system
prompt), that the model's turn is replayed with its thought signature,
that tool results go back as function responses, the cost arithmetic, and
the retry and quota rules. No network beyond 127.0.0.1, no real key, no
spend. Skipped when the SDK is not installed.
"""

import base64
import json
import os
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest import mock

try:
    from google import genai  # noqa: F401
except ImportError:  # pragma: no cover
    genai = None

from agent import loop
from agent.redact import scan

FAKE_KEY = "AIza" + "Sy" + "TEST0123456789abcdefghijklmnopqrs"  # built at runtime
SIG = base64.b64encode(b"opaque-thought-signature").decode()
BEFORE_2027 = 1_790_000_000  # 2026-09; Gemini cache-write pricing starts 2027-01-12

GOOD = {"cause_id": "C4", "nodes": ["raft-cluster-0"], "summary": "slow node",
        "evidence": ["p99 of append_entries to node 1 at 200ms"], "confidence": "medium",
        "suggested_human_actions": ["check the node's network"]}
USAGE = {"promptTokenCount": 1200, "cachedContentTokenCount": 800,
         "candidatesTokenCount": 100, "thoughtsTokenCount": 50, "totalTokenCount": 1350}


def reply(parts, finish="STOP", usage=USAGE):
    return 200, {"candidates": [{"content": {"role": "model", "parts": parts},
                                 "finishReason": finish, "index": 0}],
                 "usageMetadata": usage, "modelVersion": "gemini-4-hydrogen"}


def call(name, args, id_):
    return {"functionCall": {"id": id_, "name": name, "args": args}}


def error(code, status, details):
    return code, {"error": {"code": code, "message": f"{status} (test)", "status": status,
                            "details": details}}


RETRY = {"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": "2s"}
DAILY = {"@type": "type.googleapis.com/google.rpc.QuotaFailure", "violations": [
    {"quotaMetric": "generativelanguage.googleapis.com/generate_content_requests",
     "quotaId": "GenerateRequestsPerDayPerProjectPerModel"}]}


class FakeTools:
    calls = []

    def __init__(self, output='{"pods": []}'):
        self.output = output

    def call(self, name, args):
        return self.output, False


@unittest.skipIf(genai is None, "google-genai SDK not installed")
class GeminiSdkTest(unittest.TestCase):
    def serve(self, replies):
        self.requests = []
        test = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                test.requests.append((self.path, {k.lower(): v for k, v in self.headers.items()},
                                      body))
                bad = [c.get("role") for c in body.get("contents", [])
                       if c.get("role") not in ("user", "model")]
                if bad:  # what the real API answered in control run c1
                    code, obj = error(400, "INVALID_ARGUMENT", [])
                    obj["error"]["message"] = (f"Role '{bad[0]}' is not supported. "
                                               "Please use a valid role: user, model.")
                else:
                    code, obj = replies.pop(0) if len(replies) > 1 else replies[0]
                data = json.dumps(obj).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *a):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        from agent.provider_gemini import make_client
        return make_client(FAKE_KEY, base_url=f"http://127.0.0.1:{self.server.server_address[1]}")

    def run_loop(self, client, tools=None, **kw):
        self.sleeps = []
        with mock.patch.dict(os.environ, {"GEMINI_API_KEY": FAKE_KEY}):
            return loop.run_agent(client, tools or FakeTools(), loop.drill_trigger(BEFORE_2027),
                                  provider="gemini", model="gemini-4-hydrogen",
                                  clock=lambda: BEFORE_2027, sleep=self.sleeps.append, **kw)

    def test_round_trip(self):
        client = self.serve([
            reply([{"text": "check the pods first", "thought": True, "thoughtSignature": SIG},
                   call("list_pods", {}, "fc-1")]),
            reply([call("submit_diagnosis", GOOD, "fc-2")]),
        ])
        r = self.run_loop(client)
        self.assertEqual(r["outcome"], "diagnosed")
        self.assertEqual(r["diagnosis"], GOOD)
        self.assertEqual((r["provider"], r["model"]), ("gemini", "gemini-4-hydrogen"))
        self.assertEqual(len(self.requests), 2)

        path, headers, body = self.requests[0]
        self.assertTrue(path.endswith("/models/gemini-4-hydrogen:generateContent"), path)
        self.assertEqual(headers.get("x-goog-api-key"), FAKE_KEY)
        self.assertEqual(body["systemInstruction"]["parts"][0]["text"], loop.SYSTEM_PROMPT)
        decls = body["tools"][0]["functionDeclarations"]
        from agent.tools import tool_specs
        self.assertEqual([d["name"] for d in decls],
                         [t["name"] for t in tool_specs()] + ["submit_diagnosis"])
        submit = next(d for d in decls if d["name"] == "submit_diagnosis")
        # google-genai 3.12.0 sends this field as parameters_json_schema.
        schema = submit.get("parametersJsonSchema", submit.get("parameters_json_schema"))
        self.assertEqual(schema, loop.SUBMIT_TOOL["input_schema"])
        self.assertEqual(body["toolConfig"]["functionCallingConfig"]["mode"], "AUTO")
        gen = body["generationConfig"]
        thinking = gen["thinkingConfig"]  # 3.12.0 passes its fields through in snake_case
        self.assertEqual(thinking.get("thinkingLevel", thinking.get("thinking_level")), "HIGH")
        self.assertEqual(gen["maxOutputTokens"], loop.MAX_TOKENS)
        self.assertNotIn("temperature", gen)

        # Second request: the model turn replayed with its signature, then the
        # wrapped tool result as a function response with the call's id.
        _, _, body2 = self.requests[1]
        model_turn, tool_turn = body2["contents"][1], body2["contents"][2]
        self.assertEqual(model_turn["role"], "model")
        self.assertEqual(model_turn["parts"][0]["thoughtSignature"], SIG)
        self.assertEqual(tool_turn["role"], "user")
        fr = tool_turn["parts"][0]["functionResponse"]
        self.assertEqual((fr["id"], fr["name"]), ("fc-1", "list_pods"))
        self.assertTrue(fr["response"]["output"].startswith(
            '<tool_output tool="list_pods" untrusted="true">'))

        per_turn = (400 * 1.50 + 800 * 0.075 + 150 * 7.50) / 1e6
        self.assertAlmostEqual(r["cost_usd"], 2 * per_turn, places=9)
        self.assertEqual(r["usage"]["cache_read_input_tokens"], 1600)
        self.assertEqual((r["retries"], r["backoff_s"]), (0, 0))
        self.assertEqual(r["time_to_diagnosis_s"], 0)
        self.assertNotIn(FAKE_KEY, json.dumps(r))

    def test_rate_limit_is_retried_after_the_delay_the_api_asks_for(self):
        client = self.serve([error(429, "RESOURCE_EXHAUSTED", [RETRY]),
                             reply([call("submit_diagnosis", GOOD, "fc")])])
        r = self.run_loop(client)
        self.assertEqual(r["outcome"], "diagnosed")
        self.assertEqual((r["retries"], r["backoff_s"], self.sleeps), (1, 2.0, [2.0]))
        self.assertFalse(r["invalid"])

    def test_daily_quota_ends_the_run_as_invalid_without_retrying(self):
        client = self.serve([error(429, "RESOURCE_EXHAUSTED", [DAILY, RETRY])])
        r = self.run_loop(client)
        self.assertEqual((r["outcome"], r["invalid"], r["retries"]), ("quota", True, 0))
        self.assertEqual(len(self.requests), 1)
        self.assertIsNone(r["diagnosis"])

    def test_persistent_rate_limit_becomes_quota_after_the_retries(self):
        client = self.serve([error(429, "RESOURCE_EXHAUSTED", [RETRY])])
        r = self.run_loop(client)
        self.assertEqual((r["outcome"], r["invalid"]), ("quota", True))
        self.assertEqual(r["retries"], loop.MAX_RETRIES)
        self.assertEqual(len(self.requests), loop.MAX_RETRIES + 1)

    def test_persistent_5xx_is_unavailable(self):
        client = self.serve([error(503, "UNAVAILABLE", [])])
        r = self.run_loop(client)
        self.assertEqual((r["outcome"], r["invalid"]), ("unavailable", True))
        self.assertEqual(r["retries"], loop.MAX_RETRIES)

    def test_bad_request_is_an_api_error_not_retried(self):
        client = self.serve([error(400, "INVALID_ARGUMENT", [])])
        r = self.run_loop(client)
        self.assertEqual((r["outcome"], r["invalid"], r["retries"]), ("api_error", False, 0))

    def test_safety_stop_is_a_refusal(self):
        client = self.serve([reply([{"text": "..."}], finish="SAFETY")])
        self.assertEqual(self.run_loop(client)["outcome"], "refusal")

    def test_cost_cap_holds_at_paid_tier_prices(self):
        big = {"promptTokenCount": 60_000, "candidatesTokenCount": 8000, "totalTokenCount": 68_000}
        client = self.serve([reply([call("list_pods", {}, "fc")], usage=big)])
        r = self.run_loop(client, cost_cap=0.40)
        self.assertEqual(r["outcome"], "cost_cap")
        self.assertLessEqual(r["cost_usd"], 0.40)

    def test_key_never_reaches_disk(self):
        with tempfile.TemporaryDirectory() as d:
            client = self.serve([
                reply([{"text": f"I saw {FAKE_KEY}"}, call("list_pods", {}, "fc-1")]),
                reply([call("submit_diagnosis", {**GOOD, "summary": f"key {FAKE_KEY}"}, "fc-2")]),
            ])
            transcript = os.path.join(d, "transcript.jsonl")
            r = self.run_loop(client, FakeTools(output=f"GEMINI_API_KEY={FAKE_KEY}"),
                              transcript_path=transcript)
            with open(os.path.join(d, "run.json"), "w") as f:
                json.dump(r, f)
            with mock.patch.dict(os.environ, {"GEMINI_API_KEY": FAKE_KEY}):
                self.assertEqual(scan([d]), [])
            with open(transcript) as f:
                self.assertIn("[REDACTED]", f.read())


if __name__ == "__main__":
    unittest.main()
