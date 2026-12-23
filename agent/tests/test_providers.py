"""Provider configuration, prices, startup failures, resume and score separation.

No network, no cluster: every outside call is mocked to fail the test if
it is reached.
"""

import json
import os
import tempfile
import unittest
from unittest import mock

from agent import cli, harness, pricing, providers, rbac_check, score
from agent.redact import Redactor, scan

# Built at runtime so that the repository holds no key-shaped literal.
FAKE_GEMINI = "AIza" + "Sy" + "FAKE0123456789abcdefghijklmnopqrs"
FAKE_ANTHROPIC = "sk-" + "ant-api03-FAKEKEYFORTESTS-0123456789abcdef"


def must_not_run(*a, **kw):
    raise AssertionError("reached a step that must not run before the config check")


class ResolveTest(unittest.TestCase):
    def test_default_is_gemini_hydrogen(self):
        self.assertEqual(providers.resolve(env={}), ("gemini", "gemini-4-hydrogen"))

    def test_environment_selects_provider_and_model(self):
        self.assertEqual(providers.resolve(env={"AGENT_PROVIDER": "anthropic"}),
                         ("anthropic", "claude-opus-5-5"))
        self.assertEqual(providers.resolve(env={"AGENT_PROVIDER": "anthropic",
                                                "AGENT_MODEL": "claude-sonnet-5-5"}),
                         ("anthropic", "claude-sonnet-5-5"))

    def test_flags_override_the_environment(self):
        env = {"AGENT_PROVIDER": "anthropic", "AGENT_MODEL": "claude-haiku-5-5"}
        self.assertEqual(providers.resolve("gemini", "gemini-helium", env=env),
                         ("gemini", "gemini-helium"))

    def test_unknown_provider_unpriced_or_foreign_model_fail(self):
        for args in [("openai", None), ("gemini", "gemini-9-ultra"),
                     ("gemini", "claude-opus-5-5"), ("anthropic", "gemini-4-hydrogen")]:
            with self.assertRaises(providers.ConfigError, msg=args):
                providers.resolve(*args, env={})
        with self.assertRaises(providers.ConfigError):
            providers.resolve(env={"AGENT_PROVIDER": "bogus"})

    def test_effort_must_exist_on_the_provider(self):
        with self.assertRaises(providers.ConfigError):
            providers.resolve("gemini", effort="max", env={})
        providers.resolve("anthropic", effort="max", env={})

    def test_only_the_selected_providers_key_is_needed(self):
        with self.assertRaises(providers.ConfigError):
            providers.check("gemini", env={"ANTHROPIC_API_KEY": FAKE_ANTHROPIC})
        with self.assertRaises(providers.ConfigError):
            providers.check("anthropic", env={"GEMINI_API_KEY": FAKE_GEMINI})
        self.assertEqual(providers.check("gemini", env={"GEMINI_API_KEY": FAKE_GEMINI}),
                         ("gemini", "gemini-4-hydrogen"))
        self.assertEqual(providers.check(offline=True, env={}), ("offline", "offline-smoke"))

    def test_every_default_model_has_a_price(self):
        for p in providers.PROVIDERS.values():
            self.assertIn(p["default_model"], pricing.PRICES)


class PricingTest(unittest.TestCase):
    U = {"input_tokens": 400, "cache_creation_input_tokens": 0, "cache_read_input_tokens": 800,
         "output_tokens": 150}

    def test_gemini_paid_tier_prices(self):
        before = pricing.GEMINI_CACHE_WRITE_FROM - 1
        self.assertAlmostEqual(pricing.cost_usd("gemini-4-hydrogen", self.U, now=before),
                               (400 * 1.50 + 800 * 0.075 + 150 * 7.50) / 1e6)

    def test_gemini_uncached_input_at_cache_write_rate_from_2027_01_12(self):
        after = pricing.GEMINI_CACHE_WRITE_FROM
        self.assertAlmostEqual(pricing.cost_usd("gemini-4-hydrogen", self.U, now=after),
                               (400 * 1.875 + 800 * 0.075 + 150 * 7.50) / 1e6)

    def test_worst_case_and_unpriced(self):
        self.assertAlmostEqual(pricing.worst_case_usd("gemini-4-hydrogen", 10_000, 8000),
                               (10_000 * 1.875 + 8000 * 7.50) / 1e6)
        with self.assertRaises(pricing.UnpricedModel):
            pricing.worst_case_usd("gemini-9-ultra", 1, 1)

    def test_run_agent_refuses_an_unpriced_model(self):
        from agent import loop
        with self.assertRaises(pricing.UnpricedModel):
            loop.run_agent(None, None, "t", provider="gemini", model="gemini-9-ultra")


class StartupTest(unittest.TestCase):
    """Nothing touches the cluster on a bad configuration."""

    def patches(self):
        return [mock.patch.object(rbac_check, "check_rights", must_not_run),
                mock.patch.object(rbac_check, "sa_kubeconfig", must_not_run),
                mock.patch.object(cli, "port_forward", must_not_run),
                mock.patch("subprocess.Popen", must_not_run),
                mock.patch("subprocess.run", must_not_run),
                mock.patch("sys.stderr")]

    def run_with(self, fn, argv, env):
        ps = self.patches()
        with mock.patch.dict(os.environ, env, clear=True):
            for p in ps:
                p.start()
            try:
                return fn(argv)
            finally:
                for p in ps:
                    p.stop()

    def test_cli_missing_key_unknown_provider_unpriced_model(self):
        cases = [([], {}),                                         # gemini, no GEMINI_API_KEY
                 ([], {"ANTHROPIC_API_KEY": FAKE_ANTHROPIC}),      # wrong provider's key
                 (["--provider", "anthropic"], {"GEMINI_API_KEY": FAKE_GEMINI}),
                 (["--provider", "openai"], {"GEMINI_API_KEY": FAKE_GEMINI}),
                 ([], {"AGENT_PROVIDER": "openai", "GEMINI_API_KEY": FAKE_GEMINI}),
                 (["--model", "gemini-9-ultra"], {"GEMINI_API_KEY": FAKE_GEMINI}),
                 (["--effort", "max"], {"GEMINI_API_KEY": FAKE_GEMINI})]
        for extra, env in cases:
            rc = self.run_with(cli.main, ["diagnose", "--out", "/nonexistent", *extra], env)
            self.assertEqual(rc, 2, (extra, env))

    def test_harness_fails_before_port_forward_or_injection(self):
        for argv, env in [(["drill", "kill-leader", "--label", "x"], {}),
                          (["--provider", "nope", "suite", "--label", "x"],
                           {"GEMINI_API_KEY": FAKE_GEMINI}),
                          (["--model", "gemini-9-ultra", "control", "--label", "x"],
                           {"GEMINI_API_KEY": FAKE_GEMINI})]:
            self.assertEqual(self.run_with(harness.main, argv, env), 2, argv)

    def test_agent_process_gets_provider_and_model_explicitly(self):
        cmds = []
        with mock.patch.dict(harness.OPTIONS, {"provider": "gemini", "offline_smoke": False}), \
                mock.patch("subprocess.run", lambda cmd, **kw: cmds.append(cmd) or
                           mock.Mock(returncode=0)), \
                mock.patch("builtins.open", mock.mock_open()):
            harness.run_agent_process("/tmp/x", "http://127.0.0.1:1", "gemini-4-hydrogen", "high")
        cmd = cmds[0]
        self.assertEqual(cmd[cmd.index("--provider") + 1], "gemini")
        self.assertEqual(cmd[cmd.index("--model") + 1], "gemini-4-hydrogen")


class KeysTest(unittest.TestCase):
    def test_child_processes_get_no_provider_key(self):
        env = {"ANTHROPIC_API_KEY": FAKE_ANTHROPIC, "GEMINI_API_KEY": FAKE_GEMINI,
               "GOOGLE_API_KEY": FAKE_GEMINI, "PATH": "/bin"}
        with mock.patch.dict(os.environ, env, clear=True):
            self.assertEqual(rbac_check.scrubbed_env(), {"PATH": "/bin"})

    def test_both_keys_are_redacted_and_found_by_the_scan(self):
        for var, key in [("GEMINI_API_KEY", FAKE_GEMINI), ("ANTHROPIC_API_KEY", FAKE_ANTHROPIC),
                         ("GOOGLE_API_KEY", FAKE_GEMINI)]:
            with mock.patch.dict(os.environ, {var: key}, clear=True), \
                    tempfile.TemporaryDirectory() as d:
                self.assertNotIn(key, json.dumps(Redactor().redact({"a": [f"x {key} y"]})))
                with open(os.path.join(d, "leak.txt"), "w") as f:
                    f.write(key)
                self.assertIn("environment_secret", {k for _, k in scan([d])}, var)
        # A Google-style key is found even when it is not in the environment.
        with mock.patch.dict(os.environ, {}, clear=True), tempfile.TemporaryDirectory() as d:
            with open(os.path.join(d, "leak.txt"), "w") as f:
                f.write(f"key={FAKE_GEMINI}")
            self.assertEqual({k for _, k in scan([d])}, {"google_api_key"})


def write_run(results, scen, label, provider, model, verdict, stamp="20261223T000000Z"):
    d = os.path.join(results, f"{stamp}-{scen}-{label}")
    os.makedirs(d)
    with open(os.path.join(d, "run.json"), "w") as f:
        json.dump({"provider": provider, "model": model, "cost_usd": 0.25}, f)
    with open(os.path.join(d, "score.json"), "w") as f:
        json.dump({"verdict": verdict}, f)
    return d


class ResumeTest(unittest.TestCase):
    PLAN = [("control", "e-c1"), ("kill-leader", "e-r1"), ("quorum-loss", "e-r1")]

    def test_resume_skips_valid_reruns_invalid(self):
        with tempfile.TemporaryDirectory() as r:
            path, manifest, done, earlier = harness.suite_state(
                "e", self.PLAN, "gemini", "gemini-4-hydrogen", "high", results=r)
            self.assertEqual(done, set())
            with open(path, "w") as f:
                json.dump(manifest, f)
            write_run(r, "control", "e-c1", "gemini", "gemini-4-hydrogen", "correct")
            write_run(r, "kill-leader", "e-r1", "gemini", "gemini-4-hydrogen", "invalid")
            _, _, done, earlier = harness.suite_state(
                "e", self.PLAN, "gemini", "gemini-4-hydrogen", "high", results=r)
            self.assertEqual(done, {("control", "e-c1")})
            self.assertEqual(len(earlier), 2)
            self.assertAlmostEqual(harness.spent(earlier), 0.5)  # invalid runs' spend counts

    def test_resume_refuses_another_provider_model_or_effort(self):
        with tempfile.TemporaryDirectory() as r:
            path, manifest, _, _ = harness.suite_state(
                "e", self.PLAN, "gemini", "gemini-4-hydrogen", "high", results=r)
            with open(path, "w") as f:
                json.dump(manifest, f)
            for p, m, e in [("anthropic", "claude-opus-5-5", "high"),
                            ("gemini", "gemini-helium", "high"),
                            ("gemini", "gemini-4-hydrogen", "low")]:
                with self.assertRaises(RuntimeError):
                    harness.suite_state("e", self.PLAN, p, m, e, results=r)

    def test_refuses_a_run_directory_from_another_model(self):
        with tempfile.TemporaryDirectory() as r:
            write_run(r, "control", "e-c1", "anthropic", "claude-opus-5-5", "correct")
            with self.assertRaises(RuntimeError):
                harness.suite_state("e", self.PLAN, "gemini", "gemini-4-hydrogen", "high",
                                    results=r)


class ScoreSeparationTest(unittest.TestCase):
    def run_rec(self, provider, model, outcome="diagnosed", cause="C1"):
        d = None if outcome != "diagnosed" else {
            "cause_id": cause, "nodes": ["raft-cluster-1"], "summary": "", "evidence": [],
            "confidence": "high", "suggested_human_actions": []}
        return {"provider": provider, "model": model, "outcome": outcome,
                "invalid": outcome in ("quota", "unavailable"), "diagnosis": d, "tool_calls": 3,
                "cost_usd": 0.1, "elapsed_s": 30, "time_to_diagnosis_s": 30 if d else None,
                "retries": 2, "audit": []}

    def test_quota_is_invalid_not_a_miss(self):
        f = {"scenario": "kill-follower", "target": "raft-cluster-1"}
        for outcome in ("quota", "unavailable"):
            s = score.score(self.run_rec("gemini", "gemini-4-hydrogen", outcome), f)
            self.assertEqual(s["verdict"], "invalid")
        s = score.score(self.run_rec("gemini", "gemini-4-hydrogen", "api_error"), f)
        self.assertEqual(s["verdict"], "no_answer")

    def test_table_never_adds_providers_together(self):
        f = {"scenario": "kill-follower", "target": "raft-cluster-1"}
        rows = [("g1", score.score(self.run_rec("gemini", "gemini-4-hydrogen"), f), []),
                ("g2", score.score(self.run_rec("gemini", "gemini-4-hydrogen", "quota"), f), []),
                ("a1", score.score(self.run_rec("anthropic", "claude-opus-5-5"), f), [])]
        text = score.table(rows)
        totals = [l for l in text.splitlines() if "valid runs" in l]
        self.assertEqual(len(totals), 2)
        self.assertIn("anthropic/claude-opus-5-5: 1 valid runs (0 invalid, not counted): "
                      "1 correct", text)
        self.assertIn("gemini/gemini-4-hydrogen: 1 valid runs (1 invalid, not counted): "
                      "1 correct", text)

    def test_old_runs_without_provider(self):
        self.assertEqual(score.provider_of({"model": "claude-opus-5-5"}), "anthropic")
        self.assertEqual(score.provider_of({"model": "offline-smoke"}), "offline")


if __name__ == "__main__":
    unittest.main()
