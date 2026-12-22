"""Harness logic that does not need a cluster: plan order, quiet checks, CLI limits."""

import argparse
import inspect
import os
import re
import unittest
from unittest import mock

from agent import cli, harness, loop

ROOT = os.path.join(os.path.dirname(__file__), "..", "..")


def ns(**kw):
    return argparse.Namespace(**kw)


class PlanTest(unittest.TestCase):
    def test_suite_runs_controls_first_and_quorum_loss_last(self):
        plan = harness.build_plan(ns(cmd="suite", label="e", controls=3, runs=3, only=None))
        self.assertEqual(len(plan), 3 + 7 * 3)
        self.assertEqual(plan[:3], [("control", "e-c1"), ("control", "e-c2"), ("control", "e-c3")])
        self.assertEqual([s for s, _ in plan[-3:]], ["quorum-loss"] * 3)
        self.assertNotIn("quorum-loss", [s for s, _ in plan[:-3]])
        self.assertEqual(len({lbl for _, lbl in plan if _ == "kill-leader"}), 3)

    def test_only(self):
        plan = harness.build_plan(ns(cmd="suite", label="e", controls=0, runs=1,
                                     only=["slow-leader"]))
        self.assertEqual(plan, [("slow-leader", "e-r1")])


class QuietTest(unittest.TestCase):
    def test_is_quiet(self):
        good = {"all_up": 3.0, "leader": 1.0, "term_changes_10m": 0.0, "firing_alerts": 0.0}
        self.assertTrue(harness.is_quiet(good))
        for k, v in [("all_up", 2.0), ("leader", 0.0), ("leader", None),
                     ("term_changes_10m", 3.0), ("firing_alerts", 1.0)]:
            self.assertFalse(harness.is_quiet({**good, k: v}), (k, v))

    def test_wait_quiet_polls_until_quiet(self):
        answers = iter([[{"value": [0, "2"]}], [{"value": [0, "1"]}], [{"value": [0, "0"]}],
                        [{"value": [0, "0"]}]] + [[{"value": [0, v]}] for v in
                                                    ["3", "1", "0", "0"]])
        with mock.patch("time.sleep"):
            r = harness.wait_quiet("p", poll_s=0, log=lambda *_: None,
                                   query=lambda p, q: next(answers))
        self.assertEqual(r["checks"]["all_up"], 3.0)


class SeparationTest(unittest.TestCase):
    def test_diagnose_takes_no_fault_information(self):
        ap_src = inspect.getsource(cli.main)
        opts = set(re.findall(r'add_argument\("(--[a-z-]+)"', ap_src))
        self.assertEqual(opts, {"--out", "--prom-url", "--prom-port", "--alert-file", "--model",
                                "--effort", "--cost-cap", "--max-tool-calls", "--no-fallbacks",
                                "--offline-smoke"})

    def test_chaos_script_gets_no_api_key(self):
        src = inspect.getsource(harness.drill)
        self.assertIn("env=rbac_check.scrubbed_env()", src)

    def test_cli_refuses_to_raise_the_caps(self):
        for extra in (["--cost-cap", "1.5"], ["--max-tool-calls", "50"]):
            with self.assertRaises(SystemExit), mock.patch("sys.stderr"):
                cli.main(["diagnose", "--out", "/nonexistent", *extra])

    def test_cli_needs_the_key_from_the_shell(self):
        with mock.patch.dict(os.environ, {}, clear=True), mock.patch("sys.stderr"):
            self.assertEqual(cli.main(["diagnose", "--out", "/nonexistent"]), 2)

    def test_chaos_script_marks_every_injection(self):
        with open(os.path.join(ROOT, "scripts", "chaos.sh")) as f:
            src = f.read()
        self.assertEqual(src.count("    mark_injected\n"), 3)
        self.assertIn('mark_injected() { : >"$DIR/injected"; }', src)

    def test_defaults_match_the_approved_limits(self):
        self.assertEqual(loop.DEFAULT_COST_CAP_USD, 1.00)
        self.assertEqual(loop.MAX_TOOL_CALLS, 20)


if __name__ == "__main__":
    unittest.main()
