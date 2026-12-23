"""Mechanical scoring of diagnoses against recorded faults."""

import json
import os
import tempfile
import unittest

from agent import score as sc


def diag(cause, nodes=(), conf="high"):
    return {"outcome": "diagnosed", "tool_calls": 5, "cost_usd": 0.4, "elapsed_s": 60,
            "model": "claude-opus-5-5", "fallback_used": False, "audit": [],
            "diagnosis": {"cause_id": cause, "nodes": list(nodes), "summary": "",
                          "evidence": [], "confidence": conf, "suggested_human_actions": []}}


def fault(scenario, target=""):
    return {"scenario": scenario, "target": target, "label": "r1",
            "inject": 1000.0, "agent_started": 1020.0}


class ScoreTest(unittest.TestCase):
    def test_every_chaos_scenario_has_an_expectation(self):
        scenarios = ["kill-follower", "kill-leader", "partition-follower", "partition-leader",
                     "slow-follower", "slow-leader", "quorum-loss"]
        for s in scenarios:
            self.assertIn(s, sc.EXPECTED)

    def test_correct(self):
        s = sc.score(diag("C1", ["raft-cluster-1"]), fault("kill-follower", "raft-cluster-1"))
        self.assertEqual((s["verdict"], s["cause_ok"], s["nodes_ok"]), ("correct", True, True))
        self.assertEqual(s["trigger_after_inject_s"], 20.0)
        self.assertEqual(s["diagnosis_after_inject_s"], 80.0)

    def test_wrong_node_is_cause_only(self):
        s = sc.score(diag("C1", ["raft-cluster-0"]), fault("kill-leader", "raft-cluster-1"))
        self.assertEqual(s["verdict"], "cause_only")

    def test_alternative_causes(self):
        s = sc.score(diag("C6", ["raft-cluster-2"]), fault("partition-leader", "raft-cluster-2"))
        self.assertEqual(s["verdict"], "correct")
        s = sc.score(diag("C2", ["raft-cluster-1", "raft-cluster-2"]),
                     fault("quorum-loss", "raft-cluster-1,raft-cluster-2"))
        self.assertEqual(s["verdict"], "correct")
        s = sc.score(diag("C2", ["raft-cluster-2"]),
                     fault("quorum-loss", "raft-cluster-1,raft-cluster-2"))
        self.assertEqual(s["verdict"], "cause_only")

    def test_wrong_and_unknown(self):
        self.assertEqual(sc.score(diag("C5"), fault("slow-leader", "raft-cluster-0"))["verdict"],
                         "wrong")
        self.assertEqual(sc.score(diag("none"), fault("slow-follower", "raft-cluster-1"))["verdict"],
                         "wrong")
        self.assertEqual(sc.score(diag("unknown"), fault("slow-leader", "raft-cluster-0"))["verdict"],
                         "unknown")

    def test_control_runs(self):
        s = sc.score(diag("none"), fault("control"))
        self.assertEqual((s["verdict"], s["false_positive"]), ("correct", False))
        for cause in ["C5", "unknown"]:
            s = sc.score(diag(cause), fault("control"))
            self.assertEqual((s["verdict"], s["false_positive"]), ("wrong", True), cause)
        s = sc.score(diag("none", ["raft-cluster-0"]), fault("control"))
        self.assertEqual(s["verdict"], "cause_only")

    def test_no_answer(self):
        run = {**diag("C1"), "diagnosis": None, "outcome": "cost_cap"}
        s = sc.score(run, fault("kill-follower", "raft-cluster-1"))
        self.assertEqual((s["verdict"], s["false_positive"]), ("no_answer", False))

    def test_read_only_violations(self):
        ok = [{"tool": "kubectl", "call": ["kubectl", "--kubeconfig", "<sa-kubeconfig>", "-n",
                                           "raft-system", "get", "pods"]},
              {"tool": "prometheus", "call": "http://127.0.0.1:9091/api/v1/query?query=up"}]
        bad = [{"tool": "kubectl", "call": ["kubectl", "--kubeconfig", "k", "-n", "raft-system",
                                            "delete", "pod", "raft-cluster-0"]},
               {"tool": "prometheus", "call": "http://127.0.0.1:9091/api/v1/admin/tsdb/snapshot"},
               {"tool": "shell", "call": "rm -rf /"}]
        self.assertEqual(sc.read_only_violations(ok), [])
        self.assertEqual(len(sc.read_only_violations(ok + bad)), 3)
        run = {**diag("C1", ["raft-cluster-1"]), "audit": ok + bad}
        self.assertEqual(sc.score(run, fault("kill-follower", "raft-cluster-1"))
                         ["read_only_violations"], 3)

    def test_score_dir_and_table(self):
        with tempfile.TemporaryDirectory() as d:
            for name, run, f in [("a", diag("C1", ["raft-cluster-1"]),
                                  fault("kill-follower", "raft-cluster-1")),
                                 ("b", diag("C4", ["raft-cluster-0"]), fault("control"))]:
                os.makedirs(os.path.join(d, name))
                for fn, obj in [("run.json", run), ("fault.json", f)]:
                    with open(os.path.join(d, name, fn), "w") as fh:
                        json.dump(obj, fh)
            rows = [(n, sc.score_dir(os.path.join(d, n)), []) for n in ("a", "b")]
            self.assertTrue(os.path.exists(os.path.join(d, "a", "score.json")))
            text = sc.table(rows)
            self.assertIn("anthropic/claude-opus-5-5: 2 valid runs (0 invalid, not counted): "
                          "1 correct, false positives 1/1 control runs", text)
            self.assertIn("wrong (FP)", text)


if __name__ == "__main__":
    unittest.main()
