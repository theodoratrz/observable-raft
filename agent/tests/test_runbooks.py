"""The agent's clean runbook copy is current and holds no answer key."""

import os
import re
import unittest

from agent import build_runbooks as b


class RunbookCopyTest(unittest.TestCase):
    def test_committed_copy_matches_the_runbooks(self):
        built = b.build()
        self.assertEqual(sorted(os.listdir(b.OUT)), sorted(built))
        for name, text in built.items():
            with open(os.path.join(b.OUT, name)) as f:
                self.assertEqual(f.read(), text, f"{name} is stale: python3 -m agent.build_runbooks")

    def test_no_forbidden_reference_in_the_copy(self):
        for name in os.listdir(b.OUT):
            text = open(os.path.join(b.OUT, name)).read()
            body = text.split("-->", 1)[1]
            self.assertIsNone(b.FORBIDDEN.search(body), name)
            for target in re.findall(r"\]\(([^)#]+)", body):
                self.assertIn(target, os.listdir(b.OUT), f"{name} links outside the copy: {target}")

    def test_every_cause_and_alert_is_kept(self):
        causes = open(os.path.join(b.OUT, "causes.md")).read()
        for i in range(1, 8):
            self.assertIn(f"## C{i}:", causes)
        index = open(os.path.join(b.OUT, "index.md")).read()
        for alert in ["RaftLeaderAvailabilityFastBurn", "RaftWriteAvailabilityFastBurn",
                      "RaftWriteLatencyFastBurn", "RaftNodeDown"]:
            self.assertIn(alert, index)

    def test_forbidden_pattern_catches_result_references(self):
        for leak in ["see docs/results.md", "in the final chaos set", "Fix E",
                     "commit 7b997d7", "results/chaos/x/meta.json", "the Phase 1 probes",
                     "in all 12 kill-leader runs", "the README"]:
            self.assertIsNotNone(b.FORBIDDEN.search(leak), leak)
        for fine in ["raft_check_quorum_step_downs", "C6: Leader cut off",
                     "kubectl -n raft-system logs raft-cluster-N --since=15m"]:
            self.assertIsNone(b.FORBIDDEN.search(fine), fine)


if __name__ == "__main__":
    unittest.main()
