"""Checks on the Kubernetes manifests that the Raft nodes depend on.

Plain text parsing, so CI needs no YAML library.
"""

import os
import re
import unittest

K8S = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "k8s")


def read(name):
    with open(os.path.join(K8S, name)) as f:
        return f.read()


def top_level_spec(text):
    """The lines of the first document's `spec:` block, comments removed."""
    lines = [re.sub(r"\s+#.*$", "", l) for l in text.split("\n---")[0].splitlines()]
    out, inside = [], False
    for line in lines:
        if line.startswith("spec:"):
            inside = True
            continue
        if inside and line and not line.startswith(" "):
            break
        if inside:
            out.append(line)
    return out


class RaftServiceTests(unittest.TestCase):
    def test_headless_service_publishes_pods_before_they_are_ready(self):
        # Peers resolve each other by pod DNS name; a restarted node must be
        # resolvable as soon as it runs (Fix D).
        spec = top_level_spec(read("raft-service.yaml"))
        self.assertIn("  clusterIP: None", spec)
        self.assertIn("  publishNotReadyAddresses: true", spec)

    def test_statefulset_uses_that_service_for_pod_names(self):
        spec = top_level_spec(read("raft-deployment.yaml"))
        self.assertIn("  serviceName: raft", spec)

    def test_parser_sees_a_missing_setting(self):
        spec = top_level_spec("spec:\n  clusterIP: None\n  selector:\n    app: raft\n")
        self.assertNotIn("  publishNotReadyAddresses: true", spec)


if __name__ == "__main__":
    unittest.main()
