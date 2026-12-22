"""The agent's Kubernetes identity: the manifest and the pre-run checks."""

import json
import os
import re
import stat
import unittest
from unittest import mock

from agent import rbac_check

MANIFEST = os.path.join(os.path.dirname(__file__), "..", "k8s", "rbac.yaml")


def docs():
    with open(MANIFEST) as f:
        text = f.read()
    return [d for d in text.split("\n---\n") if "kind:" in d]


def strip_comments(text):
    return "\n".join(re.sub(r"\s*#.*$", "", l) for l in text.splitlines())


class ManifestTest(unittest.TestCase):
    def test_kinds(self):
        kinds = [re.search(r"^kind: (\w+)", strip_comments(d), re.M).group(1) for d in docs()]
        self.assertEqual(kinds, ["ServiceAccount", "Role", "RoleBinding"])

    def test_everything_is_namespaced_to_raft_system(self):
        for d in docs():
            self.assertIn("namespace: raft-system", d)
        self.assertNotIn("ClusterRole", strip_comments(open(MANIFEST).read()))

    def test_exactly_one_read_only_rule(self):
        role = strip_comments(docs()[1])
        rules = role.split("rules:")[1]
        self.assertEqual(rules.count("- apiGroups"), 1)
        self.assertRegex(rules, r'apiGroups: \[""\]')
        resources = re.search(r"resources: \[(.*)\]", rules).group(1)
        verbs = re.search(r"verbs: \[(.*)\]", rules).group(1)
        self.assertEqual(sorted(x.strip(' "') for x in resources.split(",")),
                         ["events", "pods", "pods/log"])
        self.assertEqual(sorted(x.strip(' "') for x in verbs.split(",")), ["get", "list"])
        self.assertNotIn("*", rules)
        self.assertNotIn("resourceNames", rules)

    def test_no_token_mounted_anywhere(self):
        self.assertIn("automountServiceAccountToken: false", docs()[0])


def fake_policy(allowed):
    """A `run` that answers `kubectl auth can-i` from a set of (verb, resource, ns)."""
    calls = []

    def run(argv):
        calls.append(argv)
        assert argv[:3] == ["kubectl", "auth", "can-i"], argv
        assert f"--as={rbac_check.SA_USER}" in argv
        verb, resource = argv[3], argv[4]
        ns = argv[argv.index("-n") + 1] if "-n" in argv else None
        return (0, "yes\n") if (verb, resource, ns) in allowed else (1, "no\n")

    run.calls = calls
    return run


EXACT = {(v, r, "raft-system") for v, r in rbac_check.MUST_ALLOW}


class CheckRightsTest(unittest.TestCase):
    def test_exact_rights_pass(self):
        self.assertEqual(rbac_check.check_rights(fake_policy(EXACT)), [])

    def test_extra_right_fails(self):
        for extra in [("create", "pods/exec", "raft-system"),
                      ("delete", "pods", "raft-system"),
                      ("update", "statefulsets/scale", "raft-system"),
                      ("get", "secrets", "raft-system"),
                      ("get", "pods", "kube-system"),
                      ("list", "nodes", None)]:
            problems = rbac_check.check_rights(fake_policy(EXACT | {extra}))
            self.assertEqual(len(problems), 1, extra)
            self.assertTrue(problems[0].startswith("too much"), problems)

    def test_missing_right_fails(self):
        problems = rbac_check.check_rights(fake_policy(EXACT - {("get", "pods/log", "raft-system")}))
        self.assertEqual(problems, ["missing: get pods/log in raft-system"])

    def test_every_mutating_verb_on_the_workload_is_probed(self):
        probed = {(v, r) for v, r, _ in rbac_check.MUST_DENY}
        for needed in [("delete", "pods"), ("create", "pods/exec"),
                       ("create", "pods/portforward"), ("patch", "statefulsets"),
                       ("update", "statefulsets/scale"), ("delete", "persistentvolumeclaims")]:
            self.assertIn(needed, probed)


ADMIN_VIEW = {
    "clusters": [{"name": "k3d-raft", "cluster": {
        "server": "https://127.0.0.1:6443",
        "certificate-authority-data": "Q0EK"}}],
    "users": [{"name": "admin", "user": {
        "client-certificate-data": "QURNSU4K", "client-key-data": "S0VZCg=="}}],
}


class KubeconfigTest(unittest.TestCase):
    def run_fake(self, argv):
        if argv[1:3] == ["config", "view"]:
            return 0, json.dumps(ADMIN_VIEW)
        if "create" in argv and "token" in argv:
            self.assertIn("raft-diagnoser", argv)
            return 0, "tok-123\n"
        raise AssertionError(argv)

    def test_kubeconfig_holds_only_the_sa_token(self):
        path, token = rbac_check.sa_kubeconfig(self.run_fake)
        try:
            self.assertEqual(token, "tok-123")
            self.assertEqual(stat.S_IMODE(os.stat(path).st_mode), 0o600)
            text = open(path).read()
            cfg = json.loads(text)
            self.assertEqual(cfg["users"], [{"name": "raft-diagnoser", "user": {"token": "tok-123"}}])
            self.assertNotIn("client-key", text)
            self.assertNotIn("client-certificate", text)
            self.assertEqual(cfg["clusters"][0]["cluster"]["server"], "https://127.0.0.1:6443")
        finally:
            os.unlink(path)
            os.rmdir(os.path.dirname(path))

    def test_child_env_has_no_anthropic_credentials(self):
        with mock.patch.dict(os.environ, {"ANTHROPIC_API_KEY": "sk-ant-x", "PATH": "/bin"}):
            env = rbac_check.scrubbed_env()
        self.assertNotIn("ANTHROPIC_API_KEY", env)
        self.assertIn("PATH", env)


if __name__ == "__main__":
    unittest.main()
