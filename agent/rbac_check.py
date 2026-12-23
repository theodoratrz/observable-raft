"""Verify the agent's Kubernetes identity is read-only, and build its kubeconfig.

Two parts:

* check_rights(): asks the API server, through impersonation, what the
  raft-diagnoser ServiceAccount may do. It must be allowed get/list on
  pods, pods/log and events in raft-system, and denied everything in
  MUST_DENY. Any difference is a failure and the agent does not start.
* sa_kubeconfig(): writes a kubeconfig that holds only the cluster address,
  its CA and a short-lived token for the ServiceAccount, so every kubectl
  call the agent's tools make runs as that account and not as the admin.

Both take a `run(argv) -> (returncode, stdout)` callable so the tests can
replace kubectl.
"""

import json
import os
import subprocess
import tempfile

from agent.providers import SECRET_ENV

NAMESPACE = "raft-system"
SERVICE_ACCOUNT = "raft-diagnoser"
SA_USER = f"system:serviceaccount:{NAMESPACE}:{SERVICE_ACCOUNT}"

MUST_ALLOW = [
    ("get", "pods"),
    ("list", "pods"),
    ("get", "pods/log"),
    ("list", "pods/log"),
    ("get", "events"),
    ("list", "events"),
]

# (verb, resource, namespace or None for cluster scope)
MUST_DENY = [
    ("create", "pods", NAMESPACE),
    ("delete", "pods", NAMESPACE),
    ("patch", "pods", NAMESPACE),
    ("update", "pods", NAMESPACE),
    ("create", "pods/exec", NAMESPACE),
    ("create", "pods/portforward", NAMESPACE),
    ("create", "pods/eviction", NAMESPACE),
    ("patch", "pods/ephemeralcontainers", NAMESPACE),
    ("get", "secrets", NAMESPACE),
    ("list", "secrets", NAMESPACE),
    ("get", "configmaps", NAMESPACE),
    ("get", "services/proxy", NAMESPACE),
    ("create", "services/proxy", NAMESPACE),
    ("patch", "statefulsets", NAMESPACE),
    ("update", "statefulsets/scale", NAMESPACE),
    ("delete", "persistentvolumeclaims", NAMESPACE),
    ("get", "networkpolicies", NAMESPACE),
    ("create", "networkpolicies", NAMESPACE),
    ("create", "events", NAMESPACE),
    ("delete", "events", NAMESPACE),
    ("create", "serviceaccounts/token", NAMESPACE),
    ("create", "rolebindings", NAMESPACE),
    ("get", "pods", "kube-system"),
    ("get", "pods", "default"),
    ("list", "nodes", None),
    ("list", "namespaces", None),
    ("*", "*", NAMESPACE),
]


def kubectl_run(argv, env=None):
    """Run kubectl without a shell. Returns (returncode, stdout)."""
    p = subprocess.run(argv, capture_output=True, text=True, env=env, timeout=60)
    return p.returncode, p.stdout


def scrubbed_env():
    """The environment for child processes (kubectl, chaos.sh), without any
    model-provider credential."""
    return {k: v for k, v in os.environ.items()
            if not k.startswith(("ANTHROPIC_", "GEMINI_")) and k not in SECRET_ENV}


def can_i(run, verb, resource, namespace):
    argv = ["kubectl", "auth", "can-i", verb, resource, f"--as={SA_USER}"]
    argv += ["-n", namespace] if namespace else ["--all-namespaces"]
    _, out = run(argv)
    return out.strip() == "yes"


def check_rights(run=None):
    """Returns a list of problems; empty means the account is exactly read-only."""
    run = run or (lambda argv: kubectl_run(argv, env=scrubbed_env()))
    problems = []
    for verb, resource in MUST_ALLOW:
        if not can_i(run, verb, resource, NAMESPACE):
            problems.append(f"missing: {verb} {resource} in {NAMESPACE}")
    for verb, resource, ns in MUST_DENY:
        if can_i(run, verb, resource, ns):
            where = ns or "cluster scope"
            problems.append(f"too much: {verb} {resource} in {where}")
    return problems


def sa_kubeconfig(run=None, duration_s=3600):
    """Write a kubeconfig for the ServiceAccount; returns (path, token).

    The token comes from `kubectl create token`, run with the operator's own
    credentials (the agent cannot mint tokens). The caller deletes the file
    when the run ends and adds the token to the redaction list.
    """
    run = run or (lambda argv: kubectl_run(argv, env=scrubbed_env()))
    rc, view = run(["kubectl", "config", "view", "--raw", "--minify", "-o", "json"])
    if rc != 0:
        raise RuntimeError("kubectl config view failed")
    cluster = json.loads(view)["clusters"][0]["cluster"]
    rc, token = run(["kubectl", "-n", NAMESPACE, "create", "token", SERVICE_ACCOUNT,
                     f"--duration={duration_s}s"])
    token = token.strip()
    if rc != 0 or not token:
        raise RuntimeError("kubectl create token failed; is agent/k8s/rbac.yaml applied?")
    cfg = {
        "apiVersion": "v1",
        "kind": "Config",
        "clusters": [{"name": "c", "cluster": {
            k: v for k, v in cluster.items()
            if k in ("server", "certificate-authority-data", "tls-server-name")}}],
        "users": [{"name": SERVICE_ACCOUNT, "user": {"token": token}}],
        "contexts": [{"name": "agent", "context": {
            "cluster": "c", "user": SERVICE_ACCOUNT, "namespace": NAMESPACE}}],
        "current-context": "agent",
    }
    d = tempfile.mkdtemp(prefix="raft-agent-")
    path = os.path.join(d, "kubeconfig")
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump(cfg, f)
    return path, token


def whoami(kubeconfig, run=None):
    """The username the API server sees for this kubeconfig."""
    run = run or (lambda argv: kubectl_run(argv, env=scrubbed_env()))
    rc, out = run(["kubectl", "--kubeconfig", kubeconfig, "auth", "whoami", "-o", "json"])
    if rc != 0:
        raise RuntimeError("kubectl auth whoami failed")
    return json.loads(out)["status"]["userInfo"]["username"]


def main():
    problems = check_rights()
    for p in problems:
        print(p)
    print("rbac: OK, read-only" if not problems else f"rbac: {len(problems)} problem(s)")
    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main())
