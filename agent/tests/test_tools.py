"""The agent's tools: read-only argument lists, input limits, leak filters."""

import json
import unittest
import urllib.parse

from agent import tools as t

NOW = 1_800_000_000.0


def iso(ts):
    return t.iso(ts)


PODS_JSON = {
    "items": [
        {
            "metadata": {"name": "raft-cluster-1", "creationTimestamp": iso(NOW - 3600)},
            "spec": {
                "containers": [{"name": "raft"}],
                "ephemeralContainers": [{
                    "name": "chaos-20261222t001300z",
                    "image": "nicolaka/netshoot:v0.13",
                    "command": ["sh", "-c", "iptables -I INPUT -s 10.42.0.7 -j DROP"],
                }],
            },
            "status": {
                "phase": "Running",
                "podIP": "10.42.0.8",
                "conditions": [{"type": "Ready", "status": "True"}],
                "containerStatuses": [{
                    "name": "raft", "ready": True, "restartCount": 2,
                    "state": {"running": {"startedAt": iso(NOW - 60)}},
                    "lastState": {"terminated": {"reason": "Error", "exitCode": 137}},
                }],
                "ephemeralContainerStatuses": [{
                    "name": "chaos-20261222t001300z",
                    "state": {"terminated": {"exitCode": 0}}}],
            },
        },
        {
            "metadata": {"name": "raft-cluster-0", "creationTimestamp": iso(NOW - 7200)},
            "spec": {"containers": [{"name": "raft"}]},
            "status": {"phase": "Running", "containerStatuses": [
                {"name": "raft", "ready": True, "restartCount": 0,
                 "state": {"running": {}}}]},
        },
        # The selector would not return this, but the filter must hold anyway.
        {"metadata": {"name": "chaos-20261222t001300z-abcde"},
         "spec": {}, "status": {"phase": "Running"}},
    ]
}


def event(name, reason, msg, age, field=None, kind="Pod"):
    obj = {"kind": kind, "name": name}
    if field:
        obj["fieldPath"] = field
    return {"involvedObject": obj, "reason": reason, "message": msg, "type": "Normal",
            "count": 1, "lastTimestamp": iso(NOW - age),
            "metadata": {"creationTimestamp": iso(NOW - age)}}


EVENTS_JSON = {"items": [
    event("raft-cluster-1", "Started", "Started container raft", 30, "spec.containers{raft}"),
    event("raft-cluster-1", "Created", "Created container chaos-20261222t001300z", 40,
          "spec.ephemeralContainers{chaos-20261222t001300z}"),
    event("raft-cluster-1", "Pulled", 'Container image "nicolaka/netshoot:v0.13" present', 41,
          "spec.ephemeralContainers{chaos-20261222t001300z}"),
    event("chaos-20261222t001300z-abcde", "Started", "Started container loadgen", 50,
          "spec.containers{loadgen}"),
    event("raft-cluster", "SuccessfulDelete", "delete Pod raft-cluster-2 in StatefulSet",
          20, kind="StatefulSet"),
    event("raft-cluster-0", "Killing", "Stopping container raft", 5000,
          "spec.containers{raft}"),
    event("raft-cluster-2", "Killing", "Stopping container raft", 25, "spec.containers{raft}"),
    event("raft-cluster", "SuccessfulCreate", "create Pod raft-cluster-2 in StatefulSet",
          10, kind="StatefulSet"),
    event("raft-cluster-1", "Killing", "Container raft failed liveness probe, will be restarted",
          15, "spec.containers{raft}"),
    event("raft-cluster-1", "OOMKilling", "Memory cgroup out of memory", 16),
]}


class FakeKube:
    def __init__(self):
        self.argvs = []
        self.logs = ""

    def __call__(self, argv):
        self.argvs.append(argv)
        if "pods" in argv:
            return 0, json.dumps(PODS_JSON)
        if "events" in argv:
            return 0, json.dumps(EVENTS_JSON)
        if "logs" in argv:
            return 0, self.logs
        return 1, "unexpected"


def make(http_get=None):
    kube = FakeKube()
    tools = t.Tools("/tmp/kc", "http://127.0.0.1:9091", run=kube,
                    http_get=http_get or (lambda url: "{}"), now=lambda: NOW)
    return tools, kube


class KubernetesToolsTest(unittest.TestCase):
    def test_pod_summary_hides_fault_injection_containers(self):
        tools, _ = make()
        text, err = tools.call("list_pods", {})
        self.assertFalse(err)
        for leak in ["iptables", "netshoot", "chaos", "ephemeral", "DROP"]:
            self.assertNotIn(leak, text)
        data = json.loads(text)
        self.assertEqual([p["pod"] for p in data["pods"]], ["raft-cluster-0", "raft-cluster-1"])
        self.assertEqual(data["missing"], ["raft-cluster-2"])
        self.assertEqual(data["pods"][1]["restarts"], 2)
        self.assertEqual(data["pods"][1]["last_state"]["terminated"]["exitCode"], 137)

    def test_events_keep_raft_objects_and_drop_injection_and_old_ones(self):
        tools, _ = make()
        text, err = tools.call("list_events", {"since_seconds": 600})
        self.assertFalse(err)
        self.assertIn("Started container raft", text)
        self.assertIn("failed liveness probe", text)  # a real failure signal stays
        self.assertIn("OOMKilling", text)
        for leak in ["chaos", "netshoot", "loadgen", "StatefulSet", "SuccessfulDelete",
                     "SuccessfulCreate", "Stopping container"]:
            self.assertNotIn(leak, text)
        self.assertTrue(text.startswith("3 events"))

    def test_logs_argv_is_fixed_and_read_only(self):
        tools, kube = make()
        kube.logs = "\n".join(f"2026 line {i} Became leader" if i % 2 else f"2026 line {i}"
                              for i in range(10))
        text, err = tools.call("get_pod_logs", {"pod": "raft-cluster-2", "since_seconds": 300,
                                                "grep": "became LEADER", "max_lines": 2})
        self.assertFalse(err)
        self.assertEqual(kube.argvs[-1], [
            "kubectl", "--kubeconfig", "/tmp/kc", "-n", "raft-system", "logs", "raft-cluster-2",
            "-c", "raft", "--timestamps", "--since=300s", "--tail=5000"])
        self.assertIn("5 matching lines, showing the last 2", text)
        self.assertIn("line 9", text)
        self.assertNotIn("line 1 ", text)

    def test_previous_flag(self):
        tools, kube = make()
        tools.call("get_pod_logs", {"pod": "raft-cluster-0", "since_seconds": 60, "previous": True})
        self.assertEqual(kube.argvs[-1][-1], "--previous")

    def test_bad_pod_names_are_refused_before_kubectl(self):
        tools, kube = make()
        for pod in ["raft-cluster-3", "raft-cluster-0; kubectl delete pod x", "../etc",
                    "chaos-20261222t001300z-abcde", "alert-sink"]:
            text, err = tools.call("get_pod_logs", {"pod": pod, "since_seconds": 60})
            self.assertTrue(err, pod)
        self.assertEqual(kube.argvs, [])

    def test_limits(self):
        tools, _ = make()
        for args in [{"pod": "raft-cluster-0", "since_seconds": 99999},
                     {"pod": "raft-cluster-0", "since_seconds": 60, "max_lines": 10_000},
                     {"pod": "raft-cluster-0", "since_seconds": 60, "grep": "x" * 101},
                     {"pod": "raft-cluster-0", "since_seconds": 60, "follow": True}]:
            self.assertTrue(tools.call("get_pod_logs", args)[1], args)

    def test_only_get_and_logs_ever_reach_kubectl(self):
        tools, kube = make()
        tools.call("list_pods", {})
        tools.call("list_events", {"since_seconds": 60})
        tools.call("get_pod_logs", {"pod": "raft-cluster-0", "since_seconds": 60})
        for argv in kube.argvs:
            self.assertEqual(argv[:5], ["kubectl", "--kubeconfig", "/tmp/kc", "-n", "raft-system"])
            self.assertIn(argv[5], ("get", "logs"))
        for verb in ["delete", "exec", "port-forward", "scale", "apply", "debug"]:
            with self.assertRaises(AssertionError):
                tools.kubectl(verb, "pod", "raft-cluster-0")


class PrometheusToolsTest(unittest.TestCase):
    def test_instant_query(self):
        urls = []

        def get(url):
            urls.append(url)
            return json.dumps({"status": "success", "data": {"resultType": "vector", "result": [
                {"metric": {"__name__": "up", "instance": "raft-cluster-0.raft:9090"},
                 "value": [NOW, "1"]},
                {"metric": {"__name__": "up", "instance": "raft-cluster-1.raft:9090"},
                 "value": [NOW, "0"]}]}})

        tools, _ = make(get)
        text, err = tools.call("prometheus_query", {"query": 'up{job="raft"}', "minutes_ago": 2})
        self.assertFalse(err)
        self.assertIn('up{instance="raft-cluster-1.raft:9090"} 0', text)
        u = urllib.parse.urlparse(urls[0])
        self.assertEqual((u.scheme, u.hostname, u.port, u.path), ("http", "127.0.0.1", 9091,
                                                                  "/api/v1/query"))
        q = urllib.parse.parse_qs(u.query)
        self.assertEqual(q["query"], ['up{job="raft"}'])
        self.assertEqual(float(q["time"][0]), NOW - 120)

    def test_range_query_grid_and_point_limit(self):
        def get(url):
            return json.dumps({"status": "success", "data": {"resultType": "matrix", "result": [
                {"metric": {"instance": "a"},
                 "values": [[NOW - 60, "1"], [NOW - 30, "2.123456"]]}]}})

        tools, _ = make(get)
        text, err = tools.call("prometheus_query_range",
                               {"query": "x", "lookback_minutes": 1, "step_seconds": 30})
        self.assertFalse(err)
        self.assertIn('{instance="a"}: 1 2.123 _', text)
        text, err = tools.call("prometheus_query_range",
                               {"query": "x", "lookback_minutes": 180, "step_seconds": 5})
        self.assertTrue(err)
        self.assertIn("at most 240", text)

    def test_prometheus_errors_are_returned_not_raised(self):
        tools, _ = make(lambda url: json.dumps({"status": "error", "errorType": "bad_data",
                                                "error": "parse error"}))
        text, err = tools.call("prometheus_query", {"query": "up{"})
        self.assertTrue(err)
        self.assertIn("parse error", text)

    def test_only_local_prometheus(self):
        for url in ["http://prometheus.example.com:9090", "https://127.0.0.1:9090",
                    "http://10.0.0.1:9090"]:
            with self.assertRaises(ValueError):
                t.Tools("/tmp/kc", url)

    def test_admin_paths_are_unreachable(self):
        tools, _ = make()
        for path in ["/api/v1/admin/tsdb/delete_series", "/-/quit", "/api/v1/series"]:
            with self.assertRaises(AssertionError):
                tools.prom_get(path, {})


class RunbookToolTest(unittest.TestCase):
    def test_reads_the_clean_copy_only(self):
        tools, _ = make()
        text, err = tools.call("read_runbook", {"name": "causes.md"})
        self.assertFalse(err)
        self.assertIn("## C6:", text)
        for name in ["../../README.md", "../../docs/results.md", "/etc/passwd",
                     "../runbooks/causes.md", "README.md"]:
            self.assertTrue(tools.call("read_runbook", {"name": name})[1], name)


class SpecTest(unittest.TestCase):
    def test_specs_are_stable_and_closed(self):
        self.assertEqual(t.tool_specs(), t.tool_specs())
        for spec in t.tool_specs():
            self.assertTrue(hasattr(t.Tools, "t_" + spec["name"]), spec["name"])
            self.assertIs(spec["input_schema"]["additionalProperties"], False)

    def test_unknown_tool(self):
        tools, _ = make()
        self.assertEqual(tools.call("kubectl", {"args": "delete"}), ("unknown tool: kubectl", True))
        self.assertEqual(tools.call("prom_get", {})[1], True)


if __name__ == "__main__":
    unittest.main()
