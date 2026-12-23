"""The scripted stand-in for a model (--offline-smoke): no API, no key, no cost.

Turn 1 calls every read tool once over everything it can show (pod
status, events, every pod's current and previous logs, alerts, every
metric series); turn 2 submits "unknown". Used to test the plumbing and to
check that nothing the tools return reveals how a fault was injected.
"""

from agent.model_api import Adapter, ToolUse, Turn
from agent.tools import PODS

ZERO = {"input_tokens": 0, "cache_creation_input_tokens": 0, "cache_read_input_tokens": 0,
        "output_tokens": 0}


def script():
    calls = [("list_pods", {}), ("list_events", {"since_seconds": 3600})]
    for pod in PODS:
        calls.append(("get_pod_logs", {"pod": pod, "since_seconds": 900, "max_lines": 300}))
        calls.append(("get_pod_logs", {"pod": pod, "since_seconds": 3600, "previous": True,
                                       "max_lines": 300}))
    calls += [
        ("prometheus_query", {"query": 'ALERTS'}),
        ("prometheus_query", {"query": 'group by (__name__, job, instance) '
                                       '({__name__=~".+"})'}),
        ("prometheus_query", {"query": 'count by (__name__) ({__name__=~".+"})'}),
        ("prometheus_query_range", {"query": 'raft_current_term', "lookback_minutes": 15,
                                    "step_seconds": 15}),
    ]
    return calls


class OfflineAdapter(Adapter):
    provider = "offline"

    def __init__(self, client=None, model="offline-smoke", **kw):
        super().__init__(client, "offline-smoke", **kw)
        self.turn = 0

    def start(self, trigger_text):
        self.turn = 0

    def send(self):
        self.turn += 1
        if self.turn == 1:
            uses = [ToolUse(f"s{i}", n, a) for i, (n, a) in enumerate(script())]
        else:
            uses = [ToolUse("submit", "submit_diagnosis", {
                "cause_id": "unknown", "nodes": [], "summary": "offline smoke test, no model",
                "evidence": [], "confidence": "low", "suggested_human_actions": []})]
        blocks = [{"type": "tool_use", "id": u.id, "name": u.name, "input": u.args} for u in uses]
        return Turn(stop="tool_use", stop_reason="tool_use", tool_uses=uses, usage=dict(ZERO),
                    served_by="offline-smoke", content=blocks)

    def add_assistant(self, turn):
        pass

    def add_tool_results(self, results):
        pass

    def add_user_text(self, text):
        pass
