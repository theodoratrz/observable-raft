"""
Generates raft-slo.rules.test.yml (promtool unit tests) from
raft-slo.rules.yml, so expected alert labels and annotations always match
the rules verbatim. Re-run after editing alert labels or annotations:

    python monitoring/rules/gen_rule_tests.py

Needs PyYAML (dev-only; not used at runtime).
"""
from __future__ import annotations

from pathlib import Path

import yaml

HERE = Path(__file__).parent
RULES = yaml.safe_load((HERE / "raft-slo.rules.yml").read_text())
ALERTS = {r["alert"]: r for g in RULES["groups"] for r in g["rules"] if "alert" in r}


def exp(name: str, extra: dict | None = None) -> dict:
    rule = ALERTS[name]
    labels = dict(rule["labels"])
    labels["alertname"] = name
    labels.update(extra or {})
    # Prometheus expands {{ $labels.x }} in annotations; mirror that.
    annotations = {}
    for key, text in rule["annotations"].items():
        for name, value in labels.items():
            text = text.replace("{{ $labels.%s }}" % name, value)
        annotations[key] = text
    return {"exp_labels": labels, "exp_annotations": annotations}


def per_node(metric: str, values: list[str]) -> list[dict]:
    return [
        {"series": f'{metric}{{job="raft",instance="raft-cluster-{i}.raft:9090"}}', "values": v}
        for i, v in enumerate(values)
    ]


def up(steps: int, n: int = 3) -> list[dict]:
    """Every configured node is a scrape target (up exists even when 0)."""
    return per_node("up", [f"1x{steps}"] * n)


def sample(name: str, value: float) -> list[dict]:
    return [{"labels": name, "value": value}]


# Series are sampled every 15s: 240 steps = 1 hour. "1x239 0x39" is 240
# samples of 1 (0..59m45s) then 40 samples of 0 (60m..69m45s).
TESTS = [
    {
        "name": "leader outage of 10 minutes after 1 healthy hour",
        "interval": "15s",
        "input_series": up(480)
        + per_node("raft_current_term", ["5x480"] * 3)
        + per_node("raft_leader_known", ["1x480", "1x239 0x39 1x200", "1x239 0x39 1x200"]),
        "promql_expr_test": [
            {"expr": "raft:sli_leader_available", "eval_time": "30m", "exp_samples": sample("raft:sli_leader_available", 1)},
            {"expr": "raft:sli_leader_available", "eval_time": "65m", "exp_samples": sample("raft:sli_leader_available", 0)},
        ],
        "alert_rule_test": [
            {"eval_time": "59m", "alertname": "RaftLeaderAvailabilityFastBurn", "exp_alerts": []},
            # 30s in: at most 3 of 240 samples bad (1.25%) < 1.44%.
            {"eval_time": "60m30s", "alertname": "RaftLeaderAvailabilityFastBurn", "exp_alerts": []},
            # 2 minutes in: ~9/240 (3.75%) over 1h, ~9/20 over 5m.
            {"eval_time": "62m", "alertname": "RaftLeaderAvailabilityFastBurn", "exp_alerts": [exp("RaftLeaderAvailabilityFastBurn")]},
            {"eval_time": "62m", "alertname": "RaftLeaderAvailabilitySlowBurn", "exp_alerts": [exp("RaftLeaderAvailabilitySlowBurn")]},
            # 6 minutes after recovery the 5m window is clean: the fast burn
            # resolves; the slow burn (30m window) keeps firing.
            {"eval_time": "76m", "alertname": "RaftLeaderAvailabilityFastBurn", "exp_alerts": []},
            {"eval_time": "76m", "alertname": "RaftLeaderAvailabilitySlowBurn", "exp_alerts": [exp("RaftLeaderAvailabilitySlowBurn")]},
        ],
    },
    {
        "name": "a single partitioned node with a higher term does not count as an outage",
        "interval": "15s",
        "input_series": up(120)
        + per_node("raft_current_term", ["5x120", "5x120", "6+1x120"])
        + per_node("raft_leader_known", ["1x120", "1x120", "0x120"]),
        "promql_expr_test": [
            {"expr": "raft:sli_leader_available", "eval_time": "20m", "exp_samples": sample("raft:sli_leader_available", 1)},
            {"expr": "raft:leader_availability:error_ratio_5m", "eval_time": "20m", "exp_samples": sample("raft:leader_availability:error_ratio_5m", 0)},
        ],
        "alert_rule_test": [
            {"eval_time": "25m", "alertname": "RaftLeaderAvailabilityFastBurn", "exp_alerts": []},
        ],
    },
    {
        "name": "leaders known in different terms do not form a majority",
        "interval": "15s",
        "input_series": up(10)
        + per_node("raft_current_term", ["5x10", "6x10", "7x10"])
        + per_node("raft_leader_known", ["1x10", "1x10", "0x10"]),
        "promql_expr_test": [
            {"expr": "raft:sli_leader_available", "eval_time": "1m", "exp_samples": sample("raft:sli_leader_available", 0)},
        ],
    },
    {
        # 5-node cluster: 2 nodes agreeing is not a majority, 3 is.
        "name": "majority follows cluster size",
        "interval": "15s",
        "input_series": up(10, n=5)
        + per_node("raft_current_term", ["5x10"] * 5)
        + per_node("raft_leader_known", ["1x10", "1x10", "0x4 1x5", "0x10", "0x10"]),
        "promql_expr_test": [
            {"expr": "raft:sli_leader_available", "eval_time": "45s", "exp_samples": sample("raft:sli_leader_available", 0)},
            {"expr": "raft:sli_leader_available", "eval_time": "2m", "exp_samples": sample("raft:sli_leader_available", 1)},
        ],
    },
    {
        # Prometheus just restarted: nothing scraped yet for the first minute.
        # No sample must be recorded (not 0), and nothing must fire.
        # ("_x3": no samples at 0s, 15s, 30s, 45s.)
        "name": "no scrape results yet records nothing and pages nobody",
        "interval": "15s",
        "input_series": per_node("up", ["_x3 1x40"] * 3)
        + per_node("raft_current_term", ["_x3 5x40"] * 3)
        + per_node("raft_leader_known", ["_x3 1x40"] * 3),
        "promql_expr_test": [
            {"expr": "raft:sli_leader_available", "eval_time": "30s", "exp_samples": []},
            {"expr": "raft:sli_leader_available", "eval_time": "1m", "exp_samples": sample("raft:sli_leader_available", 1)},
        ],
        "alert_rule_test": [
            {"eval_time": "2m", "alertname": "RaftLeaderAvailabilityFastBurn", "exp_alerts": []},
            {"eval_time": "2m", "alertname": "RaftLeaderAvailabilitySlowBurn", "exp_alerts": []},
        ],
    },
    {
        "name": "no data from any node means no leader",
        "interval": "15s",
        "input_series": [{"series": 'up{job="raft",instance="raft-cluster-0.raft:9090"}', "values": "0x10"}],
        "promql_expr_test": [
            {"expr": "raft:sli_leader_available", "eval_time": "1m", "exp_samples": sample("raft:sli_leader_available", 0)},
        ],
    },
    {
        # 100 writes/s; from 60m on, 25 of them per second time out
        # (25% is exact in binary floating point; 20% is not).
        "name": "write failures at 25% fire the fast burn within minutes",
        "interval": "15s",
        "input_series": [
            {"series": 'raft_proposals_total{job="raft",instance="raft-cluster-0.raft:9090",result="ok"}', "values": "0+1500x239 360000+1125x240"},
            {"series": 'raft_proposals_total{job="raft",instance="raft-cluster-0.raft:9090",result="timeout"}', "values": "0x239 0+375x240"},
            {"series": 'raft_proposals_total{job="raft",instance="raft-cluster-0.raft:9090",result="leadership_lost"}', "values": "0x480"},
            # NOT_LEADER redirects must not count as failures.
            {"series": 'raft_proposals_total{job="raft",instance="raft-cluster-1.raft:9090",result="not_leader"}', "values": "0+5000x480"},
        ],
        "promql_expr_test": [
            {"expr": "raft:write_availability:error_ratio_5m", "eval_time": "50m", "exp_samples": sample("raft:write_availability:error_ratio_5m", 0)},
            {"expr": "raft:write_availability:error_ratio_5m", "eval_time": "80m", "exp_samples": sample("raft:write_availability:error_ratio_5m", 0.25)},
        ],
        "alert_rule_test": [
            {"eval_time": "59m", "alertname": "RaftWriteAvailabilityFastBurn", "exp_alerts": []},
            {"eval_time": "66m", "alertname": "RaftWriteAvailabilityFastBurn", "exp_alerts": [exp("RaftWriteAvailabilityFastBurn")]},
        ],
    },
    {
        "name": "no write traffic fires no write alerts",
        "interval": "15s",
        "input_series": [
            {"series": 'raft_proposals_total{job="raft",instance="raft-cluster-0.raft:9090",result="ok"}', "values": "0x300"},
            {"series": 'raft_proposals_total{job="raft",instance="raft-cluster-0.raft:9090",result="timeout"}', "values": "0x300"},
        ],
        "alert_rule_test": [
            {"eval_time": "70m", "alertname": "RaftWriteAvailabilityFastBurn", "exp_alerts": []},
            {"eval_time": "70m", "alertname": "RaftWriteAvailabilitySlowBurn", "exp_alerts": []},
        ],
    },
    {
        # 100 ok writes/s; from 60m on, half take longer than 50ms. The 1h
        # window needs >14.4% slow, i.e. ~17.3 minutes at 50%.
        "name": "half of writes slower than 50ms fires the fast burn after about 17 minutes",
        "interval": "15s",
        "input_series": [
            {"series": 'raft_propose_duration_seconds_bucket{job="raft",instance="raft-cluster-0.raft:9090",result="ok",le="0.05"}', "values": "0+1500x239 360000+750x240"},
            {"series": 'raft_propose_duration_seconds_count{job="raft",instance="raft-cluster-0.raft:9090",result="ok"}', "values": "0+1500x480"},
        ],
        "promql_expr_test": [
            {"expr": "raft:write_latency:error_ratio_5m", "eval_time": "80m", "exp_samples": sample("raft:write_latency:error_ratio_5m", 0.5)},
        ],
        "alert_rule_test": [
            {"eval_time": "70m", "alertname": "RaftWriteLatencyFastBurn", "exp_alerts": []},
            {"eval_time": "80m", "alertname": "RaftWriteLatencyFastBurn", "exp_alerts": [exp("RaftWriteLatencyFastBurn")]},
        ],
    },
    {
        "name": "node down alert after 1 minute",
        "interval": "15s",
        "input_series": [{"series": 'up{job="raft",instance="raft-cluster-2.raft:9090"}', "values": "1x4 0x20"}],
        "alert_rule_test": [
            {"eval_time": "1m30s", "alertname": "RaftNodeDown", "exp_alerts": []},
            {"eval_time": "3m", "alertname": "RaftNodeDown", "exp_alerts": [exp("RaftNodeDown", {"job": "raft", "instance": "raft-cluster-2.raft:9090"})]},
        ],
    },
]

HEADER = """\
# GENERATED by gen_rule_tests.py from raft-slo.rules.yml; edit the generator.
# Run:
#   docker run --rm -v "$PWD/monitoring:/m:ro" --entrypoint promtool \\
#     prom/prometheus:v3.5.0 test rules /m/rules/raft-slo.rules.test.yml
"""

if __name__ == "__main__":
    doc = {"rule_files": ["raft-slo.rules.yml"], "evaluation_interval": "15s", "tests": TESTS}
    (HERE / "raft-slo.rules.test.yml").write_text(HEADER + yaml.safe_dump(doc, sort_keys=False, width=200))
