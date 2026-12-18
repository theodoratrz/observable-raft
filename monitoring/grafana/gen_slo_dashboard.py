"""
Generates raft-slo-dashboard.json (Grafana) from the recording rules in
monitoring/rules/raft-slo.rules.yml. Stdlib only. Re-run after changing SLOs:

    python3 monitoring/grafana/gen_slo_dashboard.py

Colours: the two burn-rate windows use categorical slots 1-2 (blue, orange;
dark-theme steps, validated for colour-vision deficiency). Threshold lines
and budget states use the reserved status colours and are always named in
the panel title, so colour never carries meaning alone.
"""
from __future__ import annotations

import json
from pathlib import Path

DS = "Prometheus"
SERIES_1 = "#338ced"  # 1h window
SERIES_2 = "#e76624"  # 6h window
CRITICAL = "#dc3c3d"
WARNING = "#fbb315"
GOOD = "#0aac23"

SLIS = [
    # key, title, objective, what an "error" is
    ("leader_availability", "Leader availability", 0.999, "seconds with no majority leader"),
    ("write_availability", "Write availability", 0.999, "writes that failed (timeout / leadership lost)"),
    ("write_latency", "Write latency (≤ 50 ms)", 0.99, "successful writes slower than 50 ms"),
]

_next_id = 0


def pid() -> int:
    global _next_id
    _next_id += 1
    return _next_id


def target(expr: str, legend: str) -> dict:
    return {"datasource": DS, "expr": expr, "legendFormat": legend, "refId": chr(64 + pid() % 26 + 1)}


def row(title: str, y: int) -> dict:
    return {"type": "row", "title": title, "id": pid(), "collapsed": False, "gridPos": {"h": 1, "w": 24, "x": 0, "y": y}, "panels": []}


def stat(title, expr, unit, x, y, w, steps, description, decimals=3):
    return {
        "type": "stat", "title": title, "id": pid(), "datasource": DS, "description": description,
        "gridPos": {"h": 6, "w": w, "x": x, "y": y},
        "targets": [target(expr, "")],
        "options": {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                    "colorMode": "background", "graphMode": "none", "textMode": "value", "justifyMode": "center"},
        "fieldConfig": {"defaults": {"unit": unit, "decimals": decimals,
                                     "thresholds": {"mode": "absolute", "steps": steps},
                                     "noValue": "no data yet"}, "overrides": []},
    }


def timeseries(title, targets, x, y, w, unit, description, thresholds=None, colors=None, legend=True, step=False, max_=None):
    overrides = [
        {"matcher": {"id": "byName", "options": name}, "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": c}}]}
        for name, c in (colors or {}).items()
    ]
    custom = {"lineWidth": 2, "fillOpacity": 0, "showPoints": "never", "spanNulls": False,
              "lineInterpolation": "stepAfter" if step else "linear",
              "thresholdsStyle": {"mode": "dashed" if thresholds else "off"},
              "axisSoftMin": 0}
    defaults = {"unit": unit, "custom": custom, "color": {"mode": "fixed", "fixedColor": SERIES_1}}
    if max_ is not None:
        defaults["max"] = max_
    if thresholds:
        defaults["thresholds"] = {"mode": "absolute", "steps": thresholds}
    return {
        "type": "timeseries", "title": title, "id": pid(), "datasource": DS, "description": description,
        "gridPos": {"h": 8, "w": w, "x": x, "y": y},
        "targets": targets,
        "options": {"legend": {"showLegend": legend, "displayMode": "list", "placement": "bottom"},
                    "tooltip": {"mode": "multi", "sort": "none"}},
        "fieldConfig": {"defaults": defaults, "overrides": overrides},
    }


def build() -> dict:
    panels = []
    y = 0
    panels.append(row("Now", y)); y += 1
    panels.append(timeseries(
        "Majority agrees on a leader (1 = yes, 0 = no)",
        [target("raft:sli_leader_available", "majority leader")],
        0, y, 16, "none",
        "raft:sli_leader_available, evaluated every second: 1 when a majority of nodes report the same leader term.",
        legend=False, step=True, max_=1,
    ))
    panels.append({
        "type": "table", "title": "Firing alerts", "id": pid(), "datasource": DS,
        "description": "ALERTS{alertstate=\"firing\"}. Runbooks: docs/runbooks/.",
        "gridPos": {"h": 8, "w": 8, "x": 16, "y": y},
        "targets": [{**target('ALERTS{alertstate="firing"}', ""), "format": "table", "instant": True}],
        "options": {"showHeader": True},
        "fieldConfig": {"defaults": {"noValue": "none firing"}, "overrides": []},
        "transformations": [{"id": "organize", "options": {
            "excludeByName": {"Time": True, "Value": True, "__name__": True, "alertstate": True, "window": True},
            "indexByName": {"alertname": 0, "severity": 1, "slo": 2}}}],
    })
    y += 8

    for key, title, objective, error_desc in SLIS:
        budget = 1 - objective
        panels.append(row(f"{title}: SLO {objective:.1%} over 30 days", y)); y += 1
        panels.append(stat(
            f"{title}, 30 days (target {objective:.1%})",
            f"1 - raft:{key}:error_ratio_30d", "percentunit", 0, y, 5,
            [{"color": CRITICAL, "value": None}, {"color": GOOD, "value": objective}],
            f"Share of good events over the data Prometheus holds, up to 30 days. Errors: {error_desc}. Red below target, green at or above.",
            decimals=3,
        ))
        panels.append(stat(
            "Error budget left, 30 days (red < 0, yellow < 25%)",
            f"raft:{key}:budget_remaining_30d", "percentunit", 5, y, 5,
            [{"color": CRITICAL, "value": None}, {"color": WARNING, "value": 0}, {"color": GOOD, "value": 0.25}],
            f"1 - (30-day error ratio / {budget:g}). Negative means the SLO is breached.",
            decimals=1,
        ))
        panels.append(timeseries(
            "Burn rate (dashed: red = page at 14.4×, yellow = ticket at 6×)",
            [target(f"raft:{key}:burn_rate_1h", "1h window"), target(f"raft:{key}:burn_rate_6h", "6h window")],
            10, y, 8, "none",
            f"Error ratio divided by the error budget ({budget:g}). 1× spends the budget in exactly 30 days. "
            "Fast-burn alert: 1h and 5m above 14.4×. Slow-burn alert: 6h and 30m above 6×.",
            thresholds=[{"color": "transparent", "value": None}, {"color": WARNING, "value": 6}, {"color": CRITICAL, "value": 14.4}],
            colors={"1h window": SERIES_1, "6h window": SERIES_2},
        ))
        panels.append(timeseries(
            "Error ratio, last 5 minutes",
            [target(f"raft:{key}:error_ratio_5m", "5m error ratio")],
            18, y, 6, "percentunit",
            f"Errors: {error_desc}. Empty when there is no traffic.",
            legend=False,
        ))
        y += 8

    return {
        "title": "Raft SLOs",
        "uid": "raft-slo",
        "tags": ["raft", "slo"],
        "schemaVersion": 39,
        "editable": True,
        "time": {"from": "now-1h", "to": "now"},
        "refresh": "10s",
        "timezone": "",
        "templating": {"list": []},
        "annotations": {"list": []},
        "panels": panels,
    }


if __name__ == "__main__":
    out = Path(__file__).parent / "raft-slo-dashboard.json"
    out.write_text(json.dumps(build(), indent=2) + "\n")
    print(f"wrote {out}")
