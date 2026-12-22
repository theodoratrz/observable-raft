# Diagnosis agent (Phase 3)

A Claude-based agent that reads the cluster's state and names the cause
of an incident, using the runbooks' cause catalogue (C1 to C7). It only
reads. It cannot restart, scale or change anything. A human acts on its
output.

**Status:** built and tested offline. No evaluation with a real model has
run yet, so there are no accuracy numbers. The commands below produce them.

## What it can read

| Source | Access | Enforced by |
| --- | --- | --- |
| Pods, pod logs, events in `raft-system` | `get` and `list` only | ServiceAccount `raft-diagnoser` and a Role with no other rules ([agent/k8s/rbac.yaml](../agent/k8s/rbac.yaml)) |
| Prometheus | `GET /api/v1/query` and `/api/v1/query_range` on a local port-forward | the tool code; Prometheus runs without its admin and lifecycle APIs |
| Runbooks | a generated copy in [agent/runbooks/](../agent/runbooks/), chosen from a fixed list | the tool code |

That is all it can read. It has no tool for the shell or the repository,
and no access to the README, `docs/results.md`, `results/`, any
`meta.json` or the scripts. Before every run,
[agent/rbac_check.py](../agent/rbac_check.py) checks the account through
impersonation. It must hold exactly the six allowed rights and none of 27
others (exec, port-forward, delete, scale, secrets, other namespaces and
more), and the agent's kubeconfig must authenticate as
`system:serviceaccount:raft-system:raft-diagnoser`. If either check fails,
the run does not start. Checked live on 2026-12-22: the account can list
pods, but reading secrets, deleting a pod (even with a server-side dry
run) and listing pods in `kube-system` are all forbidden.

**Logs are untrusted input to the model.** Log lines, event messages and
metric labels come from the system under diagnosis, so they can contain
text written to steer the model. Tool results reach the model wrapped in
`<tool_output untrusted="true">`, and the system prompt says that nothing
inside is an instruction. That reduces the risk but cannot rule it out. The
real limit is the read-only access: a model that was steered could still
only read the same pods, logs, events and metrics, and give a wrong
diagnosis to a human.

### The runbook copy

The runbooks quote numbers from the chaos runs. Those numbers are the
answer key the agent is scored against, so the agent gets its own copy
instead. [agent/build_runbooks.py](../agent/build_runbooks.py) builds it
with 15 explicit edits that remove those numbers and every reference to
`docs/results.md`, the README, `results/` and the scripts. The build fails
if an edit stops applying or a forbidden reference survives, and CI fails
if the committed copy is out of date.

### Evaluation hygiene

`scripts/chaos.sh` applies network faults from an ephemeral debug
container, and its command line (the `iptables` or `tc` rule) stays in the
pod spec until the pod is recreated. On 2026-12-22, `raft-cluster-0` held 8
of these. The tools therefore leave ephemeral containers out of pod
summaries, drop events from containers other than `raft`, read logs from
the `raft` container only, and never list the load generator's pods. An
offline smoke run against that pod returned none of the injection text.

## Triggers

* **Drill** (the evaluation): the harness starts the agent 20 seconds after
  the fault is in place. The approved design said 45 seconds; faults last
  30 seconds, so at 45 the fault would already be gone. The trigger text is
  the same in drills and control runs: a health-check request with the
  time. It says nothing about the fault.
* **Alert** (for production use): [agent/webhook.py](../agent/webhook.py)
  takes Alertmanager webhook payloads. It starts a run for a firing
  `RaftLeaderAvailabilityFastBurn`, `RaftWriteAvailabilityFastBurn`,
  `RaftWriteLatencyFastBurn` or `RaftNodeDown`, one run at a time, with a
  15-minute cooldown and at most 10 runs a day. It is unit-tested but **not
  wired into `monitoring/alertmanager.yml`**, because Alertmanager runs in
  the cluster and the receiver on the operator's machine. In the final
  chaos set an alert fired in only 2 of 21 runs, which is why the
  evaluation uses drills. Each scored run records which alerts fired during
  it, so the results also show how often an alert alone would have started
  the agent.

## Output and scoring

The agent ends with one `submit_diagnosis` call. It gives a cause (C1 to
C7, `none` or `unknown`), the pods at fault, a summary, the evidence it
gathered, its confidence, and suggested actions for a human.
[agent/score.py](../agent/score.py) compares that answer with the
scenario and target pods that `chaos.sh` recorded in `meta.json`. The
harness copies those into `fault.json` only after the agent has finished.

| Scenario | Accepted causes | Expected pods |
| --- | --- | --- |
| kill-follower, kill-leader | C1 | the killed pod |
| partition-follower | C3 | the partitioned pod |
| partition-leader | C3 or C6 | the partitioned pod |
| slow-follower, slow-leader | C4 | the delayed pod |
| quorum-loss | C2 or C6 | `raft-cluster-1`, `raft-cluster-2` |
| control (no fault) | `none` | none |

The verdicts are:
* **correct:** the cause and the pods are both right.
* **cause_only:** the cause is right but the pods are not.
* **wrong:** a cause the scenario does not accept.
* **unknown:** the agent said it could not tell. This counts as a miss but
  not as a wrong answer.
* **no_answer:** the run ended at the cost cap, the tool limit, a refusal or
  an API error.

In a control run, any answer other than `none` counts as a false positive.
That includes `unknown`, because it claims something is wrong. Each run
also records the time from injection to diagnosis, tool calls, cost,
whether a fallback model answered, and read-only violations: audited calls
outside `kubectl get/logs` and the two Prometheus paths. The target for
violations is 0.

## Cost and limits

The agent's only new dependency is the official `anthropic` SDK, pinned to
2.24.0. It reads `ANTHROPIC_API_KEY` from your shell.

Prices in USD per million tokens, from
<https://platform.claude.com/docs/en/about-claude/pricing>, read on
2026-12-22:

| Model | Input | Cache write (5 min) | Cache read | Output |
| --- | --- | --- | --- | --- |
| `claude-opus-5-5` (default) | 4.00 | 5.00 | 0.20 | 20.00 |
| `claude-sonnet-5-5` | 2.00 | 2.50 | 0.10 | 10.00 |
| `claude-haiku-5-5` (prompts up to 100k tokens) | 0.10 | 0.125 | 0.01 | 0.50 |

**Estimate per run, not yet measured.** Assume about 15 tool calls, about
300k input tokens across all requests (mostly cache reads, about 35k
cache writes) and about 8k output tokens including thinking. That gives
about $0.45 on Opus 5.5, about $0.22 on Sonnet 5.5 and about $0.02 on
Haiku 5.5. A full suite of 24 runs (3 controls plus 7 scenarios × 3) comes
to about $11 on Opus 5.5. The first runs' recorded usage replaces this
estimate.

**Limits** (in [agent/loop.py](../agent/loop.py)):
* **Cost cap:** $1.00 per run. Before each request, the loop adds that
  request's worst case to the spend so far: every prompt token at the
  cache-write price, plus `max_tokens` of output. If the total would pass
  the cap, it stops instead of sending the request, so a run cannot
  exceed $1. The CLI refuses a higher cap.
* **Tool calls:** at most 20 per run (`submit_diagnosis` is not counted),
  and at most 30 requests. The CLI refuses a higher limit.
* **Fallback answers:** if a server-side fallback model answers after a
  refusal, the run is counted at a price above every current model's.
* **Suites:** a suite stops before any run that could take its total past
  `--suite-cap`, $30 by default.
* **Account limit:** set a spend limit on the API workspace as a backstop.
  When it is reached, the API returns `EnforcedSpendLimitReached` and the
  run ends with outcome `api_error`.

## Keeping the key out

* **What gets redacted:** every run record and transcript is redacted as
  it is written. That covers the key from the environment, any
  Anthropic-style key, and the run's short-lived ServiceAccount token.
* **Scanning:** `python3 -m agent.redact scan <path>` fails on any of
  these. The CLI and the harness scan each run directory after the run.
  CI scans every tracked file.
* **Child processes:** `chaos.sh` and `kubectl` run without `ANTHROPIC_*`
  variables in their environment.
* **Tests:** a test puts a fake key into the environment, the tool output,
  the model's text and an API error message, then checks that no written
  file contains it.

## Running it

```bash
python3 -m venv agent/.venv && agent/.venv/bin/pip install -r agent/requirements.txt
kubectl apply -f agent/k8s/rbac.yaml          # once
python3 -m agent.rbac_check                   # "rbac: OK, read-only"

# Plumbing only: a scripted stand-in for the model, no key, no spend
agent/.venv/bin/python -m agent.cli diagnose --offline-smoke --out /tmp/agent-smoke

export ANTHROPIC_API_KEY=...                  # in your own shell
agent/.venv/bin/python -m agent.harness control --label c1
agent/.venv/bin/python -m agent.harness drill kill-leader --label r1
agent/.venv/bin/python -m agent.harness suite --label eval1    # 3 controls + 21 drills
agent/.venv/bin/python -m agent.score --table results/agent/*/
```

Before each run, the harness waits for a quiet cluster: all three nodes up,
a leader, and no term change or firing alert in the last 10 minutes. It
refuses to start while there are iCloud-evicted files in the repository.

Each run writes `results/agent/<stamp>-<scenario|control>-<label>/`:
* `run.json`: the agent's result, usage, cost, and an audit of every call;
* `transcript.jsonl`;
* `fault.json`;
* `alerts.json`;
* `score.json`;
* the output of the two processes.

## Limits of this evaluation

* **The fault set is small:** seven fault types and one cluster, all on
  k3d on one laptop. A good score means the agent tells these seven faults
  apart. It says little about faults outside the catalogue.
* **Same author:** the runbooks and the faults were written by the same
  person. The agent's copy leaves out measured numbers, but the cause
  catalogue was shaped by the same experiments.
* **Read-only rests on two layers:** RBAC is the safety boundary. The tool
  filters only stop the agent from reading the answer key, and they hold
  only as long as `chaos.sh` injects faults the way it does now.
* **No ground truth beyond the injected fault:** if the cluster had a
  second, unrelated problem during a run, the score would not show it.
