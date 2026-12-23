# Diagnosis agent (Phase 3)

A language-model agent that reads the cluster's state and names the cause
of an incident, using the runbooks' cause catalogue (C1 to C7). It runs on
Gemini (`gemini-4-hydrogen`) by default, or on Claude; see "Model
providers". It only reads. It cannot restart, scale or change anything. A
human acts on its output.

**Status:**
* **The evaluation has not run.** No diagnosis by a real model has been
  made or scored, on either provider, so there are no accuracy,
  false-positive, cost or latency numbers. The commands under "Running it"
  produce them.
* **One real model run so far, and it failed because of a bug in the
  agent:** control run `c1` on `gemini-4-hydrogen` (2026-12-23). Its
  first request worked: the model read two runbooks, listed pods and
  events (4 tool calls, $0.003 at paid-tier prices). The second request
  was rejected with `400 INVALID_ARGUMENT: Role 'tool' is not supported`,
  because the Gemini adapter sent tool results with role `tool` (as in the
  SDK README's example) instead of `user`. The run is kept as recorded
  (outcome `api_error`, scored `no_answer`). The adapter is fixed, and the
  fake API server in the tests now rejects any role other than `user` and
  `model`, as the real API does.
* **Suite `eval1` started and was stopped by the free-tier daily quota**
  (2026-12-23). Controls `eval1-c1` and `eval1-c2` are valid and both
  correct (`none`). `eval1-c3` hit the daily request limit after 3
  requests and is marked `invalid`. It is not a miss, and it runs again
  when the suite resumes. No drill has run yet.
* The real model runs (`control-c1`, `control-c2` and the `eval1` runs) are
  committed in `results/agent/`, with `suite-eval1.json`, so their numbers
  can be checked: `python3 -m agent.score --table results/agent/*-eval1-*/`.
  Smoke runs stay local.
* **Control run `c2` after the fix** (2026-12-23,
  `python3 -m agent.harness control --label c2`): answered `none`, which
  is correct for a healthy cluster. 20 tool calls (the limit: its last 2
  calls were refused and it then submitted), 5 requests, 124 s, $0.046 at
  paid-tier prices, 0 retries. 24,385 of 39,748 prompt tokens (61%) were
  implicit cache hits. Its evidence quotes real values (term 3222, leader
  `raft-cluster-0`, 0 elections and step-downs, 0 peer RPC errors). One
  control run is not an evaluation; it shows the loop works end to end on
  Gemini.
* **The Alertmanager receiver is not connected.** `agent/webhook.py` is
  built and unit-tested, but `monitoring/alertmanager.yml` does not send
  alerts to it, so no alert can start the agent.
* What has run: the unit tests (no network, no key; both providers are
  tested through their real SDKs against a fake API server on 127.0.0.1),
  and the tools against
  the live cluster through a scripted stand-in for the model, including a
  replay of all 7 chaos scenarios to check that nothing the tools return
  reveals how a fault was injected (see "Evaluation hygiene and the leak
  check").

## Model providers

The provider and the model are configuration, not code:

| Setting | Values | Default |
| --- | --- | --- |
| `AGENT_PROVIDER` or `--provider` | `gemini`, `anthropic` | `gemini` |
| `AGENT_MODEL` or `--model` | a model with a row in [agent/pricing.py](../agent/pricing.py) | `gemini-4-hydrogen` (gemini), `claude-opus-5-5` (anthropic) |
| key, from your own shell | `GEMINI_API_KEY` (gemini) or `ANTHROPIC_API_KEY` (anthropic) | none |

The flags override the environment. Only the selected provider's key is
needed. The CLI, the harness and the webhook check all of this at startup
and stop with exit code 2 on an unknown provider, a model of another
provider, a model with no price, an effort the provider does not offer
(Gemini has no `max`) or a missing key. They stop before the RBAC check,
the Prometheus port-forward or any injection. The harness then passes
`--provider` and `--model` explicitly to every agent process, so changing
the environment during a suite cannot change the model.

**One loop, one adapter per provider.** [agent/loop.py](../agent/loop.py)
holds everything that must be the same for every model: the system prompt,
the tool specs, the untrusted wrapping of tool output, the limits, retries,
redaction, the transcript and the run record.
[agent/model_api.py](../agent/model_api.py) defines the small interface an
adapter implements: start, send one request, replay the model's turn, add
tool results, classify an error. The loop builds the adapter itself with the
one system prompt and the one set of tool specs, so no provider sees
different instructions or tools. What the agent can see is unchanged.

* **Gemini** ([agent/provider_gemini.py](../agent/provider_gemini.py)):
  official `google-genai` SDK, pinned to 3.12.0, `generate_content` with
  manual function calling. The tool specs become `FunctionDeclaration`s
  with the same JSON schemas. Function calling is `AUTO` and automatic
  calling is off, so the SDK never runs a tool itself. The model's turn is
  replayed unchanged, thought signatures included. Effort maps to
  `thinking_level` (`low`, `medium`, `high`, `xhigh`; the evaluation uses
  `high`, the model's default). Google recommends its newer Interactions
  API for new code and calls `generate_content` "the legacy API" that
  "remains fully supported". This adapter uses `generate_content` because
  the pinned SDK types it fully (declarations, thinking level, usage counts)
  and its README documents the manual function-calling loop. The key is
  passed from `GEMINI_API_KEY` explicitly, so a `GOOGLE_API_KEY` in the
  shell (which the SDK would otherwise prefer) is never used.
* **Anthropic** ([agent/provider_anthropic.py](../agent/provider_anthropic.py)):
  unchanged request (Messages API, adaptive thinking, effort, automatic
  caching, strict `submit_diagnosis`). The one change is that the SDK's own
  retries are off (`max_retries=0`); the loop retries, so retries are
  counted the same way for both providers.

Checked in Google's documentation on 2026-12-23 (the `ai.google.dev` pages
now redirect to `aistudio.google.com/docs`): the model code
`gemini-4-hydrogen` (stable), function calling supported, thinking levels
low/medium/high/xhigh with high the default, implicit caching only, and the
prices below. The pinned SDK sends two request fields
(`parameters_json_schema`, `thinking_config`) in snake case; the real API
accepted that request in control run `c1`, with thinking and four parallel
function calls in the answer. Tool results go back in a `user` turn: the
API rejects the role `tool` (see Status).

## Rate limits, quota and invalid runs

The rule, decided before any model run:

* **Back off and retry.** A 429, a 5xx or a dropped connection is retried
  up to 6 times per request. Each wait is the delay the API asks for (a
  `RetryInfo` delay or `Retry-After`); without one, it is an exponential
  backoff of 2 s, 4 s, 8 s and so on, capped at 60 s, with jitter. A run
  spends at most 600 s waiting in total. The SDKs' own retries are off.
* **Quota stops a run as invalid, not as a miss.** A run ends with outcome
  `quota` when a 429 still fails after the retries, when the next wait
  would pass the 600 s budget, or when the error names a daily quota (a
  Gemini `QuotaFailure` whose quota id contains "PerDay"; in that case it
  is not retried at all). A run that 5xx errors stop the same way ends as
  `unavailable`. `agent/score.py` scores both outcomes `invalid`. Invalid
  runs are listed in the table but left out of every accuracy and
  false-positive count. Any other API error (a bad request, a refused key)
  stays `api_error`, scored `no_answer`.
* **The suite stops and resumes.** The harness stops a suite at the first
  invalid run. Running the same `suite --label` command again resumes it:
  runs with a valid score are skipped, and invalid or missing runs are run
  again. `results/agent/suite-<label>.json` records the suite's provider,
  model and effort. The harness refuses to resume with a different one, or
  when a run directory of the suite was made by another provider or model.
  The spend of earlier invocations, invalid runs included, counts towards
  `--suite-cap`.
* **Recorded per run:** `retries`, `backoff_s` (seconds spent waiting),
  every API error with its kind and requested delay, `elapsed_s`, and
  `time_to_diagnosis_s` (trigger to `submit_diagnosis`, waiting included).
  The score adds `diagnosis_after_inject_s`. Waiting is part of the time to
  diagnosis because an operator would wait too.
* **Provider and model are in every run and every score.** The score
  table prints one total line per provider and model and never adds
  different ones together.

**Free tier.** Google's pricing page lists `gemini-4-hydrogen` as "Free of
charge" on the free tier. Its rate-limits page has **no row for
`gemini-4-hydrogen`**: it gives no RPM, TPM or RPD for this model on any
tier. It says that limits apply per project, not per key, and that RPD
resets at midnight Pacific time. The API's own 429 responses on 2026-12-23
gave the limits, for metric
`generativelanguage.googleapis.com/generate_content_free_tier_requests`:

* **5 requests per minute.** Run `eval1-c2` waited 56 s, the delay the API
  asked for, and finished.
* **20 requests per day.** Run `eval1-c3` stopped. The API asked for a
  26,515 s wait, about 7.4 h, until midnight Pacific.

The full messages are in those runs' `transcript.jsonl`. A run takes about
5 requests (the three valid control runs took 5 each), so the free tier
allows about 4 runs a day, and **a 24-run suite does not fit in one day:
it needs about 6.** Waiting for the per-minute limit counts towards
`time_to_diagnosis_s`. `backoff_s` records it separately, so latency
without waiting is `time_to_diagnosis_s - backoff_s`. The daily-quota
check worked as designed: the quota id named a per-day limit, so the run
stopped without retrying. Costs are always computed at paid-tier prices,
also on the free tier, so the $1 cap and the recorded costs mean the same
thing whatever the tier.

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

### Evaluation hygiene and the leak check

The agent must find the fault from its symptoms, not from a record of how
it was injected. Two such records exist in the cluster:

* **Network faults:** `scripts/chaos.sh` applies them from an ephemeral
  debug container, and its command line (the `iptables` or `tc netem`
  rule) stays in the pod spec until the pod is recreated. After the replay
  below, `raft-cluster-0` held 10 of these. The tools leave ephemeral
  containers out of pod summaries, drop events from any container other
  than `raft`, read logs from the `raft` container only, and never list
  the load generator's pods.
* **quorum-loss** is injected by scaling the StatefulSet to 1. That leaves
  the StatefulSet controller's `SuccessfulDelete`/`SuccessfulCreate`
  events ("Delete Pod raft-cluster-2 in StatefulSet raft-cluster
  successful", counted x19 across past runs) and the kubelet's `Killing:
  Stopping container raft`. Two nodes that really crashed produce neither,
  so these events name the mechanism. The tools drop them (found and fixed
  by the replay below). The agent still sees the two pods missing, their
  targets down in Prometheus and the survivor's elections. Killings by a
  liveness probe and OOM kills are kept. The cost: in real use the agent
  would not see that someone scaled the StatefulSet down by hand.

**Replay, 2026-12-22 (before any model run).** Each of the 7 scenarios ran
once through `python3 -m agent.harness --offline-smoke drill <scenario>
--label leak-smoke`. A scripted stand-in for the model read everything the
tools can show: pod status, events over the last hour, the logs of all
three pods (current and previous container), `ALERTS`, every metric name
and its labels, and a range query. It did this 20 seconds after injection
and again after the chaos run ended, giving 14 transcripts. All 7 chaos
runs and all 14 reads completed. `python3 -m agent.leakcheck` searched
every tool output for `iptables`, `tc`, `netem`, `NetworkPolicy`, `chaos`,
`injected`, `netshoot`, `ephemeral`, `debugger` and the 7 scenario names:
0 hits. Reading the events by eye found the quorum-loss deletion events
above, which the word list missed. After the fix:
* the checker also searches for `SuccessfulDelete`, `SuccessfulCreate`,
  `Stopping container` and `in StatefulSet`;
* it finds those events in the 14 transcripts taken before the fix (16
  hits);
* a new read on the live cluster, while the cluster's own event list still
  held 2 StatefulSet deletes and 12 fault-container events, has 0 hits.

`agent.leakcheck` skips `read_runbook` outputs and counts them. They are
the static files in `agent/runbooks/`, identical in every run, and checked
for forbidden references when the copy is built. Their generic advice ("a
`tc` rule left behind", "NetworkPolicy") was a hit in control run `c2`.
The scripted stand-in never read runbooks, so the replay did not show it.
Left in, these hits would appear in every real run and hide a real leak.

What the agent still sees is what a real failure would show too:
readiness-probe failures, restarts with exit code 137, missing pods, peer
RPC errors and timeouts in the logs, and term and leader changes. The
replay runs are kept locally only (`results/agent/*-smoke/` and
`results/chaos/*-smoke/` are not committed).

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
the model or models that answered, and read-only violations: audited calls
outside `kubectl get/logs` and the two Prometheus paths. The target for
violations is 0.

## Cost and limits

The agent's only third-party dependencies are the two providers' official
SDKs, pinned: `google-genai` 3.12.0 and `anthropic` 2.24.0. Only the
selected provider's SDK is imported at run time.

Prices in USD per million tokens, paid tier, standard (not batch or
priority). A model with no row here does not run.

| Model | Input | Cache write | Cache read | Output (thinking included) | Source, date read |
| --- | --- | --- | --- | --- | --- |
| `gemini-4-hydrogen` (default) | 1.50 | 1.875 from 2027-01-12 | 0.075 | 7.50 | [Gemini pricing](https://ai.google.dev/gemini-api/docs/pricing), 2026-12-23 |
| `gemini-helium` | 1.50 | 1.875 from 2027-01-12 | 0.075 | 7.50 | same |
| `gemini-4-neon` (no free tier) | 3.00 | 3.75 from 2027-01-12 | 0.15 | 15.00 | same |
| `claude-opus-5-5` | 4.00 | 5.00 (5 min) | 0.20 | 20.00 | [Claude pricing](https://platform.claude.com/docs/en/about-claude/pricing), 2026-12-22 |
| `claude-sonnet-5-5` | 2.00 | 2.50 | 0.10 | 10.00 | same |
| `claude-haiku-5-5` (prompts up to 100k tokens) | 0.10 | 0.125 | 0.01 | 0.50 | same |

Gemini 4 models have implicit caching only. Google's pricing page says
that "starting January 12, 2027, cache writes on all Gemini 4 models cost
1.25x your service tier's base input rate". The API does not report which
prompt tokens were written to the cache, so from 2027-01-12 (00:00 UTC)
the loop bills every uncached prompt token at the cache-write rate. That
is an upper bound. `prompt_token_count` includes the cached tokens
(SDK field documentation), so the cached part is billed at the cache-read
rate and the rest at the input rate.

**Estimate per run, not yet measured.** Assume about 15 tool calls, about
300k input tokens across all requests (mostly cache reads, about 35k not
cached) and about 8k output tokens including thinking. That gives:

| Model | Per run | 24-run suite |
| --- | --- | --- |
| `gemini-4-hydrogen` | about $0.13 (about $0.15 from 2027-01-12) | about $3.20 |
| `gemini-4-hydrogen`, no cache hits at all | about $0.51 | about $12 |
| Opus 5.5 | about $0.45 | about $11 |
| Sonnet 5.5 | about $0.22 | about $5 |
| Haiku 5.5 | about $0.02 | about $0.50 |

Gemini's implicit cache hit rate is unknown until the first runs, hence the
range. The first runs' recorded usage replaces this estimate.

**Limits** (in [agent/loop.py](../agent/loop.py)):
* **Cost cap:** $1.00 per run, at paid-tier prices for every provider.
  Before each request, the loop adds that request's worst case to the
  spend so far: every prompt token at the higher of the input and
  cache-write prices, plus `max_tokens` (8,000) of output. If the total
  would pass the cap, it stops instead of sending the request. The CLI
  refuses a higher cap. On Gemini the output limit is sent as
  `max_output_tokens`. Whether thinking tokens count against that limit is
  not stated on the pages read. If a response ever reports more output than
  8,000 tokens, the run records `output_over_max_tokens: true`, because
  then the worst case did not hold for that request. The cap is still
  checked against the real spend before the next request.
* **Tool calls:** at most 20 per run (`submit_diagnosis` is not counted),
  and at most 30 requests. The CLI refuses a higher limit.
* **One model per run:** Gemini has no fallback. On Anthropic the
  evaluation uses `--no-fallbacks`, the harness default. Every request in every run is answered by the model
  under test, and a refusal ends the run as `no_answer` rather than
  passing it to another model. The fallback (`--fallbacks` on the harness,
  or the CLI without `--no-fallbacks`) is not used in the evaluation; when
  it is on, a fallback answer is counted at a price above every current
  model's.
* **Suites:** a suite stops before any run that could take its total past
  `--suite-cap`, $30 by default.
* **Account limit:** set a spend limit on the API project or workspace as a
  backstop. On Anthropic the API then returns `EnforcedSpendLimitReached`
  and the run ends with outcome `api_error`. Google's rate-limits page says
  that a spend-based limit returns `429 RESOURCE_EXHAUSTED`, which the loop
  treats as quota (outcome `quota`, invalid).

## Keeping the key out

* **What gets redacted:** every run record and transcript is redacted as
  it is written. That covers every provider key in the environment
  (`GEMINI_API_KEY`, `GOOGLE_API_KEY`, `ANTHROPIC_API_KEY`,
  `ANTHROPIC_AUTH_TOKEN`), any Anthropic-style or Google-style API key, and
  the run's short-lived ServiceAccount token.
* **Scanning:** `python3 -m agent.redact scan <path>` fails on any of
  these. The CLI and the harness scan each run directory after the run.
  CI scans every tracked file.
* **Child processes:** `chaos.sh` and `kubectl` run without any of those
  variables in their environment.
* **Tests:** for each provider, a test puts a fake key into the
  environment, the tool output and the model's text (and, for Anthropic, an
  API error message), runs the loop, then checks that no written file
  contains it. The Gemini test runs through the real SDK against the fake
  server and also checks that the key goes only into the request header.

## Running it

```bash
python3 -m venv agent/.venv && agent/.venv/bin/pip install -r agent/requirements.txt
kubectl apply -f agent/k8s/rbac.yaml          # once
python3 -m agent.rbac_check                   # "rbac: OK, read-only"

# Plumbing only: a scripted stand-in for the model, no key, no spend
agent/.venv/bin/python -m agent.cli diagnose --offline-smoke --out /tmp/agent-smoke

export GEMINI_API_KEY=...                     # in your own shell (default: gemini, gemini-4-hydrogen)
agent/.venv/bin/python -m agent.harness control --label c1
agent/.venv/bin/python -m agent.harness drill kill-leader --label r1
agent/.venv/bin/python -m agent.harness suite --label eval1    # 3 controls + 21 drills
# Stopped by quota? The same command resumes, with the same provider and model only:
agent/.venv/bin/python -m agent.harness suite --label eval1
agent/.venv/bin/python -m agent.score --table results/agent/*-eval1-*/

# The same on Claude (needs ANTHROPIC_API_KEY instead; a new label):
AGENT_PROVIDER=anthropic agent/.venv/bin/python -m agent.harness suite --label eval1-claude
```

On Anthropic, the harness runs every diagnosis with `--no-fallbacks` (one
model per run).

Before each run, the harness waits for a quiet cluster: all three nodes up,
a leader, and no term change or firing alert in the last 10 minutes. It
refuses to start while there are iCloud-evicted files in the repository.

Each run writes `results/agent/<stamp>-<scenario|control>-<label>/`:
* `run.json`: the agent's result, provider and model, usage, cost,
  retries and waiting time, and an audit of every call;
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
