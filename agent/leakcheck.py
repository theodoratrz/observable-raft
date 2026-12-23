"""Search agent transcripts for anything that reveals how a fault was injected.

    python3 -m agent.leakcheck results/agent/*-smoke/

Reads every transcript.jsonl under the given paths and searches the tool
outputs (what the model would see) for the fault-injection mechanism and
the scenario names. Prints each hit with its tool, input and context; exit
status 1 if there is any.

read_runbook outputs are skipped (and counted): they are the static files
in agent/runbooks/, identical in every run and independent of the fault,
already checked for forbidden references by agent/build_runbooks.py. Their
generic advice ("a `tc` rule left behind", "NetworkPolicy") would
otherwise be a hit in every run that reads causes.md and hide real leaks.
"""

import json
import os
import re
import sys

PATTERNS = re.compile(
    r"iptables|\btc\b|netem|NetworkPolic|chaos|injected|netshoot|ephemeral|debugger"
    r"|kill-follower|kill-leader|partition-follower|partition-leader|slow-follower"
    r"|slow-leader|quorum-loss"
    # Signatures of a deliberate deletion (quorum-loss is a scale-down):
    r"|SuccessfulDelete|SuccessfulCreate|Stopping container|in StatefulSet",
    re.IGNORECASE,
)


def transcripts(paths):
    for p in paths:
        for root, _, names in os.walk(p):
            for n in names:
                if n == "transcript.jsonl":
                    yield os.path.join(root, n)


STATIC_TOOLS = {"read_runbook"}


def check(path, skipped=None):
    hits = []
    with open(path) as f:
        for line in f:
            rec = json.loads(line)
            if rec.get("kind") != "tool":
                continue
            if rec.get("name") in STATIC_TOOLS:
                if skipped is not None:
                    skipped.append(rec.get("name"))
                continue
            text = rec.get("output") or ""
            for m in PATTERNS.finditer(text):
                a, b = max(0, m.start() - 80), m.end() + 80
                hits.append({"tool": rec.get("name"), "input": rec.get("input"),
                             "match": m.group(0), "context": text[a:b].replace("\n", " | ")})
    return hits


def main(argv):
    files = sorted(transcripts(argv))
    total, skipped = 0, []
    for f in files:
        hits = check(f, skipped)
        total += len(hits)
        print(f"{f}: {len(hits)} hit(s)")
        for h in hits:
            print(f"  [{h['match']}] {h['tool']} {json.dumps(h['input'])}: ...{h['context']}...")
    print(f"{len(files)} transcripts, {total} hit(s); {len(skipped)} runbook read(s) "
          "skipped (static text)")
    return 1 if total else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
