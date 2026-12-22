"""Search agent transcripts for anything that reveals how a fault was injected.

    python3 -m agent.leakcheck results/agent/*-smoke/

Reads every transcript.jsonl under the given paths and searches the tool
outputs (what the model would see) for the fault-injection mechanism and
the scenario names. Prints each hit with its tool, input and context; exit
status 1 if there is any.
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


def check(path):
    hits = []
    with open(path) as f:
        for line in f:
            rec = json.loads(line)
            if rec.get("kind") != "tool":
                continue
            text = rec.get("output") or ""
            for m in PATTERNS.finditer(text):
                a, b = max(0, m.start() - 80), m.end() + 80
                hits.append({"tool": rec.get("name"), "input": rec.get("input"),
                             "match": m.group(0), "context": text[a:b].replace("\n", " | ")})
    return hits


def main(argv):
    files = sorted(transcripts(argv))
    total = 0
    for f in files:
        hits = check(f)
        total += len(hits)
        print(f"{f}: {len(hits)} hit(s)")
        for h in hits:
            print(f"  [{h['match']}] {h['tool']} {json.dumps(h['input'])}: ...{h['context']}...")
    print(f"{len(files)} transcripts, {total} hit(s)")
    return 1 if total else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
