"""Build the agent's clean copy of the runbooks: docs/runbooks -> agent/runbooks.

The agent may read the runbooks and nothing else from the repository. The
runbooks quote numbers from the chaos experiments and point at
docs/results.md, the README and other files; those numbers are the answer
key the agent is scored against, so the copy leaves them out. Each edit
below is explicit. If a runbook changes so that an edit no longer applies,
or a forbidden reference survives, the build fails and the copy has to be
reviewed again.

    python3 -m agent.build_runbooks           # rewrite agent/runbooks/
    python3 -m agent.build_runbooks --check   # exit 1 if the copy is stale
"""

import os
import re
import sys

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
SRC = os.path.join(ROOT, "docs", "runbooks")
OUT = os.path.join(ROOT, "agent", "runbooks")

# docs/runbooks/README.md is copied as index.md, so that the agent's copy
# names no README.
FILES = {
    "README.md": "index.md",
    "causes.md": "causes.md",
    "raft-leader-availability.md": "raft-leader-availability.md",
    "raft-node-down.md": "raft-node-down.md",
    "raft-write-availability.md": "raft-write-availability.md",
    "raft-write-latency.md": "raft-write-latency.md",
}

# Text the copy must not contain: paths outside the runbooks, and the words
# that mark a number as coming from the experiments.
FORBIDDEN = re.compile(
    r"docs/|results|README|meta\.json|scripts/|chaos|Phase \d|\bFix [A-E]\b"
    r"|\b[0-9a-f]{7,40}\b|known-limitations|slo\.md|\bprobes?\b|\bin all \d+\b"
    r"|measured so far|final .{0,20}set",
    re.IGNORECASE,
)


def phrase(text):
    """A regex for `text` where any run of whitespace matches any whitespace."""
    return r"\s+".join(re.escape(w) for w in text.split())


# (file, pattern, replacement). Patterns are phrases unless marked "re:".
EDITS = [
    ("README.md", phrase("the incident agent (Phase 3) reads these runbooks"),
     "the incident agent reads these runbooks"),
    ("README.md", phrase("so that runbooks, the agent's output and the results in "
                         "`docs/results.md` refer to the same thing."),
     "so that runbooks and the\nagent's output refer to the same thing."),

    ("causes.md", phrase("Stable IDs used by the runbooks, the incident agent and "
                         "`docs/results.md`."),
     "Stable IDs used by the runbooks and the incident agent."),
    ("causes.md", phrase("has raised its term by about 60 over a 30s partition and"),
     "has raised its term (about two a second while cut off) and"),
    ("causes.md", phrase("writes commit with the fast one: in the final chaos set, 200ms "
                         "of delay on a follower left write p99 at 13ms. If the slow node "
                         "is the leader, every write waits for it: 200ms of delay on the "
                         "leader gave write p99 600ms, no elections and no failed writes."),
     "writes commit with the fast one and\nwrite latency barely changes. If the slow "
     "node is the leader, every write\nwaits for it: write latency rises by at least "
     "the added delay, with no\nelections and no failed writes."),
    ("causes.md", phrase("keeps its leadership (`docs/known-limitations.md`)."),
     "keeps its leadership."),
    ("causes.md", r"\s+" + phrase("200ms of delay did not trigger it in any run."), ""),
    ("causes.md", phrase("occasional ones took 0.5-2.5s in the Phase 1 load probes (see "
                         "`docs/slo.md`). None of the 90 Phase 2 chaos runs had an fsync "
                         "over 250ms (`docs/results.md`), so how often this happens is "
                         "not known."),
     "occasional ones can take seconds, and how often this happens is not\nknown."),
    ("causes.md", phrase("Since Fix E (check-quorum, 7b997d7) it steps down"),
     "With check-quorum it steps down"),
    ("causes.md", phrase("In the final chaos set it stepped down 1.07 to 1.41s after a "
                         "partition and about 1.56s after the other two nodes were stopped "
                         "(`docs/results.md`).") + r"\s+", ""),
    ("causes.md", r"re:\(Before Fix A, .*?deadline\.\)\n\n", ""),
    ("causes.md", phrase("well above the rates measured so far. The saturation rate has "
                         "not been measured. The only load points are the Phase 1 probes "
                         "at 50, 100 and 200 writes/s (`docs/slo.md`) and the 50 writes/s "
                         "of the chaos runs."),
     "well above its\n  usual level. The saturation rate has not been measured."),

    ("raft-leader-availability.md",
     phrase("; a new leader appeared 0.49 to 0.97s after the kill in all 12 kill-leader "
            "chaos runs."),
     "; expect a short leaderless period\n     while the other two elect a new leader."),

    ("raft-write-availability.md",
     phrase("Well above the 50-200 writes/s measured so far (the saturation rate has not "
            "been measured)"),
     "Well above its usual level (the saturation rate has not been\n   measured)"),
    ("raft-write-latency.md",
     phrase("Well above the 50-200 writes/s measured so far (the saturation rate has not "
            "been measured)"),
     "Well above its usual level (the saturation rate has not been\n   measured)"),
]

HEADER = ("<!-- Agent copy, generated by agent/build_runbooks.py from the runbooks. "
          "Do not edit. -->\n\n")


def build():
    """Returns {output name: text}. Raises if an edit misses or a reference survives."""
    out = {}
    for src, dst in FILES.items():
        with open(os.path.join(SRC, src)) as f:
            text = f.read()
        for name, pattern, repl in EDITS:
            if name != src:
                continue
            if pattern.startswith("re:"):
                rx = re.compile(pattern[3:], re.DOTALL)
            else:
                rx = re.compile(pattern)
            text, n = rx.subn(repl.replace("\\", "\\\\"), text)
            if n != 1:
                raise ValueError(f"{src}: edit applied {n} times, expected once: {pattern[:60]}")
        for m in FORBIDDEN.finditer(text):
            line = text.count("\n", 0, m.start()) + 1
            raise ValueError(f"{src}:{line}: forbidden reference {m.group(0)!r} in the agent copy")
        out[dst] = HEADER + text
    return out


def main(argv):
    built = build()
    if "--check" in argv:
        stale = []
        for name, text in built.items():
            path = os.path.join(OUT, name)
            if not os.path.exists(path) or open(path).read() != text:
                stale.append(name)
        extra = set(os.listdir(OUT)) - set(built) if os.path.isdir(OUT) else set()
        if stale or extra:
            print("agent/runbooks is stale:", ", ".join(sorted(stale + list(extra))))
            print("run: python3 -m agent.build_runbooks")
            return 1
        print("agent/runbooks is up to date")
        return 0
    os.makedirs(OUT, exist_ok=True)
    for name, text in built.items():
        with open(os.path.join(OUT, name), "w") as f:
            f.write(text)
    print(f"wrote {len(built)} files to agent/runbooks/")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
