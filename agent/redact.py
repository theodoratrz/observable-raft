"""Keep credentials out of everything the agent writes.

Everything the agent writes (run records, transcripts) goes through
Redactor.redact. scan() checks files afterwards for every provider key in
the environment (ANTHROPIC_API_KEY, ANTHROPIC_AUTH_TOKEN, GEMINI_API_KEY,
GOOGLE_API_KEY), any Anthropic-style or Google-style API key and Kubernetes
service-account tokens; the harness runs it after every run and fails the
run on a hit.

    python3 -m agent.redact scan results/agent     # exit 1 on any hit
"""

import os
import re
import sys

from agent.providers import SECRET_ENV

PATTERNS = {
    "anthropic_key": re.compile(r"sk-ant-[A-Za-z0-9_\-]{8,}"),
    # Google API keys (Gemini keys from AI Studio): "AIza" + 35 characters.
    "google_api_key": re.compile(r"AIza[0-9A-Za-z_\-]{35}"),
    # Service-account tokens are JWTs: three base64url parts, header first.
    "jwt": re.compile(r"eyJ[A-Za-z0-9_\-]{8,}\.[A-Za-z0-9_\-]{8,}\.[A-Za-z0-9_\-]{8,}"),
}
MASK = "[REDACTED]"


def env_secrets():
    return [v for k, v in os.environ.items()
            if k in SECRET_ENV and v]


class Redactor:
    def __init__(self, secrets=()):
        self.secrets = [s for s in [*env_secrets(), *secrets] if s and len(s) >= 8]

    def add(self, secret):
        if secret and len(secret) >= 8:
            self.secrets.append(secret)

    def redact(self, obj):
        if isinstance(obj, str):
            for s in self.secrets:
                obj = obj.replace(s, MASK)
            for rx in PATTERNS.values():
                obj = rx.sub(MASK, obj)
            return obj
        if isinstance(obj, dict):
            return {self.redact(k): self.redact(v) for k, v in obj.items()}
        if isinstance(obj, (list, tuple)):
            return [self.redact(v) for v in obj]
        return obj


def scan(paths, secrets=()):
    """Returns [(file, kind)] for every file under `paths` that holds a secret."""
    secrets = [s for s in [*env_secrets(), *secrets] if s and len(s) >= 8]
    hits = []
    files = []
    for p in paths:
        if os.path.isdir(p):
            for root, _, names in os.walk(p):
                files += [os.path.join(root, n) for n in names]
        elif os.path.exists(p):
            files.append(p)
    for f in sorted(files):
        try:
            with open(f, encoding="utf-8", errors="replace") as fh:
                text = fh.read()
        except OSError:
            continue
        if any(s in text for s in secrets):
            hits.append((f, "environment_secret"))
        for kind, rx in PATTERNS.items():
            if rx.search(text):
                hits.append((f, kind))
    return hits


def main(argv):
    if len(argv) < 2 or argv[0] != "scan":
        print("usage: python3 -m agent.redact scan PATH...", file=sys.stderr)
        return 2
    hits = scan(argv[1:])
    for f, kind in hits:
        print(f"SECRET FOUND: {kind} in {f}")
    print("secret scan: clean" if not hits else f"secret scan: {len(hits)} hit(s)")
    return 1 if hits else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
