"""The one interface between the shared loop and a model provider.

The loop (agent/loop.py) owns everything that must be the same for every
provider: the system prompt, the tools and what they return, the untrusted
wrapping, the limits (tool calls, turns, cost cap), retries and backoff,
redaction, the transcript and the result record. An adapter only translates:
it holds the conversation in its provider's own format, sends one request,
and returns a Turn.

An adapter is built with the shared system prompt and tool specs and must
not add to or change them. Its methods:

  start(trigger_text)        begin the conversation with the trigger
  send() -> Turn             one request; raises on API errors
  add_assistant(turn)        replay the model's turn unchanged (thinking,
                             signatures) as the next request requires
  add_tool_results(results)  [(ToolUse, wrapped_text, is_error)]
  add_user_text(text)        a plain user message (the one nudge)
  classify(exc) -> Failure   what an exception from send() means
"""

from dataclasses import dataclass, field


@dataclass
class ToolUse:
    id: object  # provider's call id; may be None (Gemini without call ids)
    name: str
    args: dict


@dataclass
class Turn:
    stop: str            # tool_use | end | refusal | max_tokens | malformed
    stop_reason: str     # the provider's own value, for the record
    tool_uses: list      # [ToolUse]
    usage: dict          # normalized counts, see agent/pricing.py
    served_by: str       # model that answered, as the API reports it
    content: list        # JSON-able blocks for the transcript
    raw: object = None   # provider content, replayed unchanged by add_assistant
    fallback: bool = False
    provider_usage: dict = field(default_factory=dict)  # raw usage, for the record


@dataclass
class Failure:
    # rate_limit: 429, retry after backoff; quota_exhausted: a daily or
    # project quota that backoff within the run cannot clear; overloaded:
    # 5xx or a dropped connection, retry; fatal: anything else, stop.
    kind: str
    message: str
    retry_after: object = None  # seconds, if the API said


RETRYABLE = {"rate_limit", "overloaded"}


class Adapter:
    provider = ""

    def __init__(self, client, model, *, system, tools, effort, max_tokens, fallbacks=False):
        self.client = client
        self.model = model
        self.system = system
        self.tools = tools
        self.effort = effort
        self.max_tokens = max_tokens
        self.fallbacks = fallbacks

    def start(self, trigger_text):
        raise NotImplementedError

    def send(self):
        raise NotImplementedError

    def add_assistant(self, turn):
        raise NotImplementedError

    def add_tool_results(self, results):
        raise NotImplementedError

    def add_user_text(self, text):
        raise NotImplementedError

    def classify(self, exc):
        return Failure("fatal", f"{type(exc).__name__}: {str(exc)[:500]}")

    def request_settings(self):
        """What the run record says about how requests were made."""
        return {}


def retry_after_header(response):
    """Seconds from a Retry-After header, or None."""
    headers = getattr(response, "headers", None) or {}
    try:
        v = headers.get("retry-after")
        return float(v) if v is not None else None
    except (TypeError, ValueError):
        return None
