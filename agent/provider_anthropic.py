"""Anthropic adapter: Messages API, manual tool loop.

The request is the one the agent has always sent: adaptive thinking with
summaries, effort in output_config, automatic prompt caching, the strict
submit_diagnosis tool, no forced tool_choice (Opus 5.5 rejects it), and the
server-side refusal fallback only when asked (the evaluation does not ask).
The SDK's own retries are turned off by the caller (max_retries=0) so the
loop counts every retry for every provider the same way.
"""

from agent.model_api import Adapter, Failure, ToolUse, Turn, retry_after_header

# Refusal fallbacks: server-side, opt-in. Haiku 5.5 has none.
FALLBACK_MODELS = {"claude-opus-5-5", "claude-sonnet-5-5"}
FALLBACK_BETA = "server-side-fallback-2026-07-01"
EFFORTS = ("low", "medium", "high", "xhigh", "max")
KEY_ENV = "ANTHROPIC_API_KEY"


def usage_numbers(usage):
    g = (lambda k: getattr(usage, k, None) or 0) if not isinstance(usage, dict) \
        else (lambda k: usage.get(k) or 0)
    return {k: int(g(k)) for k in ("input_tokens", "cache_creation_input_tokens",
                                   "cache_read_input_tokens", "output_tokens")}


def block_dict(block):
    if hasattr(block, "model_dump"):
        return block.model_dump(mode="json", exclude_none=True)
    if isinstance(block, dict):
        return block
    return {k: v for k, v in vars(block).items() if not k.startswith("_")}


class AnthropicAdapter(Adapter):
    provider = "anthropic"

    def __init__(self, client, model, **kw):
        super().__init__(client, model, **kw)
        self.use_fallbacks = bool(self.fallbacks) and model in FALLBACK_MODELS
        self.messages = []

    def request_settings(self):
        return {"thinking": "adaptive (summarized)", "effort": self.effort,
                "cache": "automatic (ephemeral)", "fallbacks": self.use_fallbacks}

    def start(self, trigger_text):
        self.messages = [{"role": "user", "content": trigger_text}]

    def send(self):
        kwargs = dict(model=self.model, max_tokens=self.max_tokens, system=self.system,
                      tools=self.tools, messages=self.messages,
                      cache_control={"type": "ephemeral"},
                      thinking={"type": "adaptive", "display": "summarized"},
                      output_config={"effort": self.effort})
        if self.use_fallbacks:
            resp = self.client.beta.messages.create(betas=[FALLBACK_BETA], fallbacks="default",
                                                    **kwargs)
        else:
            resp = self.client.messages.create(**kwargs)
        u = usage_numbers(resp.usage)
        served_by = getattr(resp, "model", None) or self.model
        blocks = [block_dict(b) for b in resp.content]
        fallback = any(b.get("type") == "fallback" for b in blocks) or served_by != self.model
        uses = [ToolUse(b.get("id"), b["name"], b.get("input") or {})
                for b in blocks if b.get("type") == "tool_use"]
        if resp.stop_reason == "refusal":
            stop = "refusal"
        elif uses:
            stop = "tool_use"
        elif resp.stop_reason == "max_tokens":
            stop = "max_tokens"
        else:
            stop = "end"
        return Turn(stop=stop, stop_reason=resp.stop_reason, tool_uses=uses, usage=u,
                    served_by=served_by, content=blocks, raw=resp.content, fallback=fallback,
                    provider_usage=dict(u))

    def add_assistant(self, turn):
        self.messages.append({"role": "assistant", "content": turn.raw})

    def add_tool_results(self, results):
        self.messages.append({"role": "user", "content": [
            {"type": "tool_result", "tool_use_id": use.id, "content": text, "is_error": err}
            for use, text, err in results]})

    def add_user_text(self, text):
        self.messages.append({"role": "user", "content": text})

    def classify(self, exc):
        msg = f"{type(exc).__name__}: {str(exc)[:500]}"
        status = getattr(exc, "status_code", None)
        if status == 429:
            return Failure("rate_limit", msg, retry_after_header(getattr(exc, "response", None)))
        if status in (500, 502, 503, 504, 529):
            return Failure("overloaded", msg, retry_after_header(getattr(exc, "response", None)))
        name = type(exc).__name__
        if status is None and ("Connection" in name or "Timeout" in name):
            return Failure("overloaded", msg)
        return Failure("fatal", msg)
