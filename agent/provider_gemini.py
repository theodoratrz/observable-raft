"""Gemini adapter: google-genai SDK (pinned), generate_content, manual function calling.

Format, from the google-genai 3.12.0 README and its types (checked
2026-12-23):
* tools: types.FunctionDeclaration(name, description,
  parameters_json_schema=<the same JSON schema the Anthropic path sends>)
  inside one types.Tool; automatic function calling disabled so the SDK
  never runs anything itself; function_calling_config mode AUTO (the
  model may answer without a tool; the loop nudges once, as for Anthropic).
* calls come back as Part.function_call (id, name, args); results go back
  as Part.from_function_response(name, response, id) in a Content with
  role "user". (The SDK README's example uses role "tool"; the API answers
  that with 400 "Role 'tool' is not supported. Please use a valid role:
  user, model." First seen in control run c1, 2026-12-23.)
* the model's Content is appended to the history unchanged, so thought
  signatures are returned exactly as received.
* thinking: ThinkingConfig(thinking_level=...). gemini-4-hydrogen takes
  low, medium, high (its default) and xhigh; the run's effort maps onto it.
* usage: prompt_token_count includes cached tokens (SDK field doc);
  output is candidates + thoughts (thinking is billed as output).

The Interactions API is Google's recommended interface for new code;
generate_content is documented as "the legacy API" that "remains fully
supported". It is used here because the pinned SDK types it fully
(function declarations, thinking level, usage counts) and its manual
function-calling loop is documented in the SDK README, which keeps this
adapter a plain translation of the Anthropic one.

The SDK does not retry unless asked (HttpOptions.retry_options unset); the
loop does the retries. The key is passed explicitly from GEMINI_API_KEY so a
GOOGLE_API_KEY in the shell (which the SDK would otherwise prefer) is
never used.
"""

from agent.model_api import Adapter, Failure, ToolUse, Turn, retry_after_header

KEY_ENV = "GEMINI_API_KEY"
EFFORTS = ("low", "medium", "high", "xhigh")
REFUSAL_FINISH = {"SAFETY", "PROHIBITED_CONTENT", "BLOCKLIST", "SPII", "RECITATION",
                  "IMAGE_SAFETY", "MODEL_ARMOR"}
REQUEST_TIMEOUT_MS = 300_000


def make_client(api_key, base_url=None):
    from google import genai
    from google.genai import types
    opts = {"timeout": REQUEST_TIMEOUT_MS}
    if base_url:
        opts["base_url"] = base_url
    return genai.Client(api_key=api_key, vertexai=False, http_options=types.HttpOptions(**opts))


def _name(v):
    return getattr(v, "name", None) or (str(v) if v is not None else None)


def part_block(p):
    """A transcript record of one Part (signatures shown by size only)."""
    if p.function_call is not None:
        fc = p.function_call
        b = {"type": "function_call", "id": fc.id, "name": fc.name, "args": dict(fc.args or {})}
    elif p.text is not None:
        b = {"type": "thinking" if p.thought else "text", "text": p.text}
    else:
        b = {"type": "other"}
    if p.thought_signature:
        b["signature"] = f"<{len(p.thought_signature)} bytes>"
    return b


def _walk(obj):
    if isinstance(obj, dict):
        yield obj
        for v in obj.values():
            yield from _walk(v)
    elif isinstance(obj, list):
        for v in obj:
            yield from _walk(v)


def _seconds(s):
    try:
        return float(str(s).rstrip("s"))
    except ValueError:
        return None


def quota_details(details):
    """(daily: bool, retry_after: seconds or None) from a google.rpc error body."""
    daily, retry = False, None
    for d in _walk(details):
        if "retryDelay" in d:
            retry = _seconds(d["retryDelay"])
        for k in ("quotaId", "quotaMetric"):
            v = str(d.get(k, "")).lower()
            if "perday" in v or "per_day" in v or "requests_per_day" in v:
                daily = True
    return daily, retry


class GeminiAdapter(Adapter):
    provider = "gemini"

    def __init__(self, client, model, **kw):
        super().__init__(client, model, **kw)
        from google.genai import types
        self.types = types
        decls = [types.FunctionDeclaration(name=t["name"], description=t["description"],
                                           parameters_json_schema=t["input_schema"])
                 for t in self.tools]
        self.config = types.GenerateContentConfig(
            system_instruction=self.system,
            tools=[types.Tool(function_declarations=decls)],
            tool_config=types.ToolConfig(
                function_calling_config=types.FunctionCallingConfig(mode="AUTO")),
            automatic_function_calling=types.AutomaticFunctionCallingConfig(disable=True),
            thinking_config=types.ThinkingConfig(thinking_level=self.effort.upper(),
                                                 include_thoughts=True),
            max_output_tokens=self.max_tokens,
        )
        self.contents = []

    def request_settings(self):
        return {"api": "generate_content", "thinking_level": self.effort,
                "function_calling": "AUTO, automatic calling disabled",
                "cache": "implicit (the only kind Gemini 4 offers)", "fallbacks": False}

    def start(self, trigger_text):
        t = self.types
        self.contents = [t.Content(role="user", parts=[t.Part(text=trigger_text)])]

    def send(self):
        resp = self.client.models.generate_content(model=self.model, contents=self.contents,
                                                   config=self.config)
        um = resp.usage_metadata
        raw_usage = {k: int(getattr(um, k, None) or 0) for k in (
            "prompt_token_count", "cached_content_token_count", "candidates_token_count",
            "thoughts_token_count", "tool_use_prompt_token_count")} if um else {}
        prompt = raw_usage.get("prompt_token_count", 0)
        cached = min(raw_usage.get("cached_content_token_count", 0), prompt)
        u = {"input_tokens": prompt - cached + raw_usage.get("tool_use_prompt_token_count", 0),
             "cache_creation_input_tokens": 0,
             "cache_read_input_tokens": cached,
             "output_tokens": raw_usage.get("candidates_token_count", 0)
             + raw_usage.get("thoughts_token_count", 0)}
        served_by = getattr(resp, "model_version", None) or self.model

        if not resp.candidates:
            block = _name(getattr(resp.prompt_feedback, "block_reason", None)) \
                if resp.prompt_feedback else None
            return Turn(stop="refusal" if block else "end",
                        stop_reason=f"no candidates; block_reason={block}", tool_uses=[],
                        usage=u, served_by=served_by, content=[], raw=None,
                        provider_usage=raw_usage)
        cand = resp.candidates[0]
        content = cand.content
        parts = (content.parts or []) if content is not None else []
        finish = _name(cand.finish_reason) or ""
        uses = [ToolUse(p.function_call.id, p.function_call.name, dict(p.function_call.args or {}))
                for p in parts if p.function_call is not None]
        if finish in REFUSAL_FINISH:
            stop = "refusal"
        elif uses:
            stop = "tool_use"
        elif finish == "MAX_TOKENS":
            stop = "max_tokens"
        elif finish == "MALFORMED_FUNCTION_CALL":
            stop = "malformed"
        else:
            stop = "end"
        return Turn(stop=stop, stop_reason=finish, tool_uses=uses, usage=u, served_by=served_by,
                    content=[part_block(p) for p in parts], raw=content,
                    provider_usage=raw_usage)

    def add_assistant(self, turn):
        if turn.raw is not None and (turn.raw.parts or []):
            self.contents.append(turn.raw)

    def add_tool_results(self, results):
        t = self.types
        parts = [t.Part.from_function_response(
            name=use.name, id=use.id,
            response={"error": text} if err else {"output": text})
            for use, text, err in results]
        self.contents.append(t.Content(role="user", parts=parts))

    def add_user_text(self, text):
        t = self.types
        self.contents.append(t.Content(role="user", parts=[t.Part(text=text)]))

    def classify(self, exc):
        msg = f"{type(exc).__name__}: {str(exc)[:500]}"
        code = getattr(exc, "code", None)
        if code == 429:
            daily, retry = quota_details(getattr(exc, "details", None))
            if retry is None:
                retry = retry_after_header(getattr(exc, "response", None))
            return Failure("quota_exhausted" if daily else "rate_limit", msg, retry)
        if code in (500, 502, 503, 504):
            return Failure("overloaded", msg, retry_after_header(getattr(exc, "response", None)))
        name = type(exc).__name__
        if code is None and ("Connect" in name or "Timeout" in name or "RemoteProtocol" in name):
            return Failure("overloaded", msg)
        return Failure("fatal", msg)
