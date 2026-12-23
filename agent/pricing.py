"""Prices per model, and the cost arithmetic the loop's cap relies on.

A model with no row here does not run: providers.resolve() refuses it at
startup and run_agent() refuses it again. Every cost is computed at
paid-tier standard prices, also when the request runs on a free tier, so
the $1 cap means the same thing for every provider.

Usage is normalized by each adapter to four counts:
  input_tokens                  prompt tokens billed at the input rate
  cache_creation_input_tokens   prompt tokens written to the cache
  cache_read_input_tokens       prompt tokens read from the cache
  output_tokens                 everything generated, thinking included

Sources (USD per million tokens):
* Anthropic: https://platform.claude.com/docs/en/about-claude/pricing,
  read 2026-12-22. Cache writes use the 5-minute TTL (1.25x input).
* Gemini: https://ai.google.dev/gemini-api/docs/pricing (now served from
  aistudio.google.com/docs/pricing), read 2026-12-23, Standard tier, paid
  column. Output includes thinking tokens. Gemini 4 models have implicit
  caching only, and "starting January 12, 2027, cache writes on all Gemini
  4 models cost 1.25x your service tier's base input rate". The API does not
  report which prompt tokens were written to the cache, so from that date
  every uncached prompt token is billed at the cache-write rate: an upper
  bound, never an underestimate.
"""

import calendar

# 2027-01-12 00:00 UTC, the earliest reading of the date on the pricing page.
GEMINI_CACHE_WRITE_FROM = calendar.timegm((2027, 1, 12, 0, 0, 0))

PRICES = {
    # Anthropic
    "claude-opus-5-5": {"provider": "anthropic", "input": 4.00, "cache_write": 5.00,
                        "cache_read": 0.20, "output": 20.00},
    "claude-sonnet-5-5": {"provider": "anthropic", "input": 2.00, "cache_write": 2.50,
                          "cache_read": 0.10, "output": 10.00},
    # Haiku 5.5 up to 100,000 prompt tokens; above that every token of the
    # request is billed at HAIKU_LONG.
    "claude-haiku-5-5": {"provider": "anthropic", "input": 0.10, "cache_write": 0.125,
                         "cache_read": 0.01, "output": 0.50},
    # Gemini (no prompt-size tier on the page for these models)
    "gemini-4-hydrogen": {"provider": "gemini", "input": 1.50, "cache_write": 1.875,
                          "cache_read": 0.075, "output": 7.50},
    "gemini-helium": {"provider": "gemini", "input": 1.50, "cache_write": 1.875,
                      "cache_read": 0.075, "output": 7.50},
    "gemini-4-neon": {"provider": "gemini", "input": 3.00, "cache_write": 3.75,
                      "cache_read": 0.15, "output": 15.00},
}
HAIKU_LONG = {"provider": "anthropic", "input": 0.50, "cache_write": 0.625,
              "cache_read": 0.05, "output": 2.50}
# Only for a request answered by a model other than the one asked for (an
# Anthropic server-side fallback, off in the evaluation): billed above every
# current model's price so the cap still holds.
UNKNOWN_PRICE = {"provider": "?", "input": 10.00, "cache_write": 12.50, "cache_read": 1.00,
                 "output": 50.00}
# The scripted offline stand-in: no API, no cost.
FREE = {"provider": "offline", "input": 0.0, "cache_write": 0.0, "cache_read": 0.0,
        "output": 0.0}


class UnpricedModel(ValueError):
    pass


def require_price(model):
    if model == "offline-smoke":
        return FREE
    if model not in PRICES:
        raise UnpricedModel(f"no price for model {model!r}; known: {sorted(PRICES)}")
    return PRICES[model]


def price_for(model, prompt_tokens=0, now=None):
    """The rates one request is billed at. "?" means an unknown (fallback) model."""
    if model == "?":
        return UNKNOWN_PRICE
    p = require_price(model)
    if model == "claude-haiku-5-5" and prompt_tokens > 100_000:
        return HAIKU_LONG
    if p["provider"] == "gemini" and now is not None and now >= GEMINI_CACHE_WRITE_FROM:
        return {**p, "input": p["cache_write"]}
    return p


def cost_usd(model, u, now=None):
    prompt = u["input_tokens"] + u["cache_creation_input_tokens"] + u["cache_read_input_tokens"]
    p = price_for(model, prompt, now)
    return (u["input_tokens"] * p["input"] + u["cache_creation_input_tokens"] * p["cache_write"]
            + u["cache_read_input_tokens"] * p["cache_read"]
            + u["output_tokens"] * p["output"]) / 1e6


def worst_case_usd(model, prompt_tokens, max_tokens):
    """Upper bound for one request: every prompt token at the higher of the
    input and cache-write rates, and max_tokens of output."""
    p = UNKNOWN_PRICE if model == "?" else require_price(model)
    if model == "claude-haiku-5-5":
        p = HAIKU_LONG  # the long-context rate is the higher one
    return (prompt_tokens * max(p["input"], p["cache_write"]) + max_tokens * p["output"]) / 1e6
