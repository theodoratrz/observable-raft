"""Which model provider and model a run uses, checked before anything runs.

    AGENT_PROVIDER=gemini|anthropic     default gemini
    AGENT_MODEL=<model id>              default: the provider's default model
    --provider / --model                override the environment

resolve() fails on an unknown provider, on a model that is not that
provider's, and on a model with no price; require_key() fails when the
selected provider's key is not set. Only that provider's key is needed:
GEMINI_API_KEY for gemini, ANTHROPIC_API_KEY for anthropic. The CLI, the
harness and the webhook call both at startup, before the RBAC check, the
port-forward or any injection.
"""

import os

from agent import pricing

DEFAULT_PROVIDER = "gemini"
PROVIDERS = {
    "gemini": {"key_env": "GEMINI_API_KEY", "default_model": "gemini-4-hydrogen",
               "efforts": ("low", "medium", "high", "xhigh")},
    "anthropic": {"key_env": "ANTHROPIC_API_KEY", "default_model": "claude-opus-5-5",
                  "efforts": ("low", "medium", "high", "xhigh", "max")},
}
# Every variable that can hold a provider credential: redacted from all
# output and removed from the environment of chaos.sh and kubectl.
SECRET_ENV = ("ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "GEMINI_API_KEY", "GOOGLE_API_KEY")


class ConfigError(ValueError):
    pass


def resolve(provider=None, model=None, effort=None, env=None):
    """Returns (provider, model). Raises ConfigError."""
    env = os.environ if env is None else env
    provider = provider or env.get("AGENT_PROVIDER") or DEFAULT_PROVIDER
    if provider not in PROVIDERS:
        raise ConfigError(f"unknown provider {provider!r}; use one of {sorted(PROVIDERS)}")
    model = model or env.get("AGENT_MODEL") or PROVIDERS[provider]["default_model"]
    try:
        price = pricing.require_price(model)
    except pricing.UnpricedModel as e:
        raise ConfigError(f"{e}. Add its price to agent/pricing.py before running it.") from None
    if price["provider"] != provider:
        raise ConfigError(f"model {model!r} is a {price['provider']} model, "
                          f"not {provider}")
    if effort is not None and effort not in PROVIDERS[provider]["efforts"]:
        raise ConfigError(f"effort {effort!r} is not available on {provider}; "
                          f"use one of {PROVIDERS[provider]['efforts']}")
    return provider, model


def require_key(provider, env=None):
    env = os.environ if env is None else env
    name = PROVIDERS[provider]["key_env"]
    if not env.get(name):
        raise ConfigError(f"{name} is not set. Set it in your own shell and run again.")
    return name


def check(provider=None, model=None, effort=None, offline=False, env=None):
    """resolve() and, unless offline, require_key(). Returns (provider, model)."""
    if offline:
        return "offline", "offline-smoke"
    provider, model = resolve(provider, model, effort, env)
    require_key(provider, env)
    return provider, model


def make_client(provider):
    """The API client for a real run. Keys come from the shell only."""
    if provider == "offline":
        return None
    if provider == "anthropic":
        import anthropic
        # The loop does the retries, so they are counted for every provider.
        return anthropic.Anthropic(max_retries=0)
    if provider == "gemini":
        from agent.provider_gemini import make_client as gemini_client
        return gemini_client(os.environ["GEMINI_API_KEY"])
    raise ConfigError(f"unknown provider {provider!r}")
