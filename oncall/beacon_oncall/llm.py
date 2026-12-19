"""Claude access for both systems.

The API key comes from ANTHROPIC_API_KEY (env or .env). If that's unset, it's
read from the Databricks secret scope the existing diagnose job already uses
(beacon/anthropic_api_key), so no key has to be copied onto disk.
"""
from __future__ import annotations

import os
from functools import lru_cache

import anthropic

from . import config as C


@lru_cache(maxsize=1)
def api_key() -> str:
    key = os.getenv("ANTHROPIC_API_KEY")
    if key:
        return key
    from .dbx import secret
    key = secret("beacon", "anthropic_api_key")
    os.environ["ANTHROPIC_API_KEY"] = key  # so langchain-anthropic picks it up too
    return key


@lru_cache(maxsize=1)
def client() -> anthropic.Anthropic:
    """The plain Anthropic SDK client (used by the non-agentic LLM 1 and LLM 2). With LANGSMITH_TRACING=true
    it's wrapped so those calls show up in LangSmith too; the LangChain agents are traced without this."""
    c = anthropic.Anthropic(api_key=api_key())
    if os.getenv("LANGSMITH_TRACING", "").lower() == "true":
        from langsmith.wrappers import wrap_anthropic
        c = wrap_anthropic(c)
    return c


def chat_model(model: str, effort: str = "medium", max_tokens: int = 16000):
    """A LangChain chat model for create_agent. Adaptive thinking is the model default."""
    from langchain_anthropic import ChatAnthropic
    api_key()
    return ChatAnthropic(model=model, max_tokens=max_tokens, effort=effort)


def cost_usd(model: str, tokens_in: int, tokens_out: int) -> float:
    if model not in C.PRICES:
        # A $0 price would also turn off the per-incident budget guardrail, so refuse instead.
        raise ValueError(f"No price for model {model!r}. Add it to PRICES in config.py before using it.")
    p_in, p_out = C.PRICES[model]
    return (tokens_in * p_in + tokens_out * p_out) / 1_000_000
