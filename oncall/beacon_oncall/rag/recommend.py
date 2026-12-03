"""LLM 2: recommend a fix from past fixes and the current warehouse code. No tools.

Retrieval is plain code: embed the failure text, pull the closest past fixes
and the closest code chunks (plus any file the failure names outright, e.g. a
dbt model in an error message). One Claude call reads that context and writes
a recommendation that cites what it used. It can't run queries, read other
files, or change anything; the engineer does the fixing.
"""
from __future__ import annotations

import json
import re

from langsmith import traceable

from .. import config as C
from .. import llm, repo, store
from .index_code import state as index_state

SYSTEM = """You are a senior data engineer helping an on-call engineer fix a failure in the Beacon warehouse
(Databricks; ingest jobs write beacon.bronze, dbt builds silver and gold, agent/checks.py runs data quality
checks with thresholds in agent/config.py).

You get the failure, similar past fixes from the team's memory, and excerpts of the current warehouse code.
You cannot run anything or see anything else, so reason only from what's given and say what you'd check if the
context isn't enough.

Write in Markdown, briefly, for someone who was just woken up:
## Likely cause
One or two sentences, with your confidence (high / medium / low) and why.
## Recommended fix
The concrete change: file, line, and the edit (a short code block or diff). If a past fix applies, say which
one [F#] and how this case differs. If more than one fix is reasonable, give the best one first.
## How to verify
The command or query that should pass afterwards.
## Sources
The past fixes [F#] and code excerpts [C#] you relied on.

Never recommend deleting or disabling a check or test just to make it pass."""

_NAME = re.compile(r"\b((?:stg|int|mart|dim|fct|snap)_[a-z0-9_]+|[a-z_]+_raw|[a-z_]+_(?:freshness|duplicates|"
                   r"integrity|sanity|refresh|jump|session))\b", re.I)


def _named_files(failure: str) -> list[str]:
    """Files whose stem matches a model/table/check name that appears in the failure text."""
    names = {m.lower() for m in _NAME.findall(failure)}
    files = repo.ls_at(index_state().get("commit") or "HEAD")
    hits = [f for f in files if f.rsplit("/", 1)[-1].rsplit(".", 1)[0].lower() in names]
    if any(n.endswith(("freshness", "duplicates", "integrity", "sanity", "refresh", "jump", "session"))
           for n in names):
        hits += ["agent/checks.py", "agent/config.py"]
    return sorted(set(hits))[:4]


@traceable(name="retrieve: past fixes + code")
def retrieve(failure: str, k_fixes: int = 4, k_code: int = 6) -> dict:
    fixes = store.search_fixes(failure, k=k_fixes, max_distance=0.8)
    code = store.search_code(failure, k=k_code)
    commit = index_state().get("commit") or "HEAD"
    have = {c["path"] for c in code}
    for path in _named_files(failure):
        if path not in have:
            code.insert(0, {"path": path, "lines": "all", "commit": commit[:7], "distance": 0.0,
                            "text": f"File: {path} (whole file)\n" + repo.git("show", f"{commit}:{path}")[:8000]})
    return {"fixes": fixes, "code": code[: k_code + 2], "index_commit": commit[:7]}


def _context(ctx: dict) -> str:
    parts = ["<past_fixes>"]
    for i, h in enumerate(ctx["fixes"], 1):
        r = h["record"]
        parts.append(f"[F{i}] {r['title']} (similarity {1 - h['distance']:.0%}, {h['origin']}, {h['status']})\n"
                     f"Error: {r['error_signature']}\nRoot cause: {r['root_cause']}\nFix: {r['fix_summary']}\n"
                     f"Steps: {json.dumps(r['fix_steps'])}\nFiles: {', '.join(r['files_changed'])}")
    parts += ["</past_fixes>", f"<code version=\"{ctx['index_commit']}\">"]
    for i, c in enumerate(ctx["code"], 1):
        parts.append(f"[C{i}] {c['path']} lines {c['lines']}\n{c['text']}")
    parts.append("</code>")
    return "\n\n".join(parts)


@traceable(name="recommend (Phase 1 RAG)", tags=["phase1", "rag"])
def recommend(failure: str) -> dict:
    ctx = retrieve(failure)
    r = llm.client().messages.create(
        model=C.RECOMMENDER_MODEL, max_tokens=4000, system=SYSTEM,
        output_config={"effort": "medium"},
        messages=[{"role": "user", "content": f"{_context(ctx)}\n\n<failure>\n{failure}\n</failure>"}],
    )
    text = "".join(b.text for b in r.content if b.type == "text")
    if r.stop_reason == "refusal":
        text = "The model declined to answer this one."
    return {"recommendation": text, "context": ctx,
            "usage": {"model": C.RECOMMENDER_MODEL, "input_tokens": r.usage.input_tokens,
                      "output_tokens": r.usage.output_tokens,
                      "cost_usd": round(llm.cost_usd(C.RECOMMENDER_MODEL, r.usage.input_tokens,
                                                     r.usage.output_tokens), 5)}}
