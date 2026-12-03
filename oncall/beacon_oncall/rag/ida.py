"""LLM 1: intelligent document analysis of engineers' fix write-ups.

Input: whatever an engineer wrote after fixing a pipeline or warehouse failure:
a Markdown/text postmortem, a PDF, a Slack thread pasted into a .txt, or a git
commit (message + diff). One Claude call with a Pydantic schema turns it into
structured FixRecords; each record is embedded into the shared `fixes`
collection (origin=engineer), where the recommender (and the agents) find it.

No tools and no loop: one document in, validated records out.
"""
from __future__ import annotations

from pathlib import Path

from langsmith import traceable
from pydantic import BaseModel, Field

from .. import config as C
from .. import llm, repo, store
from ..store import FixRecord

SYSTEM = """You read documents written by data engineers about failures in the Beacon data warehouse and how
they fixed them (postmortems, notes, chat threads, commit messages with diffs). Beacon runs on Databricks:
ingest jobs write beacon.bronze, dbt builds silver and gold, agent/checks.py runs data quality checks with
thresholds in agent/config.py.

Extract one record per distinct failure-and-fix in the document. Use only facts stated or shown in the
document (a diff counts). Keep the engineer's specifics: exact error codes and messages, model, table, file and
check names, thresholds and dates. error_signature should be the part of the error someone would see again,
without run-specific ids or timestamps. If the document does not describe a fix at all, return no records."""


class Extraction(BaseModel):
    fixes: list[FixRecord] = Field(description="One record per failure-and-fix described; empty if none")


def read_document(path: str | Path) -> str:
    p = Path(path)
    if p.suffix.lower() == ".pdf":
        from pypdf import PdfReader
        return "\n\n".join(page.extract_text() or "" for page in PdfReader(str(p)).pages)
    return p.read_text(encoding="utf-8", errors="replace")


def commit_text(sha: str) -> str:
    return repo.show(sha)


@traceable(name="LLM 1: extract fix records")
def extract(text: str, source: str) -> tuple[list[FixRecord], dict]:
    r = llm.client().messages.parse(
        model=C.IDA_MODEL, max_tokens=8000, system=SYSTEM,
        messages=[{"role": "user", "content": f"Source: {source}\n\n<document>\n{text}\n</document>"}],
        output_format=Extraction,
    )
    if r.stop_reason == "refusal" or r.parsed_output is None:
        raise RuntimeError(f"Extraction failed (stop_reason={r.stop_reason}).")
    usage = {"model": C.IDA_MODEL, "input_tokens": r.usage.input_tokens, "output_tokens": r.usage.output_tokens,
             "cost_usd": round(llm.cost_usd(C.IDA_MODEL, r.usage.input_tokens, r.usage.output_tokens), 5)}
    return r.parsed_output.fixes, usage


@traceable(name="ingest-fix", tags=["phase1", "ida"])
def ingest(text: str, source: str, save: bool = True) -> dict:
    records, usage = extract(text, source)
    ids = [store.add_fix(rec, origin="engineer", source=source) for rec in records] if save else []
    return {"source": source, "records": [r.model_dump() for r in records], "ids": ids, "usage": usage}
