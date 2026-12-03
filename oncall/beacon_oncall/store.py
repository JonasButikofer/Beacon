"""The shared vector store (local Chroma), used by both systems.

Collections:
  fixes  one record per past fix. origin = "engineer" (written by the IDA
         extractor from a human's write-up) or "agent" (a fix the agentic
         system tested in a sandbox). Both systems read both.
  code   the warehouse code, chunked by file and line range, tagged with the
         commit it came from. Re-indexed on every new warehouse version.
"""
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from functools import lru_cache
from typing import Literal

import chromadb
from chromadb.config import Settings
from chromadb.utils import embedding_functions
from pydantic import BaseModel, Field

from . import config as C

Category = Literal[
    "threshold_too_strict", "sql_logic_bug", "schema_change", "upstream_source",
    "config_or_deploy", "data_quality", "infrastructure", "other",
]


class FixRecord(BaseModel):
    """What one past incident taught us. Written by the IDA LLM or by the agents."""
    title: str = Field(description="Short title, e.g. 'Divide-by-zero in int_macro_daily pct_chg_12m'")
    symptom: str = Field(description="What was observed: failing check or job task, and how it showed up")
    error_signature: str = Field(description="The key error text or check message, normalized so similar "
                                             "failures match, e.g. '[DIVIDE_BY_ZERO] Division by zero in model int_macro_daily'")
    root_cause: str = Field(description="Why it happened")
    fix_summary: str = Field(description="What was changed to fix it, in one or two sentences")
    fix_steps: list[str] = Field(default_factory=list, description="Concrete steps an engineer took")
    files_changed: list[str] = Field(default_factory=list, description="Repo-relative paths that were edited")
    tables_affected: list[str] = Field(default_factory=list, description="Tables or dbt models involved")
    category: Category
    severity: Literal["low", "medium", "high"] = Field(description="How bad it was for consumers")
    prevention: str = Field(default="", description="Check, test or practice that would catch it earlier")
    keywords: list[str] = Field(default_factory=list, description="Search terms: model names, error codes, sources")

    def embedding_text(self) -> str:
        return (f"{self.title}\nSymptom: {self.symptom}\nError: {self.error_signature}\n"
                f"Root cause: {self.root_cause}\nFix: {self.fix_summary}\n"
                f"Files: {', '.join(self.files_changed)}\nTables: {', '.join(self.tables_affected)}\n"
                f"Keywords: {', '.join(self.keywords)}")


@lru_cache(maxsize=1)
def _client():
    return chromadb.PersistentClient(path=str(C.CHROMA_DIR), settings=Settings(anonymized_telemetry=False))


@lru_cache(maxsize=1)
def _ef():
    # all-MiniLM-L6-v2 on ONNX: runs on CPU, no torch, downloads ~80 MB once.
    return embedding_functions.DefaultEmbeddingFunction()


def fixes():
    return _client().get_or_create_collection(C.FIXES_COLLECTION, embedding_function=_ef(),
                                              metadata={"hnsw:space": "cosine"})


def code():
    return _client().get_or_create_collection(C.CODE_COLLECTION, embedding_function=_ef(),
                                              metadata={"hnsw:space": "cosine"})


# --- fixes ------------------------------------------------------------------

def add_fix(rec: FixRecord, *, origin: Literal["engineer", "agent"], source: str,
            status: str = "applied", extra: dict | None = None) -> str:
    fid = "fix-" + hashlib.sha1(f"{origin}|{source}|{rec.title}".encode()).hexdigest()[:12]
    meta = {
        "origin": origin, "source": source, "status": status, "title": rec.title,
        "category": rec.category, "severity": rec.severity,
        "files": ", ".join(rec.files_changed), "tables": ", ".join(rec.tables_affected),
        "added_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "record_json": rec.model_dump_json(),
    }
    for k, v in (extra or {}).items():
        if v is not None:
            meta[k] = v if isinstance(v, (str, int, float, bool)) else json.dumps(v)
    fixes().upsert(ids=[fid], documents=[rec.embedding_text()], metadatas=[meta])
    return fid


def search_fixes(text: str, k: int = 4, max_distance: float = 0.75) -> list[dict]:
    col = fixes()
    if col.count() == 0:
        return []
    r = col.query(query_texts=[text], n_results=min(k, col.count()))
    out = []
    for fid, dist, meta in zip(r["ids"][0], r["distances"][0], r["metadatas"][0]):
        if dist > max_distance:
            continue
        out.append({"id": fid, "distance": round(dist, 3), "origin": meta.get("origin"),
                    "status": meta.get("status"), "source": meta.get("source"),
                    "pr_url": meta.get("pr_url"), "record": json.loads(meta["record_json"])})
    return out


def list_fixes() -> list[dict]:
    r = fixes().get()
    return [{"id": i, **{k: v for k, v in m.items() if k != "record_json"}}
            for i, m in zip(r["ids"], r["metadatas"])]


# --- code -------------------------------------------------------------------

def search_code(text: str, k: int = 6) -> list[dict]:
    col = code()
    if col.count() == 0:
        return []
    r = col.query(query_texts=[text], n_results=min(k, col.count()))
    return [{"path": m["path"], "lines": f"{m['start_line']}-{m['end_line']}", "commit": m["commit"][:7],
             "distance": round(d, 3), "text": doc}
            for doc, d, m in zip(r["documents"][0], r["distances"][0], r["metadatas"][0])]
