"""Tools for each agent, grouped by permission level.

  Diagnostician  read-only: prod SQL (SELECT only), job runs, code at the
                 failing version, git history, past fixes, code index.
  Sandbox        writes only to its own sandbox schema; runs dbt and checks
                 against an unpatched checkout.
  Dev            writes only inside its own git worktree; can run the
                 sandbox test plan on its change.

Each `submit_*` tool records the agent's structured answer in a dict the graph
reads. What the agents *claim* is never trusted for pass/fail: reproduction
and verification are decided by code from the recorded tool results.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Literal

from langchain_core.tools import tool
from pydantic import BaseModel, Field

from .. import config as C
from .. import dbx, repo, store
from ..sandbox.env import Sandbox, Step, StepResult, TestPlan
from ..store import Category


def _out(obj) -> str:
    text = obj if isinstance(obj, str) else json.dumps(obj, default=str, indent=1)
    if len(text) > C.TOOL_OUTPUT_CHARS:
        text = text[: C.TOOL_OUTPUT_CHARS] + "\n...(truncated)"
    return dbx.scrub(text)


def _fixes(query: str) -> str:
    hits = store.search_fixes(query, k=4)
    if not hits:
        return "No similar past fixes in memory."
    return _out([{"id": h["id"], "similarity": round(1 - h["distance"], 2), "origin": h["origin"],
                  "status": h["status"], **{k: h["record"][k] for k in
                  ("title", "error_signature", "root_cause", "fix_summary", "files_changed")}}
                 for h in hits])


def _code_index(query: str) -> str:
    hits = store.search_code(query, k=5)
    if not hits:
        return "Code index is empty."
    return _out("\n".join(f"--- {h['path']}:{h['lines']} (indexed at {h['commit']})\n{h['text']}"
                          for h in hits))


# --- Diagnostician ------------------------------------------------------------

class CandidateFix(BaseModel):
    title: str = Field(description="Short imperative title, e.g. 'Use try_divide for pct_chg_12m'")
    approach: str = Field(description="What to change and why it fixes the root cause")
    files: list[str] = Field(description="Repo-relative files to edit")


class Diagnosis(BaseModel):
    summary: str = Field(description="Two or three sentences: what broke and what it affects")
    root_cause: str
    evidence: list[str] = Field(description="Each item one fact with its source: a query and its result, "
                                            "a job run id, a commit hash, or file:line")
    category: Category
    fix_type: Literal["code_change", "data_or_job_action", "upstream_not_ours", "unknown"]
    error_signature: str = Field(description="The key error or check message, short, for matching later")
    affected_files: list[str] = Field(default_factory=list)
    affected_tables: list[str] = Field(default_factory=list)
    failing_checks: list[str] = Field(default_factory=list, description="agent/checks.py function names")
    failing_dbt_models: list[str] = Field(default_factory=list)
    candidate_fixes: list[CandidateFix] = Field(default_factory=list,
                                                description="1-2 genuinely different code fixes; empty unless code_change")
    manual_actions: list[str] = Field(default_factory=list,
                                      description="For non-code fixes: rerun, backfill, wait for the source, ...")
    severity: Literal["page_now", "morning_queue"]
    severity_reason: str
    confidence: Literal["low", "medium", "high"]
    related_past_fixes: list[str] = Field(default_factory=list, description="ids from search_past_fixes")


def diagnostician_tools(base_ref: str, sink: dict) -> list:
    @tool
    def run_sql(query: str) -> str:
        """Run one read-only query (SELECT / WITH / DESCRIBE / SHOW) on the prod warehouse. Max 200 rows.
        Tables live in beacon.bronze (raw), beacon.silver, beacon.gold, beacon.ops (dq_results, dq_incidents)."""
        try:
            return _out(dbx.query(query))
        except Exception as e:
            return f"SQL error: {e}"

    @tool
    def get_job_runs(job_name: str, limit: int = 5) -> str:
        """Recent runs of a Databricks job (beacon_daily, beacon_batch, beacon_quality, beacon_universe_weekly),
        with each task's state and the error text of failed tasks."""
        try:
            return _out(dbx.job_runs(job_name, limit=min(limit, 10)))
        except Exception as e:
            return f"Jobs API error: {e}"

    @tool
    def list_code_files() -> str:
        """List the code files at the failing version."""
        return "\n".join(repo.ls_at(base_ref))

    @tool
    def read_code_file(path: str, start_line: int = 1, end_line: int = 400) -> str:
        """Read a file at the failing version, with line numbers."""
        try:
            return repo.read_at(base_ref, path, start_line, end_line)
        except Exception as e:
            return f"Error: {e}"

    @tool
    def grep_code(pattern: str) -> str:
        """Case-insensitive regex search over the code at the failing version. Returns path:line: text."""
        return repo.grep_at(base_ref, pattern)

    @tool
    def git_log(n: int = 15, path: str = "") -> str:
        """Recent commits leading to the failing version, optionally only those touching `path`."""
        return repo.log(min(n, 50), path or None, ref=base_ref)

    @tool
    def git_show(commit: str) -> str:
        """Full message and diff of one commit."""
        try:
            return repo.show(commit)
        except Exception as e:
            return f"Error: {e}"

    @tool
    def search_past_fixes(query: str) -> str:
        """Search memory for similar past incidents and how they were fixed (engineer write-ups and
        fixes this team tested before). Query with the error message, check name, or model name."""
        return _fixes(query)

    @tool
    def search_code_index(query: str) -> str:
        """Semantic search over the latest indexed warehouse code, when you don't know which file to read."""
        return _code_index(query)

    @tool
    def submit_diagnosis(diagnosis: Diagnosis) -> str:
        """Submit your final diagnosis. Call exactly once, at the end."""
        sink["diagnosis"] = diagnosis.model_dump()
        return "Diagnosis recorded. You're done."

    return [run_sql, get_job_runs, list_code_files, read_code_file, grep_code, git_log, git_show,
            search_past_fixes, search_code_index, submit_diagnosis]


# --- Sandbox ------------------------------------------------------------------

class PlanStep(BaseModel):
    kind: Literal["dbt", "check"]
    target: str = Field(description="dbt model selector (e.g. int_macro_daily) or check function names, "
                                    "comma-separated (e.g. macro_freshness)")


def _key(kind: str, target: str) -> tuple[str, str]:
    target = target.strip()
    if kind == "dbt" and not target.startswith("+") and " " not in target:
        target = "+" + target
    if kind == "check":
        target = ",".join(sorted(t.strip() for t in target.split(",") if t.strip()))
    return kind, target


def _fmt_result(r: StepResult) -> str:
    return f"{'PASS' if r.ok else 'FAIL'}  {r.step.label()}  ->  {r.summary}\n{r.detail}"


def sandbox_tools(sbx: Sandbox, sink: dict) -> list:
    sink.setdefault("results", {})      # (kind, target) -> StepResult, from the unpatched checkout

    def record(r: StepResult) -> str:
        sink["results"][_key(r.step.kind, r.step.target)] = r
        return _fmt_result(r)

    @tool
    def list_bronze_tables() -> str:
        """Bronze tables that can be cloned into the sandbox."""
        return ", ".join(sbx.bronze_tables())

    @tool
    def create_sandbox(tables: list[str] | None = None) -> str:
        """Create the sandbox schema and shallow-clone bronze tables into it (zero-copy).
        Leave `tables` empty to clone all of them (recommended unless you know exactly which are needed)."""
        try:
            cloned = sbx.create(tables)
            sbx.base_worktree()
            sink["created"] = True
            return f"Sandbox beacon.{sbx.schema} ready with clones of: {', '.join(cloned)}. " \
                   f"Unpatched code checked out at {sbx.base_ref}."
        except Exception as e:
            return f"Error: {e}"

    @tool
    def run_dbt(select: str) -> str:
        """dbt build in the sandbox on the unpatched code. Parents of the selection are built too."""
        if not sink.get("created"):
            return "Call create_sandbox first."
        return record(sbx.dbt(sbx.base_worktree(), select))

    @tool
    def run_checks(check_names: str) -> str:
        """Run agent/checks.py checks (comma-separated function names, e.g. 'macro_freshness') against the
        sandbox clones, using the unpatched code's thresholds."""
        if not sink.get("created"):
            return "Call create_sandbox first."
        return record(sbx.checks(sbx.base_worktree(), check_names))

    @tool
    def query_sandbox(query: str) -> str:
        """Read-only SQL, e.g. to inspect the cloned data in beacon.<sandbox schema>."""
        try:
            return _out(sbx.query(query))
        except Exception as e:
            return f"SQL error: {e}"

    @tool
    def submit_test_plan(steps: list[PlanStep], notes: str) -> str:
        """Submit the steps that reproduce the failure. The fix will be judged by re-running exactly these
        steps on the patched code: each must fail now and pass once fixed. Call once, at the end."""
        sink["plan"] = TestPlan([Step(*_key(s.kind, s.target)) for s in steps])
        sink["notes"] = notes
        return "Test plan recorded. You're done."

    return [list_bronze_tables, create_sandbox, run_dbt, run_checks, query_sandbox, submit_test_plan]


# --- Dev ------------------------------------------------------------------------

def dev_tools(sbx: Sandbox, wt: Path, plan: TestPlan, sink: dict, max_test_runs: int = 3) -> list:
    sink.setdefault("test_runs", 0)

    @tool
    def list_files() -> str:
        """List editable code files in your worktree."""
        return "\n".join(repo.list_code_files(wt))

    @tool
    def read_file(path: str, start_line: int = 1, end_line: int = 400) -> str:
        """Read a file from your worktree, with line numbers."""
        try:
            return repo.read_file(wt, path, start_line, end_line)
        except Exception as e:
            return f"Error: {e}"

    @tool
    def grep(pattern: str) -> str:
        """Case-insensitive regex search over your worktree. Returns path:line: text."""
        return repo.grep(wt, pattern)

    @tool
    def edit_file(path: str, old_text: str, new_text: str) -> str:
        """Replace one exact occurrence of old_text with new_text (copy old_text exactly, without line numbers)."""
        try:
            p = repo.safe_path(wt, path)
            text = p.read_text(encoding="utf-8")
            n = text.count(old_text)
            if n != 1:
                return f"old_text found {n} times; it must match exactly once. Read the file again and copy it exactly."
            p.write_text(text.replace(old_text, new_text, 1), encoding="utf-8")
            return f"Edited {path}."
        except Exception as e:
            return f"Error: {e}"

    @tool
    def write_file(path: str, content: str) -> str:
        """Create a new file (or fully replace one) in your worktree. Prefer edit_file for existing files."""
        try:
            p = repo.safe_path(wt, path)
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text(content, encoding="utf-8")
            return f"Wrote {path}."
        except Exception as e:
            return f"Error: {e}"

    @tool
    def show_diff() -> str:
        """Your change so far, as a git diff."""
        return _out(sbx.diff(wt) or "No changes yet.")

    @tool
    def run_tests() -> str:
        """Run the sandbox test plan (the steps that reproduced the failure) on your change."""
        if sink["test_runs"] >= max_test_runs:
            return f"Test run limit ({max_test_runs}) reached. Submit your fix; it will be verified independently."
        sink["test_runs"] += 1
        return "\n\n".join(_fmt_result(r) for r in sbx.run_plan(wt, plan))

    @tool
    def search_past_fixes(query: str) -> str:
        """Search memory for how similar failures were fixed before."""
        return _fixes(query)

    @tool
    def submit_fix(summary: str, rationale: str, risk: str) -> str:
        """Submit your fix. summary: what you changed (one or two sentences). rationale: why it fixes the
        root cause. risk: what could go wrong or what a reviewer should check. Call once, at the end."""
        sink["submitted"] = {"summary": summary, "rationale": rationale, "risk": risk}
        return "Fix recorded. You're done."

    return [list_files, read_file, grep, edit_file, write_file, show_diff, run_tests, search_past_fixes,
            submit_fix]
