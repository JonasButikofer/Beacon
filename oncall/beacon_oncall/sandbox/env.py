"""A throwaway copy of the failing environment.

One sandbox per incident:
  * a Databricks schema `beacon.sbx_<id>` holding zero-copy SHALLOW CLONEs of
    the bronze tables (same data as prod at clone time, no storage copied);
  * one git worktree per candidate fix under oncall/.sandboxes/<id>/fix-<n>,
    on branch oncall/<id>/fix-<n>;
  * dbt runs with `--target sandbox`, so every model it builds lands in the
    sandbox schema (see dbt/macros/generate_schema_name.sql), never in silver
    or gold.

A `TestPlan` is the list of steps that reproduced the failure. Verification
replays the same steps on the patched worktree; code decides pass or fail.
"""
from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
from dataclasses import asdict, dataclass, field
from pathlib import Path

from .. import config as C
from .. import dbx, repo

DBT_EXE = Path(sys.executable).parent / ("dbt.exe" if os.name == "nt" else "dbt")

PROFILE = """beacon:
  target: sandbox
  outputs:
    sandbox:
      type: databricks
      host: "{{{{ env_var('DATABRICKS_HOST') | replace('https://', '') }}}}"
      http_path: "{{{{ env_var('DATABRICKS_HTTP_PATH') }}}}"
      token: "{{{{ env_var('DATABRICKS_TOKEN') }}}}"
      catalog: {catalog}
      schema: {schema}
      threads: 4
"""


@dataclass
class Step:
    kind: str                 # "dbt" | "check"
    target: str               # dbt selector, or comma-separated check names
    expect: str = "pass"      # what a fixed environment should produce

    def label(self) -> str:
        return f"dbt build --select {self.target}" if self.kind == "dbt" else f"checks: {self.target}"


@dataclass
class StepResult:
    step: Step
    ok: bool
    summary: str
    detail: str = ""


@dataclass
class TestPlan:
    steps: list[Step] = field(default_factory=list)

    def to_json(self) -> list[dict]:
        return [asdict(s) for s in self.steps]

    @classmethod
    def from_json(cls, data: list[dict]) -> "TestPlan":
        return cls([Step(**s) for s in data])


def _tail(text: str, n: int = 3500) -> str:
    return dbx.scrub(text[-n:])


class Sandbox:
    def __init__(self, incident_id: str, base_ref: str = "HEAD"):
        self.incident_id = incident_id
        slug = re.sub(r"[^a-z0-9]", "_", incident_id.lower())[-24:]
        self.schema = f"{C.SANDBOX_SCHEMA_PREFIX}{slug}"
        self.base_ref = base_ref
        self.dir = C.SANDBOX_ROOT / incident_id
        self.dir.mkdir(parents=True, exist_ok=True)
        (self.dir / "profiles.yml").write_text(PROFILE.format(catalog=C.CATALOG, schema=self.schema))
        self.cloned: list[str] = []

    # --- data --------------------------------------------------------------
    def bronze_tables(self) -> list[str]:
        return sorted(r["tableName"] for r in dbx.query(f"SHOW TABLES IN {C.CATALOG}.{C.BRONZE_SCHEMA}"))

    def create(self, tables: list[str] | None = None) -> list[str]:
        """Create the schema and shallow-clone bronze tables into it (all of them by default)."""
        dbx.execute(f"CREATE SCHEMA IF NOT EXISTS {C.CATALOG}.{self.schema} "
                    f"COMMENT 'oncall sandbox for {self.incident_id}; safe to drop'")
        available = self.bronze_tables()
        for t in tables or available:
            if t not in available:
                raise ValueError(f"No bronze table named {t}. Available: {available}")
            dbx.execute(f"CREATE OR REPLACE TABLE {C.CATALOG}.{self.schema}.{t} "
                        f"SHALLOW CLONE {C.CATALOG}.{C.BRONZE_SCHEMA}.{t}")
            if t not in self.cloned:
                self.cloned.append(t)
        return self.cloned

    def query(self, statement: str) -> list[dict]:
        return dbx.query(statement)

    def drop(self) -> None:
        dbx.execute(f"DROP SCHEMA IF EXISTS {C.CATALOG}.{self.schema} CASCADE")

    # --- code --------------------------------------------------------------
    def branch(self, n: int) -> str:
        return f"oncall/{self.incident_id}/fix-{n}"

    def worktree(self, n: int) -> Path:
        """A fresh checkout of base_ref for candidate n (reused if it already exists)."""
        wt = self.dir / f"fix-{n}"
        if not wt.exists():
            repo.git("worktree", "add", "-B", self.branch(n), str(wt), self.base_ref)
            pkgs = C.REPO_ROOT / "dbt" / "dbt_packages"
            if pkgs.exists() and not (wt / "dbt" / "dbt_packages").exists():
                shutil.copytree(pkgs, wt / "dbt" / "dbt_packages")
        return wt

    def base_worktree(self) -> Path:
        """Unpatched checkout used to reproduce the failure."""
        return self.worktree(0)

    def diff(self, wt: Path) -> str:
        repo.git("add", "-A", cwd=wt)
        return repo.git("diff", "--cached", cwd=wt)

    def remove_worktrees(self) -> None:
        for wt in sorted(self.dir.glob("fix-*")):
            repo.git("worktree", "remove", "--force", str(wt), check=False)
        repo.git("worktree", "prune", check=False)

    # --- running -----------------------------------------------------------
    def dbt(self, wt: Path, select: str, indirect: str | None = None) -> StepResult:
        """dbt build in the sandbox schema. Parents are always built too (`+`), because the
        sandbox starts with bronze only and a model can't read a parent that isn't there.
        `indirect` sets dbt's --indirect-selection (e.g. "buildable")."""
        if not select.startswith(("+", "@")) and " " not in select and ":" not in select:
            select = "+" + select
        step = Step("dbt", select)
        cmd = [str(DBT_EXE), "--no-use-colors", "build", "--select", select, "--target", "sandbox",
               "--project-dir", str(wt / "dbt"), "--profiles-dir", str(self.dir),
               "--vars", json.dumps({"bronze_schema": self.schema})]
        if indirect:
            cmd += ["--indirect-selection", indirect]
        r = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace",
                           cwd=wt / "dbt", timeout=1800)
        out = re.sub(r"\x1b\[[0-9;]*m", "", r.stdout + r.stderr)
        m = re.search(r"Done\. PASS=(\d+) WARN=(\d+) ERROR=(\d+) SKIP=(\d+)", out)
        summary = m.group(0) if m else f"exit code {r.returncode}"
        # dbt repeats every failure with its full database message after "Completed with".
        i = out.find("Completed with")
        detail = out[i:] if i >= 0 else out
        detail = re.sub(r"^\d\d:\d\d:\d\d\s+", "", detail, flags=re.M)
        return StepResult(step, r.returncode == 0, summary, _tail(detail, 6000))

    def checks(self, wt: Path, names: str) -> StepResult:
        step = Step("check", names)
        cmd = [sys.executable, "-m", "beacon_oncall.sandbox.check_runner",
               "--agent-dir", str(wt / "agent"), "--schema", self.schema, "--checks", names]
        r = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace",
                           cwd=C.ONCALL_DIR, timeout=900)
        try:
            results = json.loads(r.stdout.strip().splitlines()[-1])
        except (IndexError, json.JSONDecodeError):
            return StepResult(step, False, "check runner crashed", _tail(r.stderr or r.stdout))
        if not results:
            return StepResult(step, False, f"no check named {names}", "")
        bad = [x for x in results if x["status"] not in ("pass", "skipped")]
        summary = ", ".join(f"{x['check_name']}={x['status']}" for x in results)
        return StepResult(step, not bad, summary, _tail(json.dumps(results, indent=1, default=str)))

    def run_step(self, wt: Path, step: Step) -> StepResult:
        return self.dbt(wt, step.target) if step.kind == "dbt" else self.checks(wt, step.target)

    def run_plan(self, wt: Path, plan: TestPlan) -> list[StepResult]:
        return [self.run_step(wt, s) for s in plan.steps]
