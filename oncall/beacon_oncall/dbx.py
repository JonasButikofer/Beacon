"""Databricks access: SQL warehouse queries and the Jobs API.

`query()` is read-only (SELECT / WITH / DESCRIBE / SHOW only) and is the only
path the read-only agents get. `execute()` runs anything and is used only by
code (the sandbox harness and the ops writer), never handed to an LLM.
"""
from __future__ import annotations

import base64
import os
import re
from itertools import islice
from datetime import datetime, timezone
from functools import lru_cache

from databricks import sql as dbsql
from databricks.sdk import WorkspaceClient

from . import config as C

_SECRET_RE = re.compile(r"(dapi[0-9a-f]{20,}|sk-ant-[A-Za-z0-9_\-]{10,}|gh[opsu]_[A-Za-z0-9]{20,})")


def scrub(text: str) -> str:
    """Remove anything that looks like a token before text reaches an LLM or a report."""
    return _SECRET_RE.sub("<redacted>", text)


@lru_cache(maxsize=1)
def _conn():
    return dbsql.connect(
        server_hostname=os.environ["DATABRICKS_HOST"].replace("https://", "").rstrip("/"),
        http_path=os.environ["DATABRICKS_HTTP_PATH"],
        access_token=os.environ["DATABRICKS_TOKEN"],
        # Same as agent/run_checks.py: dates in the checks mean US market time.
        session_configuration={"TIMEZONE": "America/New_York"},
    )


@lru_cache(maxsize=1)
def workspace() -> WorkspaceClient:
    return WorkspaceClient(host=os.environ["DATABRICKS_HOST"], token=os.environ["DATABRICKS_TOKEN"])


def execute(statement: str, params: dict | None = None) -> list[dict]:
    with _conn().cursor() as cur:
        cur.execute(statement, params)
        if cur.description is None:
            return []
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, row)) for row in cur.fetchall()]


def query(statement: str, limit: int = C.SQL_ROW_LIMIT) -> list[dict]:
    from .policy import sql_problem
    problem = sql_problem(statement)
    if problem:
        raise ValueError(problem)
    rows = execute(statement.strip().rstrip(";"))
    return rows[:limit]


def secret(scope: str, key: str) -> str:
    value = workspace().secrets.get_secret(scope=scope, key=key).value
    return base64.b64decode(value).decode()


def ts_iso(ms) -> str | None:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat() if ms else None


def find_jobs(name_suffix: str) -> list:
    """Jobs whose name ends with the bundle job name (dev jobs are prefixed '[dev user] ')."""
    return [j for j in workspace().jobs.list(name=None) if (j.settings.name or "").endswith(name_suffix)]


def job_runs(job_name: str, limit: int = 5, with_errors: bool = True) -> list[dict]:
    """Recent runs of a bundle job, with per-task state and error text for failed tasks."""
    w = workspace()
    out = []
    for job in find_jobs(job_name):
        is_dev = (job.settings.name or "").startswith("[dev")
        target = "dev" if is_dev else "prod"
        # list_runs paginates forever; `limit` is only the page size, so cap it here.
        for run in islice(w.jobs.list_runs(job_id=job.job_id, limit=limit, expand_tasks=True), limit):
            tasks = []
            for t in run.tasks or []:
                state = t.state.result_state.value if t.state and t.state.result_state else None
                entry = {"task": t.task_key, "state": state, "run_id": t.run_id}
                if with_errors and state and state not in ("SUCCESS", "EXCLUDED", "SKIPPED"):
                    try:
                        o = w.jobs.get_run_output(t.run_id)
                        entry["error"] = scrub((o.error or "")[:2000])
                        entry["error_trace"] = scrub((o.error_trace or "")[-4000:])
                        if o.logs:
                            entry["logs_tail"] = scrub(o.logs[-4000:])
                    except Exception as e:  # output may be gone or not available for the task type
                        entry["error"] = f"(could not read run output: {e})"
                tasks.append(entry)
            out.append({
                "job": job.settings.name, "target": target, "job_run_id": run.run_id,
                "start": ts_iso(run.start_time), "end": ts_iso(run.end_time),
                "result": run.state.result_state.value if run.state and run.state.result_state else
                          (run.state.life_cycle_state.value if run.state else None),
                "url": run.run_page_url, "tasks": tasks,
            })
    return out
