"""Turn failures into incidents (code, no LLM).

Sources:
  * `beacon.ops.dq_results`: the latest run with non-passing checks.
  * Jobs API: the latest failed run of a watched job (dbt_build, ingest, ...).
  * Seeds: a branch that re-introduces a real past bug, for demos and evals.

An incident is a plain dict so it can live in graph state and JSON files.
"""
from __future__ import annotations

import json
import secrets
from datetime import datetime, timezone
from pathlib import Path

from . import config as C
from . import dbx


def new_incident_id(tag: str = "") -> str:
    # Seconds, not minutes: two runs started in the same minute used to share an id, and with it the
    # checkpoint thread, sandbox schema and report file.
    now = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    tag = "".join(ch for ch in tag.lower() if ch.isalnum())[:10]
    return f"inc-{now}-{tag or secrets.token_hex(2)}"


def make_incident(failures: list[dict], *, source: str, base_ref: str = "master",
                  tag: str = "", summary: str = "", trigger_ref: str = "") -> dict:
    if not summary:
        names = [f.get("check_name") or f"{f.get('job')}.{f.get('task')}" for f in failures]
        summary = f"{len(failures)} failure(s): " + ", ".join(names)
    return {
        "incident_id": new_incident_id(tag),
        "detected_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "source": source,
        "trigger_ref": trigger_ref,     # dq run_id or job run id, used to avoid double handling
        "base_ref": base_ref,
        "summary": summary,
        "failures": failures,
    }


def latest_dq_failures() -> tuple[str, list[dict]] | None:
    rows = dbx.query(f"""
        SELECT run_id, check_name, table_name, severity, status, message, observed
        FROM {C.DQ_RESULTS}
        WHERE run_id = (SELECT max_by(run_id, check_ts) FROM {C.DQ_RESULTS})
          AND status <> 'pass'""")
    if not rows:
        return None
    fails = [{"kind": "check", **{k: v for k, v in r.items() if k != "run_id"}} for r in rows]
    return rows[0]["run_id"], fails


def latest_job_failure(target: str = C.BUNDLE_TARGET) -> tuple[str, list[dict]] | None:
    for job in C.WATCHED_JOBS:
        for run in dbx.job_runs(job, limit=1):
            if run["target"] != target or run["result"] in ("SUCCESS", None, "RUNNING", "PENDING"):
                continue
            bad = [t for t in run["tasks"] if t["state"] not in ("SUCCESS", "EXCLUDED", "SKIPPED", None)]
            if bad:
                return str(run["job_run_id"]), [
                    {"kind": "job_task", "job": run["job"], "run_url": run["url"], "run_start": run["start"],
                     **t} for t in bad]
    return None


def save(incident: dict, path: Path | None = None) -> Path:
    path = path or C.DATA_DIR / "incidents" / f"{incident['incident_id']}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(incident, indent=2, default=str))
    return path


def resolve(path: str | Path) -> Path:
    """The incident file as given, else relative to oncall/ (where `oncall seed` prints it from)."""
    p = Path(path)
    for cand in (p, C.ONCALL_DIR / p, C.DATA_DIR / "incidents" / p.name):
        if cand.is_file():
            return cand
    raise FileNotFoundError(f"No incident file {path!s} (tried as given, under oncall/, and in {C.DATA_DIR / 'incidents'})")


def load(path: str | Path) -> dict:
    inc = json.loads(resolve(path).read_text())
    # A fixture can be replayed many times; give each replay its own id.
    inc["incident_id"] = new_incident_id(inc.get("incident_id", "").split("-")[-1])
    inc["detected_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    return inc
