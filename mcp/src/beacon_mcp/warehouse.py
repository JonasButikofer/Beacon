"""SQL warehouse access, using the same .env variables as oncall/ and dbt/ (DATABRICKS_HOST,
DATABRICKS_TOKEN, DATABRICKS_HTTP_PATH)."""
from __future__ import annotations

import datetime as dt
import decimal
import os
import re
from functools import lru_cache
from pathlib import Path

from databricks import sql as dbsql
from databricks.sql.exc import ServerOperationError
from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parents[3]
load_dotenv(REPO_ROOT / ".env")
load_dotenv(REPO_ROOT / "mcp" / ".env")

_SECRET_RE = re.compile(r"(dapi[0-9a-f]{20,}|sk-ant-[A-Za-z0-9_\-]{10,}|gh[opsu]_[A-Za-z0-9]{20,})")


def scrub(text: str) -> str:
    return _SECRET_RE.sub("<redacted>", text)


@lru_cache(maxsize=1)
def _conn():
    missing = [k for k in ("DATABRICKS_HOST", "DATABRICKS_TOKEN", "DATABRICKS_HTTP_PATH") if not os.environ.get(k)]
    if missing:
        raise RuntimeError(f"Missing {', '.join(missing)}: set them in {REPO_ROOT / '.env'}.")
    return dbsql.connect(
        server_hostname=os.environ["DATABRICKS_HOST"].replace("https://", "").rstrip("/"),
        http_path=os.environ["DATABRICKS_HTTP_PATH"],
        access_token=os.environ["DATABRICKS_TOKEN"],
        # Same as oncall/ and agent/run_checks.py: dates mean US market time.
        session_configuration={"TIMEZONE": "America/New_York"},
        user_agent_entry="beacon-mcp",
    )


def _jsonable(v):
    if isinstance(v, decimal.Decimal):
        return float(v)
    if isinstance(v, (dt.date, dt.datetime, dt.time)):
        return v.isoformat()
    if isinstance(v, bytes):
        return v.hex()
    if isinstance(v, (list, tuple)):
        return [_jsonable(x) for x in v]
    if isinstance(v, dict):
        return {k: _jsonable(x) for k, x in v.items()}
    return v


def _run(statement: str, params: dict | None, max_rows: int) -> dict:
    with _conn().cursor() as cur:
        cur.execute(statement, params)
        if cur.description is None:
            return {"columns": [], "rows": [], "row_count": 0}
        cols = [d[0] for d in cur.description]
        rows = cur.fetchmany(max_rows + 1)
    truncated = len(rows) > max_rows
    rows = [[_jsonable(v) for v in r] for r in rows[:max_rows]]
    out = {"columns": cols, "rows": rows, "row_count": len(rows)}
    if truncated:
        out["truncated"] = f"more than {max_rows} rows; aggregate or filter in SQL"
    return out


def fetch(statement: str, params: dict | None = None, max_rows: int = 200) -> dict:
    """Run a statement the caller has already vetted. Reconnects once if the session has gone stale
    (the warehouse auto-stops); a SQL error is raised as-is."""
    try:
        return _run(statement, params, max_rows)
    except ServerOperationError as e:
        raise ValueError(scrub(str(e))[:2000]) from None
    except Exception:
        _conn.cache_clear()
        try:
            return _run(statement, params, max_rows)
        except ServerOperationError as e:
            raise ValueError(scrub(str(e))[:2000]) from None


def records(result: dict) -> list[dict]:
    return [dict(zip(result["columns"], r)) for r in result["rows"]]
