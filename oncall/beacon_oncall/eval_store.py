"""Eval results in Databricks: schema `beacon.oncall_eval`, separate from the warehouse itself.

Nothing in the pipeline reads it: no dbt model, no data-quality check, no agent tool. Only `oncall eval`
writes to it (code, not an LLM), so it can be queried and charted next to the rest of the lakehouse
without becoming part of it.

  runs         one row per eval run: the bar, the result on each bar line, totals, models, code version
  trials       one row per trial: correctness, LLM cost and tokens, time per graph node, warehouse cost
  agent_calls  one row per agent per trial: model, provider, calls, tools, tokens, cost, time

Publishing a run deletes its old rows first, so re-scoring and re-publishing is safe.

Warehouse cost per trial is an estimate. Billing is only hourly, so each trial's statements are read
from the warehouse's query history. The warehouse bills while it's up, not per statement, so each
statement counts from its start until the warehouse's auto-stop delay after it ends (covering an agent
thinking between queries), intervals are merged (dbt runs statements in parallel) and capped at the
trial's window, then priced at WAREHOUSE_DBU_PER_HOUR x the list price. Start-up time isn't included.
"""
from __future__ import annotations

import json
import os
import statistics
from datetime import datetime, timedelta, timezone

from . import config as C
from . import dbx

SCHEMA = f"{C.CATALOG}.oncall_eval"
WAREHOUSE_DBU_PER_HOUR = 4.0           # 2X-Small serverless SQL warehouse
WAREHOUSE_SKU = "PREMIUM_SERVERLESS_SQL_COMPUTE_US_WEST_OREGON"

DDL = [
    f"CREATE SCHEMA IF NOT EXISTS {SCHEMA} COMMENT 'Evaluation results of the oncall agents (oncall/, "
    f"`oncall eval`). Separate from the warehouse: nothing in the pipeline reads it, and only eval code writes it.'",
    f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.runs (
        run_id STRING COMMENT 'oncall eval run id (folder under oncall/data/eval)',
        started_at TIMESTAMP, published_at TIMESTAMP,
        code_commit STRING COMMENT 'git commit of the agents when the run started (null for older runs)',
        seeds ARRAY<STRING>, trials_per_seed INT, systems ARRAY<STRING>,
        memory STRING COMMENT 'engineer = engineer write-ups only; none = empty fix memory',
        models MAP<STRING, STRING> COMMENT 'agent -> model',
        bar MAP<STRING, DOUBLE> COMMENT 'the good-enough bar, set before results',
        root_cause_rate DOUBLE, tested_fix_rate DOUBLE, wrong_fixes_passed INT,
        mean_llm_cost_usd DOUBLE, mean_total_cost_est_usd DOUBLE, median_minutes DOUBLE,
        meets_bar BOOLEAN COMMENT 'agentic trials met every line of the bar',
        trials_ok INT, trials_errored INT,
        llm_cost_usd DOUBLE, warehouse_cost_est_usd DOUBLE)
        COMMENT 'One row per oncall eval run.'""",
    f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.trials (
        run_id STRING, incident_id STRING, seed STRING,
        system STRING COMMENT 'agentic (Phase 2) or rag (Phase 1)',
        trial INT, started_at TIMESTAMP,
        errored BOOLEAN COMMENT 'crashed (API error etc.); left out of the rates', error_text STRING,
        root_cause_ok BOOLEAN,
        fix_ok BOOLEAN COMMENT 'agentic: a correct fix passed verify. rag: the text proposes the correct fix (untested)',
        wrong_fix_passed INT COMMENT 'agentic: fixes that passed verify but are wrong (bar: 0)',
        right_fix_rejected INT COMMENT 'agentic: correct fixes verify failed (points at the test harness)',
        reproduced BOOLEAN, candidates INT, candidates_passed INT, dev_rounds INT,
        model_calls INT, tool_calls INT, input_tokens BIGINT, output_tokens BIGINT,
        llm_cost_usd DOUBLE, seconds DOUBLE COMMENT 'incident to report, excluding the code re-index',
        seconds_by_node MAP<STRING, DOUBLE>,
        warehouse_statements INT,
        warehouse_busy_seconds DOUBLE COMMENT 'time statements were running (merged intervals) in the trial window',
        warehouse_up_seconds DOUBLE COMMENT 'busy time plus idle time after each statement until auto-stop, within the window',
        warehouse_cost_est_usd DOUBLE COMMENT 'up seconds x DBU/h x list price; excludes start-up',
        total_cost_est_usd DOUBLE,
        fix_type STRING, confidence STRING,
        root_cause STRING COMMENT 'the diagnosis (agentic) or the recommendation (rag), for audit',
        trace_name STRING COMMENT 'LangSmith run name in project beacon-oncall')
        COMMENT 'One row per oncall eval trial.'""",
    f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.agent_calls (
        run_id STRING, incident_id STRING, seed STRING, system STRING,
        agent STRING, model STRING, provider STRING,
        model_calls INT, tool_calls INT, tool_names ARRAY<STRING>,
        input_tokens BIGINT, output_tokens BIGINT, cost_usd DOUBLE, seconds DOUBLE,
        hit_call_limit BOOLEAN)
        COMMENT 'One row per agent (or LLM call) per oncall eval trial.'""",
]


def _provider(model: str) -> str:
    m = (model or "").lower()
    return ("anthropic" if m.startswith("claude") else "openai" if m.startswith(("gpt", "o1", "o3", "o4"))
            else "google" if m.startswith("gemini") else m.split("-")[0] or "unknown")


def _ts(iso: str | None) -> datetime | None:
    return datetime.fromisoformat(iso.replace("Z", "+00:00")) if iso else None


# --- warehouse time per trial -------------------------------------------------------------

def _statements(start: datetime, end: datetime) -> list:
    """All of your statements on the warehouse in [start, end], following pages. One call for a whole run:
    the query history API is slow per request, so asking once per trial took ~1 minute per trial."""
    from databricks.sdk.service.sql import QueryFilter, TimeRange
    w = dbx.workspace()
    warehouse = os.environ["DATABRICKS_HTTP_PATH"].rstrip("/").rsplit("/", 1)[-1]
    me = int(w.current_user.me().id)
    flt = QueryFilter(warehouse_ids=[warehouse], user_ids=[me],
                      query_start_time_range=TimeRange(start_time_ms=int(start.timestamp() * 1000),
                                                       end_time_ms=int(end.timestamp() * 1000)))
    out, token = [], None
    while True:
        resp = w.query_history.list(filter_by=None if token else flt, page_token=token, max_results=1000)
        out += resp.res or []
        token = resp.next_page_token if resp.has_next_page else None
        if not token:
            return out


def _busy_seconds(stmts: list, keep_up_ms: int = 0, cap_ms: int | None = None) -> float:
    """Merged time covered by the statements. With keep_up_ms, each statement also covers the idle time
    after it until auto-stop, which is what the warehouse bills for, capped at cap_ms (the window's end)."""
    spans = sorted((q.query_start_time_ms,
                    min((q.query_end_time_ms or q.query_start_time_ms) + keep_up_ms, cap_ms or 1 << 62))
                   for q in stmts if q.query_start_time_ms)
    total, cur_s, cur_e = 0, None, None
    for s, e in spans:
        if cur_e is None or s > cur_e:
            if cur_e is not None:
                total += cur_e - cur_s
            cur_s, cur_e = s, e
        else:
            cur_e = max(cur_e, e)
    if cur_e is not None:
        total += cur_e - cur_s
    return total / 1000


def _usd_per_dbu() -> float:
    rows = dbx.query(f"SELECT pricing.default AS p FROM system.billing.list_prices WHERE sku_name = "
                     f"'{WAREHOUSE_SKU}' AND price_end_time IS NULL")
    return float(rows[0]["p"]) if rows else 0.70


def Sandbox_schema(incident_id: str) -> str:
    """The sandbox schema name a trial's incident gets (same rule as sandbox.env.Sandbox)."""
    import re
    return C.SANDBOX_SCHEMA_PREFIX + re.sub(r"[^a-z0-9]", "_", incident_id.lower())[-24:]


def _auto_stop_ms() -> int:
    warehouse = os.environ["DATABRICKS_HTTP_PATH"].rstrip("/").rsplit("/", 1)[-1]
    return int((dbx.workspace().warehouses.get(warehouse).auto_stop_mins or 1) * 60_000)


def warehouse_usage(results: list[dict]) -> dict[str, dict]:
    """incident_id -> {statements, busy_seconds, up_seconds}. Each trial's window runs from its start to the
    next trial's start (trials run one at a time), capped at its own duration + 2 minutes.
    busy = time a statement was running; up = busy plus the idle time after each statement until auto-stop
    (the warehouse bills while it's up, e.g. while an agent thinks between queries)."""
    timed = sorted((r for r in results if r.get("started_at")), key=lambda r: r["started_at"])
    if not timed:
        return {}
    # The RAG recommender never queries the warehouse (git + local Chroma only), so it gets zero instead of
    # whatever else ran in its window (e.g. the next seed being re-broken).
    zero = {r["incident_id"]: {"statements": 0, "busy_seconds": 0.0, "up_seconds": 0.0}
            for r in timed if r["system"] != "agentic"}
    windows = []
    for i, r in enumerate(timed):
        start = _ts(r["started_at"])
        end = start + timedelta(seconds=(r.get("seconds") or 0) + 120)
        if i + 1 < len(timed):
            end = min(end, _ts(timed[i + 1]["started_at"]))
        windows.append((r["incident_id"], int(start.timestamp() * 1000), int(end.timestamp() * 1000)))
    try:
        keep_up = _auto_stop_ms()
        allst = _statements(_ts(timed[0]["started_at"]), datetime.fromtimestamp(windows[-1][2] / 1000, timezone.utc))
    except Exception as e:              # query history is kept ~30 days; older runs get no warehouse figure
        return {iid: {"statements": None, "busy_seconds": None, "up_seconds": None, "error": str(e)}
                for iid, _, _ in windows}
    out = {}
    for iid, s, e in windows:
        # A statement on some other sandbox (a seed being re-broken, another incident) isn't this trial's.
        own = Sandbox_schema(iid)
        st = [q for q in allst if q.query_start_time_ms and s <= q.query_start_time_ms < e
              and (C.SANDBOX_SCHEMA_PREFIX not in (q.query_text or "").lower() or own in (q.query_text or "").lower())]
        out[iid] = zero.get(iid) or {"statements": len(st), "busy_seconds": round(_busy_seconds(st), 1),
                                     "up_seconds": round(_busy_seconds(st, keep_up, e), 1)}
    return out


# --- publish ---------------------------------------------------------------------------------

def _insert(table: str, rows: list[dict]) -> None:
    """Insert all rows in one statement: the rows go in as a single JSON parameter and are unpacked with
    from_json against the table's own column types."""
    if not rows:
        return
    cat, sch, tbl = table.split(".")
    types = {r["column_name"]: r["full_data_type"] for r in dbx.execute(
        f"SELECT column_name, full_data_type FROM {cat}.information_schema.columns "
        f"WHERE table_schema = :s AND table_name = :t ORDER BY ordinal_position", {"s": sch, "t": tbl})}
    cols = list(rows[0])
    struct = ", ".join(f"`{c}`: {types[c]}" for c in cols)
    dbx.execute(f"INSERT INTO {table} ({', '.join(cols)}) "
                f"SELECT r.* FROM (SELECT explode(from_json(:rows, 'array<struct<{struct}>>')) AS r)",
                {"rows": json.dumps(rows, default=lambda o: o.isoformat() if isinstance(o, datetime) else str(o))})


def publish(run_id: str) -> dict:
    from .eval import BAR, EVAL_DIR, score
    run_dir = EVAL_DIR / run_id
    meta = json.loads((run_dir / "meta.json").read_text())
    results = [json.loads(p.read_text(encoding="utf-8")) for p in sorted(run_dir.glob("*/*/result.json"))]
    # trial number from the folder name, e.g. agentic-2
    trial_n = {json.loads(p.read_text(encoding="utf-8"))["incident_id"]: int(p.parent.name.rsplit("-", 1)[1])
               for p in run_dir.glob("*/*/result.json")}

    for stmt in DDL:
        dbx.execute(stmt)
    wh = warehouse_usage(results)
    price = _usd_per_dbu()
    wh_cost = lambda secs: round(secs / 3600 * WAREHOUSE_DBU_PER_HOUR * price, 4) if secs is not None else None

    trials, calls = [], []
    for r in results:
        s = score(r)
        usage = r.get("usage") or []
        w = wh.get(r["incident_id"], {})
        llm = s["cost_usd"]
        wcost = wh_cost(w.get("up_seconds"))
        d = r.get("diagnosis") or {}
        trials.append({
            "run_id": run_id, "incident_id": r["incident_id"], "seed": r["seed"], "system": r["system"],
            "trial": trial_n.get(r["incident_id"]), "started_at": _ts(r.get("started_at")),
            "errored": s["error"], "error_text": (r.get("error") or "")[-2000:] or None,
            "root_cause_ok": s.get("root_cause"),
            "fix_ok": s.get("tested_fix") if r["system"] == "agentic" else s.get("fix_proposed_ok"),
            "wrong_fix_passed": s.get("wrong_passed"), "right_fix_rejected": s.get("false_fail"),
            "reproduced": s.get("reproduced"), "candidates": s.get("candidates"),
            "candidates_passed": s.get("passed"), "dev_rounds": s.get("dev_rounds"),
            "model_calls": sum(u.get("model_calls", 1) for u in usage),
            "tool_calls": sum(len(u.get("tool_calls", [])) for u in usage),
            "input_tokens": sum(u.get("input_tokens", 0) for u in usage),
            "output_tokens": sum(u.get("output_tokens", 0) for u in usage),
            "llm_cost_usd": llm, "seconds": s.get("seconds"), "seconds_by_node": s.get("seconds_by_node") or {},
            "warehouse_statements": w.get("statements"), "warehouse_busy_seconds": w.get("busy_seconds"),
            "warehouse_up_seconds": w.get("up_seconds"),
            "warehouse_cost_est_usd": wcost, "total_cost_est_usd": round(llm + (wcost or 0), 4),
            "fix_type": d.get("fix_type"), "confidence": d.get("confidence"),
            "root_cause": (d.get("root_cause") or r.get("recommendation") or "")[:8000] or None,
            "trace_name": r["incident_id"] if r["system"] == "agentic" else "recommend (Phase 1 RAG)",
        })
        for u in usage:
            calls.append({
                "run_id": run_id, "incident_id": r["incident_id"], "seed": r["seed"], "system": r["system"],
                "agent": u.get("agent") or ("recommender" if r["system"] == "rag" else "?"),
                "model": u.get("model"), "provider": _provider(u.get("model")),
                "model_calls": u.get("model_calls", 1), "tool_calls": len(u.get("tool_calls", [])),
                "tool_names": u.get("tool_calls", []), "input_tokens": u.get("input_tokens", 0),
                "output_tokens": u.get("output_tokens", 0), "cost_usd": u.get("cost_usd", 0),
                "seconds": u.get("seconds"), "hit_call_limit": bool(u.get("hit_call_limit")),
            })

    ok = [t for t in trials if not t["errored"]]
    ag = [t for t in ok if t["system"] == "agentic"]
    rate = lambda xs: round(sum(bool(x) for x in xs) / len(xs), 4) if xs else None
    run = {
        "run_id": run_id, "started_at": _ts(meta.get("started_at")),
        "published_at": datetime.now(timezone.utc), "code_commit": meta.get("code_commit"),
        "seeds": meta["seeds"], "trials_per_seed": meta["trials"], "systems": meta["systems"],
        "memory": meta["memory"], "models": meta["models"], "bar": {k: float(v) for k, v in BAR.items()},
        "root_cause_rate": rate([t["root_cause_ok"] for t in ag]),
        "tested_fix_rate": rate([t["fix_ok"] for t in ag]),
        "wrong_fixes_passed": sum(t["wrong_fix_passed"] or 0 for t in ag),
        "mean_llm_cost_usd": round(statistics.mean(t["llm_cost_usd"] for t in ag), 4) if ag else None,
        "mean_total_cost_est_usd": round(statistics.mean(t["total_cost_est_usd"] for t in ag), 4) if ag else None,
        "median_minutes": round(statistics.median(t["seconds"] for t in ag) / 60, 2) if ag else None,
        "trials_ok": len(ok), "trials_errored": len(trials) - len(ok),
        "llm_cost_usd": round(sum(t["llm_cost_usd"] for t in trials), 4),
        "warehouse_cost_est_usd": round(sum(t["warehouse_cost_est_usd"] or 0 for t in trials), 4),
    }
    run["meets_bar"] = bool(ag) and (run["root_cause_rate"] >= BAR["root_cause"]
                                     and run["tested_fix_rate"] >= BAR["tested_fix"]
                                     and run["wrong_fixes_passed"] <= BAR["wrong_passed"]
                                     and run["mean_llm_cost_usd"] <= BAR["cost_usd"]
                                     and run["median_minutes"] <= BAR["minutes"])

    for table in ("runs", "trials", "agent_calls"):
        dbx.execute(f"DELETE FROM {SCHEMA}.{table} WHERE run_id = :r", {"r": run_id})
    _insert(f"{SCHEMA}.runs", [run])
    _insert(f"{SCHEMA}.trials", trials)
    _insert(f"{SCHEMA}.agent_calls", calls)
    return {"run": run, "trials": len(trials), "agent_calls": len(calls), "usd_per_dbu": price}
