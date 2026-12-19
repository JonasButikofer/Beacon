"""beacon MCP server: read-only access to the Beacon warehouse (catalog `beacon` in Unity Catalog).

Tools: list_tables, describe_table, sample_rows, run_query. Table and column descriptions come from the
Unity Catalog comments that dbt writes from dbt/models/**/_*.yml, so documenting a model there is what
makes it show up here.
"""
from __future__ import annotations

import functools
import json
import logging
from typing import Literal

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations

from . import warehouse as wh
from .policy import sql_problem, table_ref

MAX_ROWS = 500

INSTRUCTIONS = """\
Beacon is a market and macro data warehouse on Databricks (catalog `beacon`). It tracks 9 ETFs
(SPY, QQQ, DIA, IWM, XLF, XLE, XLK, XLU, TLT), the ~200 companies held by the sector ETFs, and
8 FRED macro series (CPIAUCSL, UNRATE, FEDFUNDS, DGS10, DGS2, T10Y2Y, GDP, UMCSENT).

Schemas: gold (dims and marts, start here), silver (cleaned staging and intermediate models),
bronze (raw API loads), ops (data-quality results and incidents).

Useful gold tables:
- mart_market_daily: one row per ETF per trading day (symbol, obs_date): returns, 50/200-day SMAs,
  cross_signal, 20-day volatility, drawdown.
- mart_macro_market_signals: ETF returns next to the macro backdrop (cpi_yoy_pct, unrate, fedfunds,
  dgs10, t10y2y, curve_inverted, fed_regime, inflation_trend) and fwd_21d_return.
- mart_sector_relative_strength: sector/size/bond ETFs vs SPY over 1/3/6 months, ranked.
- mart_drilldown_relative_strength + dim_symbol_hierarchy: SPY -> sector ETF -> company drill-down.
  Read ranks from a date where children_reporting = children_priced.
- mart_company_daily, dim_company: the same daily indicators for the companies.
- mart_intraday_bars: 1- and 5-minute bars from live trades (only on days the stream ran).
- dim_symbol, dim_indicator, dim_date: metadata; dim_date.is_trading_day for calendars.

Join on symbol and obs_date (date_day in dim_date). Dates are US market dates. Macro values are as of
the observation date, not the release date, so they lead the real publication by weeks.

Call describe_table before writing a query against a table you haven't seen: every column has a
description. Only single read-only statements run; results are capped at 500 rows, so aggregate in SQL.
"""

mcp = MCPServer(name="beacon", title="Beacon warehouse", instructions=INSTRUCTIONS)

READ_ONLY = ToolAnnotations(read_only_hint=True, destructive_hint=False, idempotent_hint=True,
                            open_world_hint=False)

# The connector logs every HTTP round trip at INFO; stdio servers log to stderr, so keep it to warnings.
logging.getLogger("databricks").setLevel(logging.WARNING)


def _tool(fn):
    """Register a read-only tool. Its result goes out as compact JSON, and a refusal or SQL error
    (ValueError / RuntimeError) reaches the model with its message so it can fix the query. Any other
    exception stays a crash, whose text the SDK keeps on the server."""
    @functools.wraps(fn)
    def run(*args, **kwargs) -> str:
        try:
            out = fn(*args, **kwargs)
        except (ValueError, RuntimeError) as e:
            raise ToolError(str(e)) from e
        return json.dumps(out, separators=(",", ":"), default=str)
    run.__annotations__ = {**fn.__annotations__, "return": str}
    return mcp.tool(annotations=READ_ONLY)(run)


@_tool
def list_tables(schema: Literal["gold", "silver", "bronze", "ops"] = "gold") -> dict:
    """List the tables in one beacon schema with what each one is for. Start with gold."""
    res = wh.fetch(
        "select table_name, table_type, comment, last_altered from beacon.information_schema.tables "
        "where table_schema = :schema order by table_name",
        {"schema": schema}, max_rows=MAX_ROWS)
    return {"schema": f"beacon.{schema}", "tables": wh.records(res)}


@_tool
def describe_table(table: str) -> dict:
    """Columns, types and descriptions of one table, plus its row count and when it was last rebuilt.
    `table` is `mart_market_daily` (gold is assumed) or `<schema>.<table>`."""
    schema, name = table_ref(table)
    meta = wh.records(wh.fetch(
        "select comment, table_type, last_altered from beacon.information_schema.tables "
        "where table_schema = :schema and table_name = :name", {"schema": schema, "name": name}))
    if not meta:
        raise ValueError(f"beacon.{schema}.{name} does not exist. Call list_tables to see what does.")
    cols = wh.records(wh.fetch(
        "select column_name, full_data_type as data_type, comment from beacon.information_schema.columns "
        "where table_schema = :schema and table_name = :name order by ordinal_position",
        {"schema": schema, "name": name}, max_rows=MAX_ROWS))
    count = wh.fetch(f"select count(*) as n from beacon.{schema}.{name}")["rows"][0][0]
    return {"table": f"beacon.{schema}.{name}", **meta[0], "row_count": count, "columns": cols}


@_tool
def sample_rows(table: str, limit: int = 10) -> dict:
    """A few rows of one table, newest first when it has an obs_date / date_day / bar_start column.
    `table` is `mart_market_daily` (gold is assumed) or `<schema>.<table>`."""
    schema, name = table_ref(table)
    limit = max(1, min(int(limit), 50))
    cols = {r["column_name"] for r in wh.records(wh.fetch(
        "select column_name from beacon.information_schema.columns "
        "where table_schema = :schema and table_name = :name", {"schema": schema, "name": name},
        max_rows=MAX_ROWS))}
    if not cols:
        raise ValueError(f"beacon.{schema}.{name} does not exist. Call list_tables to see what does.")
    order = next((c for c in ("obs_date", "date_day", "bar_start", "as_of_date") if c in cols), None)
    order_by = f" order by {order} desc" if order else ""
    return wh.fetch(f"select * from beacon.{schema}.{name}{order_by} limit {limit}", max_rows=limit)


@_tool
def run_query(sql: str, max_rows: int = 200) -> dict:
    """Run one read-only SQL statement (SELECT / WITH / DESCRIBE / SHOW / EXPLAIN) on the Beacon
    warehouse. Use fully qualified names (beacon.gold.mart_market_daily). Returns at most `max_rows`
    rows (cap 500); a `truncated` key means there were more."""
    problem = sql_problem(sql)
    if problem:
        raise ValueError(problem)
    return wh.fetch(sql.strip().rstrip(";"), max_rows=max(1, min(int(max_rows), MAX_ROWS)))


def main() -> None:
    mcp.run("stdio")
