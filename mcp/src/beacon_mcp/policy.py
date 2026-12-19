"""What SQL the MCP server will run: one read-only statement on the beacon catalog.

The keyword check is the same as oncall/beacon_oncall/policy.py (`sql_problem`), kept as a copy so this
server doesn't pull in oncall's LangChain/dbt dependencies. Change both together.

On top of it, this server refuses the SQL functions that reach outside the tables:
`secret()` / `try_secret()` would hand the warehouse's API keys to whoever is asking, `http_request()`
calls out to the network, `read_files()` reads raw volume files, and `ai_query()` / `ai_*` spend money.
"""
from __future__ import annotations

import re

SCHEMAS = ("gold", "silver", "bronze", "ops")

_READ_START = re.compile(r"^\s*(select|with|describe|show|explain)\b", re.I)
_WRITE = re.compile(
    r"\b(insert|update|delete|merge|drop|create|alter|truncate|grant|revoke|undrop|msck|optimize|vacuum"
    r"|copy\s+into|refresh\s+(table|materialized|streaming|foreign)|restore\s+table|replace\s+table)\b", re.I)
_FUNCS = re.compile(r"\b(secret|try_secret|http_request|read_files|ai_\w+)\s*\(", re.I)
_STRINGS = re.compile(r"'(?:[^'\\]|\\.)*'|\"(?:[^\"\\]|\\.)*\"")
_COMMENTS = re.compile(r"--[^\n]*|/\*.*?\*/", re.S)
_IDENT = re.compile(r"^[a-z_][a-z0-9_]*$")


def sql_problem(statement: str) -> str | None:
    """Why this statement isn't allowed, or None if it's a single read-only query."""
    s = _COMMENTS.sub(" ", statement).strip().rstrip(";")
    bare = _STRINGS.sub("''", s)              # a word inside a string literal is data, not a command
    if ";" in bare:
        return "Only one statement is allowed."
    if not _READ_START.match(bare):
        return "Only SELECT / WITH / DESCRIBE / SHOW / EXPLAIN queries are allowed."
    m = _WRITE.search(bare)
    if m:
        return f"Read-only access: `{m.group(0).upper()}` is not allowed."
    m = _FUNCS.search(bare)
    if m:
        return f"`{m.group(1).lower()}()` is not allowed through this server."
    return None


def table_ref(name: str, default_schema: str = "gold") -> tuple[str, str]:
    """`mart_market_daily`, `gold.mart_market_daily` or `beacon.gold.mart_market_daily` -> (schema, table).

    The result is safe to put in SQL as an identifier: lower-case letters, digits and underscores only.
    """
    parts = name.strip().strip("`").lower().split(".")
    if len(parts) == 3 and parts[0] == "beacon":
        parts = parts[1:]
    if len(parts) == 1:
        parts = [default_schema, parts[0]]
    if len(parts) != 2:
        raise ValueError(f"`{name}` is not a beacon table. Use <table> or <schema>.<table>.")
    schema, table = parts
    if schema not in SCHEMAS:
        raise ValueError(f"Schema `{schema}` is not exposed. Use one of: {', '.join(SCHEMAS)}.")
    if not _IDENT.match(table):
        raise ValueError(f"`{table}` is not a valid table name.")
    return schema, table
