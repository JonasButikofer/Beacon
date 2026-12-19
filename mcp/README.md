# beacon-mcp

A read-only [MCP](https://modelcontextprotocol.io) server for the Beacon warehouse, so Claude (or any MCP
client) can look up and query `beacon.gold` and the other schemas directly.

| Tool | What it does |
|---|---|
| `list_tables(schema="gold")` | Tables in `gold`, `silver`, `bronze` or `ops`, with each table's description |
| `describe_table(table)` | Columns, types and descriptions, row count, last rebuild time |
| `sample_rows(table, limit=10)` | Newest rows of a table (max 50) |
| `run_query(sql, max_rows=200)` | One read-only statement, at most 500 rows back |

Descriptions are the Unity Catalog comments that dbt writes from `dbt/models/**/_*.yml`
(`persist_docs`). To improve what the model sees about a table, document it there and run `dbt build`.

## Guardrails

- Only one `SELECT` / `WITH` / `DESCRIBE` / `SHOW` / `EXPLAIN` statement, no write keyword anywhere
  (same check as `oncall/beacon_oncall/policy.py`).
- `secret()`, `try_secret()`, `http_request()`, `read_files()` and `ai_*()` are refused: they would
  leak the `beacon` secret scope, reach the network, read raw volumes, or spend money.
- `describe_table` / `sample_rows` only accept tables in the four beacon schemas.
- It runs with the token in `.env`, so the warehouse's own permissions are the outer limit. A
  service principal with `SELECT` on `beacon` only would make read-only a property of the account,
  not just of this code.

## Run it

Credentials come from the repo-root `.env` (`DATABRICKS_HOST`, `DATABRICKS_TOKEN`,
`DATABRICKS_HTTP_PATH`), the same ones `oncall/` and dbt use.

- **Claude Code**: `.mcp.json` at the repo root registers it as `beacon`. Open Claude Code in the repo
  and approve the server when asked; `/mcp` shows its status.
- **Claude Desktop** or another client: command `uv`, args
  `["run", "--quiet", "--directory", "C:/code/beacon/mcp", "beacon-mcp"]`.
- **By hand**: `uv run --directory mcp beacon-mcp` (speaks MCP on stdin/stdout).

The first query after the warehouse auto-stops takes ~10 s while it wakes up.

```bash
cd mcp && uv run pytest     # SQL guard and table-name tests, no warehouse needed
```
