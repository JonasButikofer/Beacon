# How to run beacon-oncall

![Run flow](../docs/architecture/4_oncall_run_flow.png)

Diagram source (Lucid): https://lucid.app/lucidchart/3e58a25f-1834-4c05-8f6a-a22289a3f63f/edit

All commands run from `oncall/`.

## 1. Setup (once)

Needs `DATABRICKS_HOST`, `DATABRICKS_TOKEN`, `DATABRICKS_HTTP_PATH` in the repo `.env`, plus `ANTHROPIC_API_KEY` (falls back to the Databricks secret `beacon/anthropic_api_key`). PRs need the `gh` CLI.

```bash
uv sync
uv run oncall index-code       # embed warehouse code at master
uv run oncall install-hooks    # re-embed on every master commit
```

## 2. Agentic system (failure → tested draft PRs)

```bash
uv run oncall seed list                        # demo seeds: divide_by_zero, gdp_threshold, renamed_column
uv run oncall seed divide_by_zero              # re-break a real bug, writes data/incidents/<id>.json
uv run oncall run data/incidents/<id>.json     # run the graph on it
```

Other triggers:
- `uv run oncall run --latest`: handle the newest real failure now.
- `uv run oncall watch`: poll `ops.dq_results` and jobs every 5 min.

Output: one draft PR per tested fix, `data/reports/<id>.md`, a row in `beacon.ops.oncall_incidents`, and the fix saved to Chroma.

Switches (env vars):
- `ONCALL_PUSH=0`: keep fix branches local.
- `ONCALL_CONFIRM=1`: pause before pushing; continue with `uv run oncall resume <id> --approve` (or `--reject`).
- `ONCALL_KEEP_SANDBOX=1`: keep the `beacon.sbx_<id>` schema.

## 3. Non-agentic system (past fixes → recommendation)

```bash
uv run oncall ingest-fix demo/fixes/*                   # LLM 1: write-ups → fix records in Chroma
uv run oncall index-code --ref seed/renamed-column      # optional: index another code version
uv run oncall recommend --file error.txt --show-context # LLM 2: recommend a fix
uv run oncall app                                       # same, in Gradio at http://127.0.0.1:7860
```

## Handy

- `uv run oncall memory list` / `uv run oncall memory search "<text>"`: inspect stored fixes.
- Details on how each part works: [README.md](README.md).
