# Beacon walkthrough and demo script

About 15 minutes. The order follows the data, then the agents. Each section has what to say, what to show, and the question you are most likely to get.

## 0. Before you start (10 minutes ahead)

- Wake the warehouse: run any query in the SQL editor. The first one after auto-stop takes about 10 seconds.
- Start the stream so rows are already flowing: `databricks bundle run beacon_stream_demo -t dev --no-wait`. Serverless takes 1 to 2 minutes to start before the first rows land. It stops itself after 30 minutes.
- Left terminal: `cd oncall && uv run python ../demo/stream_watch.py --symbol-like "BINANCE%"`. Right: the Databricks SQL editor with `SELECT count(*) FROM beacon.bronze.quotes_raw WHERE trade_ts::date = current_date()`.
- Pre-seed the agent incident: `cd oncall && uv run oncall seed gdp_threshold` (about 30 seconds). Always run the agent with `ONCALL_PUSH=0`.
- Backup: `demo/recordings/stream_count.mp4` and the finished reports in `oncall/data/reports/`.

## 1. The one-sentence version (1 min)

Beacon is a lakehouse on Databricks. Python jobs pull market and macro data into bronze, dbt builds silver and gold, a quality job checks it every morning, and agents sit on top to diagnose failures, review code and answer questions through MCP.

Show: `docs/architecture/1_system_overview.png`.

## 2. Control plane: how it deploys (2 min)

- `databricks.yml` is a Declarative Automation Bundle. `databricks bundle deploy -t dev` creates every job in `resources/*.job.yml`. Dev pauses schedules, so deploying never runs anything by itself. Prod runs them.
- `beacon_daily` (weekdays 6 AM ET): ingest, then dbt, then quality. Each step starts when the last one finishes. dbt and quality use `run_if: ALL_DONE` so one broken source does not block the others.
- Show: `docs/architecture/3_jobs_and_schedules.png`.
- Likely question: why not one big job? Each step has its own retry and failure story, and `run_job_task` keeps them reusable.

## 3. Data plane, part one: batch ingest (2 min)

- Four steps every time: read the watermark, fetch what is newer, build a DataFrame with an explicit schema, MERGE on the natural key. Running it twice gives the same result, so retries are safe.
- Two things that did not fit the pattern: FRED revises old values (re-pull the last 400 days), and Tiingo rewrites all adjusted history after a dividend (re-pull that symbol).
- Show: `ingest/batch_fred.py`.
- Likely question: why MERGE and not append? Because the same key can arrive twice or change.

## 4. Data plane, part two: streaming (4 min, the live demo)

Say first: Finnhub trades arrive over a WebSocket. A consumer buffers them and writes a JSON file to a landing volume every 5 seconds (30 in the normal setup). Auto Loader reads new files into `beacon.bronze.quotes_raw`. The volume in the middle is the buffer, so either side can crash and restart without losing data.

Do: show both windows. Run the `count(*)` in the SQL editor, wait 15 seconds, run it again. The terminal shows the same number climbing with the rate and how long ago the last load was.

Then explain the three limits you ran into:
1. It is crypto in the demo because the ETF watchlist is silent outside US market hours.
2. Rows arrive in bursts every 10 to 15 seconds. Serverless rejects `trigger(processingTime=...)` with `INFINITE_STREAMING_TRIGGER_NOT_SUPPORTED`, so the job loops short `availableNow` batches instead.
3. The normal schedule is paused. Free Edition's quota is why it was market hours only. On a paid workspace you could make it continuous.

Likely questions: what happens if Auto Loader dies? The checkpoint remembers which files it has processed, so it resumes. Are duplicates possible? Finnhub has no trade id, so `stg_trades` dedupes on a hash of every field.

## 5. dbt: silver and gold (2 min)

- Bronze is raw and replayable. Silver is deduped and typed. Gold is modelled for a use case.
- Full rebuild versus incremental is a choice per table. `stg_markets` rebuilds every run because adjusted history changes. `stg_trades` and `mart_intraday_bars` are incremental because trades only grow.
- Hardest model: `int_macro_daily`, which forward-fills monthly and quarterly series onto a daily calendar. It computes the 3 and 12 month changes before the fill, otherwise the year-over-year number is wrong.
- 17 models and 86 tests. Descriptions are written into Unity Catalog as comments, which is what the agents and MCP read.
- Show: `docs/architecture/2_file_lineage.png`.
- Known gap if asked: macro values are dated by observation, so there is look-ahead bias for backtesting.

## 6. Observability and the agents (4 min)

Three agents, each with a narrow job:

1. **Data quality agent** (`agent/`). 12 SQL checks run first and cost nothing. Only when one fails does Claude get read-only tools to investigate, and it writes a root-cause report to `beacon.ops.dq_incidents`.
2. **GitHub review agent** (`.github/workflows/`). Claude reviews every push and PR against `review/checklist.md` and posts inline comments. It can only read and comment. Show a review on a PR.
3. **On-call agent** (`oncall/`). A failure goes in. A Diagnostician finds the cause, a Sandbox agent reproduces it in `beacon.sbx_<id>` shallow clones so production is never touched, a Dev agent writes the fix, code verifies it, and the handoff opens draft PRs. A person approves before anything is pushed.

Live: `ONCALL_PUSH=0 uv run oncall run data/incidents/<id>.json` in the left terminal and `uv run oncall warehouse` in the right one. The right one is a live feed of the SQL the agents run, labelled PROD READ, SANDBOX, DBT or PROD WRITE. PROD WRITE should never appear. The `gdp_threshold` run takes about 1.5 minutes.

Evidence to quote: guardrails 16 of 16 behave as expected, the eval run on 2 December met its bar, cost is about $0.20 of LLM plus about $0.20 of warehouse per incident.

Likely questions: what stops it writing to prod? Code guardrails, not prompts: a SQL check, a file path check, a diff check for deleted tests, and an approval gate. What went wrong? The approval setting was read at the wrong time and the first demo opened four real draft PRs. Why sequential and not a supervisor? It cannot fix what it has not reproduced.

## 7. MCP (1 min)

`mcp/` is a read-only server with four tools: `list_tables`, `describe_table`, `sample_rows`, `run_query`. It accepts one SELECT, refuses writes, `secret()`, `http_request()` and `ai_*()`. It runs with the `.env` token, so a service principal with SELECT only is the next step.

## 8. What you learned (fill in from the interview)

Use the list in the README, then your own reflection.
