# Beacon architecture guide

How every file in this repo fits together, where to start reading, and the data engineering ideas behind each piece.

**Diagrams:** [Lucidchart source](https://lucid.app/lucidchart/ff750348-2eab-4c6b-9c79-674088ff002c/edit) (3 pages). The PNGs below are exports of it. To update one, edit it in Lucid, export the page as PNG, and replace the file in [docs/architecture/](architecture/).

---

## 1. The big picture

![System overview](architecture/1_system_overview.png)

Beacon is a small **lakehouse** on Databricks. In one sentence:

> Python jobs pull market and macro data from three APIs into **bronze** tables, dbt turns bronze into cleaned **silver** and analysis-ready **gold** tables, a data quality job checks the result every morning, and everything is defined in Git and deployed as a Databricks Asset Bundle.

It has three planes:

| Plane | What it is | Where it lives |
|---|---|---|
| **Control plane** | Code, config, deployment, secrets, CI | `databricks.yml`, `resources/`, `.github/`, `review/`, `sql/`, `dataview.yml` |
| **Data plane** | The data moving from APIs to gold | `ingest/` (Python), `dbt/` (SQL) and Unity Catalog catalog `beacon` |
| **Observability plane** | Checks that the data plane worked | `agent/` and schema `beacon.ops` |

A normal weekday:

1. **6:00 AM ET**: the `beacon_daily` job starts.
2. **Ingest**: three Python tasks run in parallel and MERGE or overwrite into `beacon.bronze`.
3. **dbt build**: seeds, snapshot, staging, intermediate and marts are built and tested into `beacon.silver` and `beacon.gold`.
4. **Data quality**: 12 rule-based checks write to `beacon.ops.dq_results`. If anything fails, a Claude agent investigates with read-only tools, writes a report to `beacon.ops.dq_incidents`, and the job emails you.

---

## 2. Where to begin: a reading order

Read in this order. Each step builds on the one before, and it follows the path the data takes.

| # | Read | Why | Time |
|---|---|---|---|
| 1 | [README.md](../README.md) | The data inventory: which APIs, which bronze tables, which models | 10 min |
| 2 | [databricks.yml](../databricks.yml), then [resources/beacon_daily.job.yml](../resources/beacon_daily.job.yml) | The entry point. This is what actually runs and in what order | 10 min |
| 3 | [sql/Catalog_setup.sql](../sql/Catalog_setup.sql), [sql/Volume_creation.sql](../sql/Volume_creation.sql), [sql/Tiingo_bronze_tables.sql](../sql/Tiingo_bronze_tables.sql) | The storage layout: catalog, schemas, volumes, bronze table shapes | 5 min |
| 4 | [ingest/batch_fred.py](../ingest/batch_fred.py) | The simplest ingest. Learn the pattern here: watermark → fetch → DataFrame → MERGE | 10 min |
| 5 | [ingest/batch_tiingo_eod.py](../ingest/batch_tiingo_eod.py) | Same pattern plus a real-world problem: dividends and splits rewrite history | 10 min |
| 6 | [ingest/batch_tiingo_tickers.py](../ingest/batch_tiingo_tickers.py), [ingest/batch_tiingo_universe.py](../ingest/batch_tiingo_universe.py) | The other load pattern: full overwrite of small or slowly changing data | 5 min |
| 7 | [ingest/stream_finnhub_consumer.py](../ingest/stream_finnhub_consumer.py) → [ingest/stream_finnhub_autoloader.py](../ingest/stream_finnhub_autoloader.py) | Streaming: WebSocket → files in a volume → Auto Loader → Delta | 15 min |
| 8 | [dbt/dbt_project.yml](../dbt/dbt_project.yml), [dbt/macros/generate_schema_name.sql](../dbt/macros/generate_schema_name.sql), [dbt/models/staging/_sources.yml](../dbt/models/staging/_sources.yml) | How dbt is wired: which folder lands in which schema, where bronze is declared | 10 min |
| 9 | [dbt/models/staging/](../dbt/models/staging/) (`stg_markets`, `stg_macro`, `stg_trades`) | Silver: dedup, typing, light enrichment | 15 min |
| 10 | [dbt/models/intermediate/int_macro_daily.sql](../dbt/models/intermediate/int_macro_daily.sql) | The hardest SQL in the repo. Forward-filling monthly data to a daily grid | 20 min |
| 11 | [dbt/models/marts/](../dbt/models/marts/) (dims first, then marts) | Gold: the tables people query | 30 min |
| 12 | [agent/README.md](../agent/README.md), [agent/config.py](../agent/config.py), [agent/checks.py](../agent/checks.py), then [agent/diagnose.py](../agent/diagnose.py) | Observability: rule checks, then the LLM diagnosis loop | 30 min |
| 13 | [technical_decisions.md](../technical_decisions.md) | The *why* behind choices you saw in steps 4–12. It makes much more sense after the code | 10 min |
| 14 | [.github/workflows/claude-review-push.yml](../.github/workflows/claude-review-push.yml), [review/checklist.md](../review/checklist.md), [docs/code_review_agent_spec.md](code_review_agent_spec.md) | CI: how every push gets reviewed | 15 min |

About 3 hours end to end. If you only have 30 minutes, do steps 2, 4, 9 and 11 (`mart_market_daily.sql`).

---

## 3. File-level lineage

![File-level lineage](architecture/2_file_lineage.png)

Each row is one source, read left to right. A few connections to notice:

- **`dim_indicator` is a seed** (a CSV in the repo) that lands in gold but feeds *backwards* into silver (`stg_macro` joins it for labels). Seeds are reference data you own, not data you ingest.
- **`stg_markets` is the hub.** Four gold tables read it: `mart_market_daily`, `dim_date`, `dim_symbol` and `mart_sector_relative_strength`.
- **`dim_symbol` is built from three inputs**: `tickers_raw` (names), `tickers_universe` (currency) and `stg_markets` (first and last price date).
- **`mart_macro_market_signals` is gold built on gold**: it reads `mart_market_daily` plus `int_macro_daily`.
- **`news_raw` is a dead end**: ingest is disabled (the free Tiingo plan returns 403) and no dbt model reads it.
- **Streaming has two hops before bronze**: the consumer writes files and Auto Loader turns them into rows. The volume in between is the buffer that decouples them.

---

## 4. When things run

![Jobs and schedules](architecture/3_jobs_and_schedules.png)

| Job | Schedule (ET) | Does | File |
|---|---|---|---|
| `beacon_daily` | Mon–Fri 6:00 AM | ingest → dbt_build → data_quality | [beacon_daily.job.yml](../resources/beacon_daily.job.yml) |
| `beacon_batch` | started by `beacon_daily` | FRED, Tiingo EOD, Tiingo tickers in parallel | [beacon_batch.job.yml](../resources/beacon_batch.job.yml) |
| `beacon_quality` | started by `beacon_daily` | run_checks → diagnose | [beacon_quality.job.yml](../resources/beacon_quality.job.yml) |
| `beacon_universe_weekly` | Sun 5:00 AM | ~100k-symbol universe, full overwrite | [beacon_universe_weekly.job.yml](../resources/beacon_universe_weekly.job.yml) |
| `beacon_stream` | Mon–Fri 9:30 AM, **paused** | WebSocket consumer for 6.5 h, then a final Auto Loader sweep | [beacon_stream.job.yml](../resources/beacon_stream.job.yml) |
| `beacon_quotes_loader` | every 30 min 10:00–15:30, **paused** | Auto Loader catch-up during the session | [beacon_quotes_loader.job.yml](../resources/beacon_quotes_loader.job.yml) |

The intraday jobs are paused by default because they used about 75% of the Free Edition compute quota. They come back on with `databricks bundle deploy -t prod --var intraday_schedule=UNPAUSED` (also set `QUOTES_CHECK_ENABLED = True` in `agent/config.py`).

---

## 5. Layer by layer: how it works and the data engineering behind it

### 5.1 Setup: catalog, schemas, volumes, secrets

- **Unity Catalog** is a three-level namespace: `catalog.schema.table`. Everything is in catalog `beacon`, with one schema per medallion layer (`bronze`, `silver`, `gold`) plus `ops` for monitoring.
- **Volumes** (`beacon.bronze.quote_landing`, `beacon.bronze.checkpoints`) are governed folders for *files* rather than tables. Streaming needs one for raw JSON and one for Auto Loader's checkpoint.
- **Secrets** live in the Databricks secret scope `beacon` and are read with `dbutils.secrets.get("beacon", ...)`. They are never in code. Locally, `.env` (gitignored) supplies the dbt connection.
- [sql/](../sql/) is **one-time DDL**, not part of the pipeline. Bronze tables are actually created by the first PySpark write, so the DDL files are mostly the documented reference schema.

> **DE concept: medallion architecture.** Bronze is raw and replayable (what the API said). Silver is cleaned and conformed (one row per key, correct types). Gold is modeled for a use case (dimensions and marts). Each layer only reads the one before it, so you can rebuild any layer from the previous one.

### 5.2 Ingest (bronze)

Every batch script follows the same shape:

```
watermark = max(date) already in the table      # where did we leave off?
rows      = call the API from watermark onwards # fetch only what's new
df        = spark.createDataFrame(rows, schema) # explicit schema, no inference
MERGE INTO bronze USING df ON <natural key>     # insert new, update changed
```

Two load patterns are used on purpose:

| Pattern | Used by | Why |
|---|---|---|
| **Incremental MERGE on a natural key** | `macro_raw` (series_id, obs_date), `markets_raw` (symbol, obs_date), `news_raw` (article_id) | Large or growing history. Re-running inserts nothing new: the job is **idempotent** |
| **Full overwrite** | `tickers_raw` (9 rows), `tickers_universe` (~100k rows, weekly) | Small or slowly changing reference data. Simpler than MERGE, and history is kept elsewhere (`snap_tickers`) |
| **Append-only stream** | `quotes_raw` | Event data. Auto Loader's checkpoint guarantees each file is processed once; dedup happens later in `stg_trades` |

Real-world wrinkles the code handles:

- **Late revisions (FRED).** Economic data gets revised. `batch_fred.py` re-pulls the last 400 days every run and the MERGE only updates rows whose value changed. Bronze therefore holds the *latest vintage*, not the first print.
- **History rewrites (Tiingo).** A dividend or split changes every past `adj_close`. `batch_tiingo_eod.py` detects a corporate action in the new rows and re-pulls that symbol's full history.
- **"No data" versus "not allowed".** `batch_tiingo_news.py` raises on a 403 instead of silently logging "no new articles".

> **DE concept: idempotency.** A job is idempotent if running it twice gives the same result as running it once. That's what makes retries (`max_retries: 2`) and `run_if: ALL_DONE` safe: a failed or repeated run can never leave duplicates or a half-written table.

**Streaming path.** `stream_finnhub_consumer.py` holds a WebSocket open, buffers trades in memory, and flushes a JSON-lines file to the landing volume every 30 s or 500 messages. `stream_finnhub_autoloader.py` uses **Auto Loader** (`cloudFiles`) with `trigger(availableNow=True)`: it ingests every file not yet seen (tracked in the checkpoint), then exits. That's micro-batch streaming run on a schedule, which is cheaper than an always-on cluster.

> **DE concept: decoupling with a landing zone.** The consumer only writes files and Auto Loader only reads them. Either side can crash, restart or run at a different speed without losing data, because the files and the checkpoint are durable.

### 5.3 dbt (silver and gold)

dbt compiles SQL `select` statements into tables and runs them in dependency order. Key wiring:

- **[dbt_project.yml](../dbt/dbt_project.yml)** maps folders to schemas: `staging/` and `intermediate/` → silver, `marts/` and seeds → gold. Everything is a `table` unless a model overrides it. `persist_docs` pushes every YAML description into Unity Catalog as table and column comments.
- **[generate_schema_name.sql](../dbt/macros/generate_schema_name.sql)** overrides dbt's default, which would otherwise create `silver_gold`. With it, `+schema: gold` means exactly `beacon.gold`.
- **[_sources.yml](../dbt/models/staging/_sources.yml)** declares the bronze tables as **sources** with freshness rules. `{{ source('bronze', 'markets_raw') }}` in SQL is what draws the lineage edge from bronze into dbt.
- **`{{ ref('model') }}`** is how models depend on each other. dbt builds the DAG from these calls.
- **Tests** live in the `_*.yml` files: `unique`, `not_null`, `relationships` (foreign keys), `accepted_values`, plus `dbt_utils` range and expression tests. `dbt build` runs each model's tests right after building it, so a broken model stops its downstream models.

Model by model:

| Model | Grain (one row per…) | Materialization | Key technique |
|---|---|---|---|
| `stg_markets` | symbol, day | table, full rebuild | `qualify row_number()` dedup; `lag()` for `daily_return`. Full rebuild because adjusted history changes |
| `stg_macro` | series, obs date | table | Left join to the `dim_indicator` seed, so an unknown series fails the `relationships` test instead of vanishing |
| `stg_trades` | trade | **incremental merge** | Synthetic key `sha2(all fields)` because Finnhub has no trade id; only processes rows with `_ingested_at` newer than the table's max |
| `snap_tickers` | symbol, version | **snapshot (SCD2)** | Keeps every past version of watchlist metadata with `dbt_valid_from` / `dbt_valid_to`, since `tickers_raw` is overwritten daily |
| `int_macro_daily` | day, series | table | Calendar spine via `explode(sequence(...))`, forward-fill via `last_value(..., ignore nulls)`, and 3m/12m changes computed per observation *before* the fill |
| `dim_date` | day | table | Trading day = "the watchlist has a bar that day", so no holiday calendar is needed |
| `dim_symbol` | symbol | table | Combines three inputs; role and segment are hardcoded `case` statements |
| `dim_indicator` | series | seed | CSV checked into the repo |
| `mart_market_daily` | symbol, day | table | Window functions: 50/200-day SMA, golden/death cross via `lag()` of the averages, 20-day annualized volatility, running-peak drawdown |
| `mart_macro_market_signals` | symbol, day | table | Pivots long macro data to wide columns; regime labels (curve inverted, Fed hiking/cutting, inflation rising/falling); `lead()` for a 21-day forward return |
| `mart_sector_relative_strength` | symbol, day | table | Returns over 21/63/126 days minus SPY's, ranked per day |
| `mart_intraday_bars` | symbol, bar size, bar | **incremental merge** | Time bucketing with `floor(unix_seconds / bar)`; `min_by` / `max_by` for open and close; VWAP |

> **DE concept: grain.** The single most important fact about a table is what one row means. Every model above states its grain, and the `unique_combination_of_columns` tests enforce it. Most join bugs are grain mismatches.

> **DE concept: incremental versus full refresh.** Full rebuilds are simple and always correct, so use them until data is too big. `stg_markets` stays a full rebuild on purpose: an incremental model would keep stale adjusted prices after a dividend. `stg_trades` and `mart_intraday_bars` are incremental because trade data grows without bound.

> **DE concept: slowly changing dimensions (SCD2).** When an attribute changes (a fund renames), SCD Type 2 keeps the old row with an end date and adds a new row. That lets you ask "what was this called on date X?"

> **DE concept: as-of joins and look-ahead bias.** `int_macro_daily` dates CPI to the 1st of the month, but it's published about six weeks later. Joining by `obs_date` makes macro data appear before anyone could have known it. That's fine for describing regimes, but wrong for backtesting `fwd_21d_return`. The fix (a release lag per series) is noted in [technical_decisions.md](../technical_decisions.md).

### 5.4 Orchestration and deployment

- **[databricks.yml](../databricks.yml)** is a **Databricks Asset Bundle**: infrastructure as code for jobs. `databricks bundle deploy -t prod` creates or updates every job in `resources/*.job.yml`. The `dev` target prefixes job names and pauses all schedules, so deploying to dev never runs anything on its own.
- **`beacon_daily`** is the only scheduled daily job. It chains the others with `run_job_task`, so each step starts when the previous one *finishes*, not at a fixed clock time. That avoids races when a step is slow or retried.
- **`run_if: ALL_DONE`** on dbt and quality means "run even if the previous step failed". One failed source shouldn't block the others from refreshing, and the quality checks matter most exactly when ingest failed.
- **The dbt task** runs on a SQL warehouse with dbt-core. Databricks generates its own profile, so [dbt/profiles.yml](../dbt/profiles.yml) is for local development only. Locally you run dbt Fusion, which is why the project sticks to syntax both accept.

> **DE concept: orchestration is a DAG too.** Your jobs form a dependency graph just like your dbt models do. Dependencies, retries, trigger rules (`ALL_DONE` versus the default `ALL_SUCCESS`) and concurrency limits are the orchestration equivalents of `ref()` and tests.

### 5.5 Data quality and observability ([agent/](../agent/))

Two layers, cheapest first:

1. **`run_checks.py`** runs 12 deterministic SQL checks from [checks.py](../agent/checks.py) (freshness, duplicates, OHLC sanity, suspicious price jumps, row counts, job run status). Thresholds live in [config.py](../agent/config.py). It appends one row per check to `beacon.ops.dq_results` and never fails the job itself.
2. **`diagnose.py`** does nothing if everything passed. Otherwise it gives the failures to Claude along with four read-only tools (`run_sql`, `get_job_runs`, `list_source_files`, `read_source_file`). It writes a Markdown root-cause report to `beacon.ops.dq_incidents` and fails the job on any `error`-severity check, which triggers the email.

How this differs from dbt tests:

| | dbt tests | agent checks |
|---|---|---|
| Checks | Logical correctness of models (keys, ranges, relationships) | Operational health of bronze (freshness, row counts, job runs) |
| Runs | During `dbt build`; a failure blocks downstream models | After dbt, always (`ALL_DONE`) |
| Output | Pass or fail in the dbt log | History in a table, plus an LLM diagnosis |

`dbt source freshness` runs last in the dbt task and mirrors the thresholds in `config.py`, so a stale source reports without blocking the build.

> **DE concept: freshness versus correctness.** Data can be perfectly valid and still be three days old. Monitor both: freshness (is new data arriving?) and quality (is the data that arrived right?).

### 5.6 CI: code review on every push

[claude-review-push.yml](../.github/workflows/claude-review-push.yml) triggers on every push to `master`. It re-dispatches itself, because the action doesn't accept `push` events, then runs Claude against the diff using [review/checklist.md](../review/checklist.md) and opens a GitHub issue only for blocker or major findings. [claude-review-pr.yml](../.github/workflows/claude-review-pr.yml) does the same for pull requests. The checklist is the project's institutional memory: idempotency, secrets, timeouts, Free Edition concurrency, `run_if`.

### 5.7 Catalog and lineage tooling

[dataview.yml](../dataview.yml) tells lavender. DataView how to read this repo: which folders build tables, how dbt folders map to medallion layers (`stg_`/`int_`/`snap_` = silver, `dim_`/`mart_` = gold), which schemas to ignore for drift (`beacon.ops.*`, created by the agent rather than dbt), and one manual lineage edge (landing volume → `quotes_raw`) that static analysis can't infer from Auto Loader.

---

## 6. Every file in one table

| File | Layer | Role |
|---|---|---|
| `databricks.yml` | control | Bundle root: targets (dev/prod), variables (timezone, warehouse, intraday switch) |
| `resources/beacon_daily.job.yml` | control | The daily DAG: ingest → dbt → quality |
| `resources/beacon_batch.job.yml` | control | Parallel batch ingest tasks |
| `resources/beacon_quality.job.yml` | control | run_checks → diagnose, email on failure |
| `resources/beacon_universe_weekly.job.yml` | control | Weekly universe refresh |
| `resources/beacon_stream.job.yml` | control | Market-hours WebSocket consumer + final sweep (paused) |
| `resources/beacon_quotes_loader.job.yml` | control | Intraday Auto Loader runs (paused) |
| `sql/*.sql` | setup | Catalog, schemas, volumes, reference bronze DDL |
| `.env.sample`, `dbt/profiles.yml` | local dev | Local connection settings |
| `ingest/batch_fred.py` | bronze | FRED → `macro_raw` |
| `ingest/batch_tiingo_eod.py` | bronze | Tiingo prices → `markets_raw` |
| `ingest/batch_tiingo_tickers.py` | bronze | Tiingo metadata → `tickers_raw` |
| `ingest/batch_tiingo_universe.py` | bronze | Tiingo bulk zip → `tickers_universe` |
| `ingest/batch_tiingo_news.py` | bronze | Tiingo news → `news_raw` (disabled) |
| `ingest/stream_finnhub_consumer.py` | bronze | WebSocket → landing volume |
| `ingest/stream_finnhub_autoloader.py` | bronze | Landing volume → `quotes_raw` |
| `dbt/dbt_project.yml` | silver/gold | Folder → schema mapping, materialization defaults, persist_docs |
| `dbt/packages.yml`, `package-lock.yml` | silver/gold | `dbt_utils` dependency |
| `dbt/macros/generate_schema_name.sql` | silver/gold | Exact schema names |
| `dbt/models/staging/_sources.yml` | silver | Bronze sources + freshness |
| `dbt/models/staging/_staging.yml`, `stg_*.sql` | silver | Staging models + tests |
| `dbt/snapshots/snap_tickers.yml` | silver | SCD2 snapshot |
| `dbt/models/intermediate/*` | silver | `int_macro_daily` + tests |
| `dbt/seeds/*` | gold | `dim_indicator` reference data |
| `dbt/models/marts/*` | gold | Dimensions and marts + tests |
| `agent/config.py` | ops | All thresholds and agent settings |
| `agent/checks.py` | ops | The 12 `@check` functions |
| `agent/run_checks.py` | ops | Runs checks → `dq_results` |
| `agent/diagnose.py` | ops | Claude tool-use loop → `dq_incidents` |
| `agent/ops_tables.sql` | ops | DDL for the two ops tables |
| `.github/workflows/claude-review-*.yml` | CI | Automated code review |
| `review/checklist.md` | CI | What the reviewer looks for |
| `dataview.yml` | catalog | lavender. DataView config |
| `README.md`, `technical_decisions.md`, `docs/`, `agent/README.md` | docs | Inventory, rationale, specs |

---

## 7. Known gaps worth knowing about

These come from the code and from [technical_decisions.md](../technical_decisions.md):

- **Look-ahead bias** in `mart_macro_market_signals`: macro values are dated by observation, not release. Don't backtest with `fwd_21d_return` until a release lag is added.
- **`news_raw` is empty and unmodeled** until a paid Tiingo plan is available.
- **The watchlist is defined in six places**: `WATCHLIST` in `batch_tiingo_eod.py`, `batch_tiingo_tickers.py`, `stream_finnhub_consumer.py` and `agent/config.py`, `TICKERS` in `batch_tiingo_news.py`, and the `case` statements in `dim_symbol.sql`. Adding a symbol without updating `dim_symbol` makes its `role` `'other'`, which fails the `accepted_values` test. That failure is intentional; it reminds you to update the mapping.
- **Intraday is off.** `quotes_raw`, `stg_trades` and `mart_intraday_bars` only update when `beacon_stream` is unpaused.
- **Trade dedup by hash** collapses two genuinely identical prints in the same millisecond. That's rare and moves VWAP negligibly.
- **FRED revisions older than 400 days** (annual benchmark revisions) are missed.
