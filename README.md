# Beacon

> A market and macro data platform on Databricks. I built it to learn the Databricks stack end to end: Unity Catalog, serverless jobs, Auto Loader, Asset Bundles and dbt on a SQL warehouse, then put three AI agents and an MCP server on top of it.

For how the repo fits together file by file, see [docs/architecture_guide.md](docs/architecture_guide.md).

## Architecture

![System overview](docs/architecture/1_system_overview.png)

Diagram source: [Lucidchart](https://lucid.app/lucidchart/ff750348-2eab-4c6b-9c79-674088ff002c/edit). Exports of the other pages are in [docs/architecture/](docs/architecture/).

Python jobs pull prices, macro series and live trades from three APIs into bronze tables in Unity Catalog. dbt builds cleaned silver tables and analysis-ready gold tables from bronze, and a data quality job checks the result every weekday morning. Everything is defined in Git and deployed to Databricks as an Asset Bundle. Three agents sit on top: one diagnoses failed quality checks, one reviews every pull request on GitHub, and one (`oncall/`) takes a failed pipeline, reproduces it in a sandbox, and opens draft PRs with tested fixes. A read-only MCP server lets any MCP client query the gold tables.

## Problem statement

The data behind a market dashboard comes from places that break in different ways. Prices get rewritten after a dividend, macro series get revised, a free API plan quietly starts returning 403, and a live feed only exists while the market is open. When one of those breaks at 6 AM, someone has to work out which one, why, and what to change. I wanted a warehouse where that detective work is mostly automated, and where an agent can read the tables and understand them without me explaining each one. The second part is why every model and column is documented in dbt and pushed to Unity Catalog as comments.

## Tech stack

| Layer | Technology | Why |
|---|---|---|
| Platform | Databricks on AWS, Unity Catalog | This is what I set out to learn. Unity Catalog gives one `catalog.schema.table` namespace for tables and for files (volumes), with secrets in a Databricks secret scope. I started on Free Edition and moved to a paid workspace in October when the compute quota got in the way. |
| Ingest, batch | Python on serverless jobs | FRED, Tiingo prices and ticker metadata each run as a small script that finds the last date it loaded, fetches only what is newer, and MERGEs into bronze. Running a script twice gives the same result, which is what makes retries safe. |
| Ingest, streaming | Finnhub WebSocket, volume, Auto Loader | A consumer writes trades as JSON files to a landing volume and Auto Loader loads them into `quotes_raw`. Putting files in the middle means either side can crash and restart without losing data. |
| Transformation | dbt on a SQL warehouse | Tests, lineage and docs live next to the SQL. `persist_docs` writes every description into Unity Catalog, which is what the agents and the MCP server read. |
| Orchestration | Databricks Jobs | `beacon_daily` runs ingest, then dbt, then quality, each step starting when the last one finishes. dbt and quality use `run_if: ALL_DONE`, so one broken source doesn't stop the others from refreshing. |
| Deployment | Declarative Automation Bundles | Jobs are YAML in the repo. The dev target pauses every schedule, so deploying to dev never starts a run by itself. |
| Data quality | 12 SQL checks plus a Claude agent | The checks are plain SQL and cost nothing. The agent only runs when a check fails, with read-only tools, and writes a root-cause report to `beacon.ops.dq_incidents`. |
| Code review | Claude in GitHub Actions | Reviews every push and pull request against [review/checklist.md](review/checklist.md) and posts inline comments. |
| On-call agents | LangGraph, Claude, LangSmith | `oncall/` reproduces a failure in a sandbox schema of shallow clones, writes a fix, verifies it, and opens draft PRs. A human approves before anything is pushed. |
| Agent access | Read-only MCP server | [mcp/](mcp/) exposes `list_tables`, `describe_table`, `sample_rows` and `run_query`, and refuses anything that writes. |

## Data flow

**Ingestion.** Batch scripts follow the same four steps: read the watermark, fetch from the API, build a DataFrame with an explicit schema, MERGE on the natural key. A few APIs needed more than that. FRED revises old values, so `batch_fred.py` re-pulls the last 400 days each run. Tiingo rewrites every past adjusted price after a dividend or split, so `batch_tiingo_eod.py` re-pulls a symbol's whole history when it sees one. The live trades take the streaming path described above.

**Transformation.** Silver models dedupe, cast and label bronze. `stg_markets` is a full rebuild every run because adjusted history changes under it. `stg_trades` is incremental because trades only grow. `int_macro_daily` takes monthly and quarterly series, such as CPI and GDP, and forward-fills them onto a daily calendar, which is the hardest SQL in the repo. Gold has the dimensions and the marts people query: moving averages, volatility and drawdown per symbol, sector strength against SPY, macro regimes next to ETF returns, and 1- and 5-minute bars built from live trades.

**Serving and checks.** dbt tests check keys, ranges and relationships while the models build. After dbt, the quality job checks whether the data is fresh and whether the jobs ran. Those are different questions: a table can pass every test and still be three days old.

The three agents and the MCP server are covered in [agent/README.md](agent/README.md), [oncall/README.md](oncall/README.md) and [mcp/README.md](mcp/README.md).

## Live streaming demo

Recording of a real 6 minute run, played at 4x: [demo/recordings/stream_count.mp4](demo/recordings/stream_count.mp4).

`beacon_stream_demo` runs the consumer and a looping Auto Loader side by side. Rows reach `beacon.bronze.quotes_raw` within about 15 seconds of the trade, and [demo/stream_watch.py](demo/stream_watch.py) shows the count climbing from a terminal while you run your own `count(*)`.

```bash
databricks bundle deploy -t dev
databricks bundle run beacon_stream_demo -t dev --no-wait
cd oncall && uv run python ../demo/stream_watch.py --symbol-like "BINANCE%"
```

The default symbols are Binance crypto pairs because crypto trades 24/7 and the ETF watchlist is silent outside US market hours. Pass `--params symbols=SPY,QQQ` during the session to stream the real watchlist.

## Setup and run

You need a Databricks workspace, the Databricks CLI, `uv` for the Python projects, and the `gh` CLI for the oncall agent. API keys (FRED, Tiingo, Finnhub, Anthropic) go in the Databricks secret scope `beacon`. For local work, copy `.env.sample` to `.env`.

```bash
# 1. Create the catalog, schemas and volumes
#    run the files in sql/ once (Catalog_setup.sql, Volume_creation.sql, ...)

# 2. Deploy the jobs
databricks auth login --profile <your-profile>
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run beacon_daily -t dev

# 3. Build and test the warehouse locally
cd dbt && dbt deps && dbt build

# 4. MCP server (registered for Claude Code in .mcp.json)
uv run --directory mcp beacon-mcp

# 5. On-call agents
cd oncall && uv sync && uv run oncall seed gdp_threshold
ONCALL_PUSH=0 uv run oncall run data/incidents/<id>.json
```

## Project milestones

### Milestone 1: Ingestion (3 to 30 September)

I started with the data. FRED came first, then Tiingo prices and tickers, then the Finnhub WebSocket consumer and the Auto Loader job that moves its files into bronze. By the end of the month each source landed in its own bronze table on Databricks.

### Milestone 2: Orchestration, quality checks and code review (8 to 12 October)

I added the first dbt seeds, then the `beacon_daily` job that chains the other jobs, the 12 quality checks with the diagnosis agent, and the Claude review workflows on GitHub. The review workflow needed three follow-up fixes over the next three days: the push trigger, the bot's permissions and the run summary.

### Milestone 3: Silver and gold, and the move to a paid workspace (26 October to 10 November)

The dbt silver and gold models went into `beacon_daily` on 26 October, the same day I moved from Free Edition to a paid workspace. Streaming was the first thing Free Edition's quota had broken, so the intraday jobs are now off by default and switched on at deploy time. Real failures came up that week too: a divide-by-zero in `int_macro_daily` and a GDP freshness limit that was too tight. After that I added company-level prices and ETF holdings for a drill-down from SPY to sector to company.

### Milestone 4: Agent access and on-call (November and December)

I wrote the MCP server and put its guardrails in code. Then I built `oncall/`, with an eval harness that scores fixes against known answers and a `guardrails` command that fires each guardrail on purpose. Last, I turned the streaming path into a live demo, which is where I found that serverless compute rejects `processingTime` triggers.

## Key metrics

All of these came from queries and commands against the live workspace on 18 December 2026.

| Metric | Value |
|---|---|
| Tables in bronze / silver / gold / ops | 8 / 8 / 11 / 3 |
| dbt models | 17 |
| dbt tests | 86 |
| Quality check results stored | 410 (409 pass, 1 fail) |
| Daily prices (`markets_raw`) | 63,771 rows |
| Macro observations (`macro_raw`) | 45,259 rows |
| Company prices (`company_prices_raw`) | 593,893 rows |
| Live trades (`quotes_raw`) | over 226,000 rows before the demo run |
| Streaming demo, 6 minute test | 19,796 rows, about 55 rows a second, a load every 10 to 15 seconds |
| Jobs in the bundle | 7 |
| oncall guardrails | 16 of 16 behave as expected |
| oncall cost per incident | about $0.20 in LLM calls plus about $0.20 of warehouse time, 1 to 6 minutes |

## Load test

I wanted to know what happens when the data is much bigger than my free-tier data, so I scaled the three largest bronze tables to 1,000 times their size (about 900 million rows) in a scratch schema and measured the pipeline, the streaming path and the query layer. The harness is in [loadtest/](loadtest/), and the full write-up is [loadtest/results/REPORT.md](loadtest/results/REPORT.md).

| Scale | Rows (daily bars / company bars / trades) | dbt run | Re-run, no new data | dbt tests |
|---|---|---|---|---|
| 1x (real data) | 64 K / 594 K / 249 K | 90 s | 67 s | 63 s |
| 10x | 638 K / 5.9 M / 2.5 M | 93 s | 59 s | 67 s |
| 100x | 6.4 M / 59 M / 25 M | 148 s | 120 s | 67 s |
| 1000x | 64 M / 594 M / 249 M | 967 s | 1,428 s | 124 s |

All runs used a serverless 2X-Small warehouse, the size production uses. The same 1000x build took 406 s on a Medium warehouse.

| Test at 1000x scale | Result |
|---|---|
| Auto Loader ingest (run at 100x) | 24.9 M events in 54 s, about 460,000 rows a second. The live feed produced about 55 rows a second. |
| Dashboard-style queries, 10 users | p95 under 1 second on one 2X-Small cluster |
| Dashboard-style queries, 50 users | p95 8.1 s on one cluster, 4.8 s with autoscaling to 3 clusters |
| WebSocket consumer, local benchmark | about 86,000 trades a second in one process |
| Data tests | 84 of 86 pass at 10x and above (all 86 at 1x). The other 2 are `relationships` tests that synthetic symbols can't satisfy. |
| Estimated cost of the whole test | about $6.45 against a $15 cap |

The warehouse handled the volume without trouble. The limits it exposed are in my own design: `stg_company_prices` rebuilds all history on every run (725 s at 1000x), the consumer would write about 170 tiny files a second at its current flush size, and the free Tiingo plan allows 50 requests an hour, which caps company prices at 30 symbols a day. Each number is from a single run, and the agents were not load-tested.

## What I learned

<!-- INTERVIEW: replace or edit this section in your own words after we talk. Everything below is from the repo; the personal reflection is yours. -->

Most of what I learned came from things breaking. A few of them:

- Serverless compute does not allow `trigger(processingTime=...)`. It fails with `INFINITE_STREAMING_TRIGGER_NOT_SUPPORTED`, so the live demo loops short `availableNow` batches instead. That is also why the scheduled loader was built that way in the first place, and I only understood it today.
- A quota can decide the architecture. Free Edition's one serverless slot is why the consumer runs for market hours only and why Auto Loader runs in batches.
- Full rebuild versus incremental is a decision per table. Rebuilding `stg_markets` every run is correct because history changes. Rebuilding trades would not scale.
- Documentation is what an agent actually reads. The descriptions in the dbt YAML become Unity Catalog comments, and the MCP server and the agents rely on them.
- An agent that can write needs guardrails written in code. The first `oncall` demo pushed real draft PRs by accident, because the approval setting was read at the wrong time. It is now checked where the push happens.

The hardest part was getting started. Databricks was a new platform, and Spark came with it: I had to learn how distributed computing works before the jobs made sense. The second hardest was getting the agents to behave the way I wanted.

<!-- INTERVIEW: still open: what surprised you about Databricks compared with Snowflake? -->

If I started over, I would look for more data sources to enrich what I have, so I can corroborate it against something else. On the architecture side, I would make the streaming path clearer and look for better ways to do it.

## Future improvements

- Add more data sources that enrich the existing ones, so values can be checked against a second source.
- Make the streaming path clearer and find a better way to do it. Today it is a file hop plus a loop of batches because of the serverless limit.
- Run the MCP server under a service principal with SELECT on `beacon` only, so read-only is enforced by the account and not just by the server's own check.
- Add a per-series release lag to `dim_indicator`. Macro values are dated by observation, so `mart_macro_market_signals` shows CPI about six weeks before anyone could have known it. That is fine for describing regimes and wrong for backtesting.
- Turn the intraday jobs back on. They are paused by default, so `quotes_raw` only grows when `beacon_stream` or the demo job runs.
- Test a non-Anthropic model for one oncall agent and compare it with `oncall eval`.
- Drill-down dashboard page from sector to company, which needs the company prices to finish filling in.

## Technical decisions

See [technical_decisions.md](technical_decisions.md) for what I chose and why.

---

## Data Sources

Everything lands in the `beacon.bronze` schema in Unity Catalog. API keys come from the `beacon` Databricks secret scope.

### Watchlist

The market-data jobs track the same 9 ETFs:

| Symbol | Coverage |
|---|---|
| SPY | S&P 500 |
| QQQ | Nasdaq 100 |
| DIA | Dow Jones Industrial Average |
| IWM | Russell 2000 (small-cap) |
| XLF | Financials sector |
| XLE | Energy sector |
| XLK | Technology sector |
| XLU | Utilities sector |
| TLT | 20+ Year Treasury bond |

### Ingested datasets

| Dataset | Source | Endpoint | Bronze table | Job | Load pattern |
|---|---|---|---|---|---|
| Macro indicators | FRED (St. Louis Fed) | `/fred/series/observations` | `macro_raw` | [batch_fred.py](ingest/batch_fred.py) | Batch, MERGE on `(series_id, obs_date)`; re-pulls the last 400 days each run so FRED revisions overwrite old values |
| Daily OHLCV prices | Tiingo | `/tiingo/daily/<symbol>/prices` | `markets_raw` | [batch_tiingo_eod.py](ingest/batch_tiingo_eod.py) | Batch, incremental MERGE on `(symbol, obs_date)`, backfills from 1990-01-01; a split or dividend triggers a full re-pull of that symbol to refresh `adj_*` history |
| Watchlist ticker metadata | Tiingo | `/tiingo/daily/<symbol>` | `tickers_raw` | [batch_tiingo_tickers.py](ingest/batch_tiingo_tickers.py) | Batch, full overwrite |
| Ticker universe (~100k+ symbols) | Tiingo | Bulk `supported_tickers.zip` | `tickers_universe` | [batch_tiingo_universe.py](ingest/batch_tiingo_universe.py) | Batch, full overwrite |
| News articles | Tiingo | `/tiingo/news` | `news_raw` | [batch_tiingo_news.py](ingest/batch_tiingo_news.py) | **Disabled**: the free Tiingo plan returns 403 on this endpoint. Batch, incremental MERGE on `article_id` |
| Live trades | Finnhub | WebSocket `wss://ws.finnhub.io` | `quotes_raw` | [stream_finnhub_consumer.py](ingest/stream_finnhub_consumer.py) → [stream_finnhub_autoloader.py](ingest/stream_finnhub_autoloader.py) | Streaming: consumer writes JSON to the `quote_landing` volume, Auto Loader appends it to Bronze |

### FRED series

| Series ID | Indicator | Frequency |
|---|---|---|
| CPIAUCSL | Consumer Price Index (All Urban Consumers) | Monthly |
| UNRATE | Unemployment Rate | Monthly |
| FEDFUNDS | Federal Funds Rate (Effective) | Monthly |
| DGS10 | 10-Year Treasury Yield | Daily |
| DGS2 | 2-Year Treasury Yield | Daily |
| T10Y2Y | 10Y-2Y Treasury Spread | Daily |
| GDP | Gross Domestic Product | Quarterly |
| UMCSENT | U. of Michigan Consumer Sentiment | Monthly |

The descriptions for these series are kept in `beacon.gold.dim_indicator`, loaded by `dbt seed` from [dbt/seeds/dim_indicator.csv](dbt/seeds/dim_indicator.csv). The Bronze table DDL is in [sql/](sql/).

## Transformations (dbt)

The dbt project in [dbt/](dbt/) builds Silver and Gold from Bronze. It runs every weekday morning as the `dbt_build` task in `beacon_daily` (ingest → dbt → data quality).

| Layer | Model | Grain | What it is |
|---|---|---|---|
| silver | `stg_markets` | symbol, day | Daily bars, deduplicated, with `daily_return` |
| silver | `stg_macro` | series, obs date | FRED observations labelled from `dim_indicator` |
| silver | `stg_trades` | trade | Finnhub trades, deduplicated (incremental) |
| silver | `int_macro_daily` | day, series | Each FRED series forward-filled to every day, with 3- and 12-month changes |
| silver | `snap_tickers` | symbol, version | SCD2 history of watchlist metadata (snapshot) |
| gold | `dim_indicator` | series | FRED series descriptions (seed) |
| gold | `dim_symbol` | symbol | Watchlist metadata and role (broad market, sector, size, bond) |
| gold | `dim_date` | day | Calendar with trading-day and period-end flags |
| gold | `mart_market_daily` | symbol, day | Return, 50/200-day averages and crosses, 20-day volatility, drawdown |
| gold | `mart_macro_market_signals` | symbol, day | ETF returns next to the macro backdrop and regime labels |
| gold | `mart_sector_relative_strength` | symbol, day | Sector, small-cap and bond ETFs vs SPY over 1/3/6 months, ranked |
| gold | `mart_intraday_bars` | symbol, interval, bar | 1- and 5-minute OHLCV + VWAP from live trades (incremental) |

Every model and column is documented in the `_*.yml` files, and the docs are written to Unity Catalog as table and column comments.

Run locally from `dbt/` with the `.env` variables exported. [dbt/profiles.yml](dbt/profiles.yml) reads them.

```bash
dbt deps
dbt build              # seeds, snapshot, models and tests
dbt source freshness   # bronze freshness (warn/error windows in models/staging/_sources.yml)
```
