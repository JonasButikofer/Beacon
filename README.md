# Beacon

> A market and macro data platform on Databricks, built to learn the stack end to end: Unity Catalog, serverless jobs, Auto Loader, Asset Bundles and dbt. Three AI agents and an MCP server sit on top.

File-by-file guide: [docs/architecture_guide.md](docs/architecture_guide.md).

## Architecture

![System overview](docs/architecture/1_system_overview.png)

Diagram source: [Lucidchart](https://lucid.app/lucidchart/ff750348-2eab-4c6b-9c79-674088ff002c/edit). More exports in [docs/architecture/](docs/architecture/).

Python jobs pull prices, macro series and live trades from three APIs into bronze tables in Unity Catalog. dbt builds silver and gold, and a quality job checks the result every weekday morning. Jobs are defined in Git and deployed as an Asset Bundle. On top sit three agents (a failed-check diagnoser, a PR reviewer on GitHub, and `oncall/`, which reproduces a pipeline failure in a sandbox and opens draft PRs with tested fixes) and a read-only MCP server for the gold tables.

## Problem statement

Market data breaks in different ways: prices get rewritten after a dividend, macro series get revised, a free API plan starts returning 403, and a live feed only exists while the market is open. When something breaks at 6 AM, someone has to find out what and why. I wanted that detective work mostly automated, and a warehouse an agent can read without me explaining each table. That is why every model and column is documented in dbt and written to Unity Catalog as comments.

## Tech stack

| Layer | Technology | Why |
|---|---|---|
| Platform | Databricks on AWS, Unity Catalog | What I set out to learn. One `catalog.schema.table` namespace for tables and files, plus a secret scope. Moved from Free Edition to a paid workspace in October when the quota got in the way. |
| Batch ingest | Python on serverless jobs | Each script reads its watermark, fetches only newer data and MERGEs into bronze. Running it twice gives the same result, so retries are safe. |
| Streaming ingest | Finnhub WebSocket, volume, Auto Loader | The consumer writes JSON files to a landing volume and Auto Loader loads them. Either side can crash and restart without losing data. |
| Transformation | dbt on a SQL warehouse | Tests, lineage and docs sit next to the SQL. `persist_docs` writes descriptions to Unity Catalog, which the agents read. |
| Orchestration | Databricks Jobs | `beacon_daily` runs ingest, dbt, then quality. `run_if: ALL_DONE` keeps one broken source from blocking the rest. |
| Deployment | Asset Bundles | Jobs are YAML in the repo. The dev target pauses every schedule. |
| Data quality | 12 SQL checks plus a Claude agent | The checks cost nothing. The agent runs only when one fails, with read-only tools. |
| Code review | Claude in GitHub Actions | Reviews each push and PR against [review/checklist.md](review/checklist.md). |
| On-call | LangGraph, Claude, LangSmith | Sandbox schema of shallow clones, tested fixes, draft PRs, human approval before any push. |
| Agent access | Read-only MCP server | [mcp/](mcp/): `list_tables`, `describe_table`, `sample_rows`, `run_query`. Refuses writes. |

## Data flow

**Ingestion.** Batch scripts read the watermark, fetch, build a DataFrame with an explicit schema and MERGE on the natural key. FRED revises old values, so it re-pulls 400 days each run. Tiingo rewrites adjusted history after a dividend, so a symbol's full history is re-pulled when one appears.

**Transformation.** Silver dedupes, casts and labels bronze. `stg_markets` is a full rebuild because history changes; `stg_trades` is incremental because trades only grow. `int_macro_daily` forward-fills monthly and quarterly series onto a daily calendar, the hardest SQL in the repo. Gold holds the dimensions and marts: moving averages, drawdown, sector strength against SPY, macro regimes and 1- and 5-minute bars from live trades.

**Checks.** dbt tests check keys and relationships as models build. The quality job then checks freshness and job status. A table can pass every test and still be three days old.

Agents and MCP: [agent/](agent/README.md), [oncall/](oncall/README.md), [mcp/](mcp/README.md).

## Live streaming demo

Recording of a real 6 minute run at 4x: [demo/recordings/stream_count.mp4](demo/recordings/stream_count.mp4).

`beacon_stream_demo` runs the consumer and a looping Auto Loader side by side. Rows reach `quotes_raw` within about 15 seconds, and [demo/stream_watch.py](demo/stream_watch.py) shows the count climbing.

```bash
databricks bundle deploy -t dev
databricks bundle run beacon_stream_demo -t dev --no-wait
cd oncall && uv run python ../demo/stream_watch.py --symbol-like "BINANCE%"
```

It streams Binance crypto by default, since crypto trades 24/7. Use `--params symbols=SPY,QQQ` during market hours for the ETF watchlist.

## Setup and run

Needs a Databricks workspace, the Databricks CLI, `uv` and the `gh` CLI. API keys (FRED, Tiingo, Finnhub, Anthropic) go in the secret scope `beacon`; copy `.env.sample` to `.env` for local work.

```bash
# 1. Run the files in sql/ once (catalog, schemas, volumes)

# 2. Deploy the jobs
databricks auth login --profile <your-profile>
databricks bundle deploy -t dev
databricks bundle run beacon_daily -t dev

# 3. Build and test the warehouse locally
cd dbt && dbt deps && dbt build

# 4. MCP server (registered in .mcp.json)
uv run --directory mcp beacon-mcp

# 5. On-call agents
cd oncall && uv sync && uv run oncall seed gdp_threshold
ONCALL_PUSH=0 uv run oncall run data/incidents/<id>.json
```

## Project milestones

1. **Ingestion (3 to 30 September).** FRED, Tiingo and the Finnhub consumer with Auto Loader, each into its own bronze table.
2. **Orchestration, quality and review (8 to 12 October).** `beacon_daily`, the 12 checks with the diagnosis agent, and the Claude review workflows.
3. **Silver, gold and the paid workspace (26 October to 10 November).** dbt models joined the daily job the day I left Free Edition. Intraday jobs went off by default. Real failures followed (a divide-by-zero, a GDP freshness limit), then company prices and ETF holdings for the drill-down.
4. **Agents (November and December).** The MCP server, then `oncall/` with an eval harness and a command that fires each guardrail on purpose, then the streaming demo and the load test.

## Key metrics

From queries against the live workspace on 18 December 2026.

| Metric | Value |
|---|---|
| Tables (bronze / silver / gold / ops) | 8 / 8 / 11 / 3 |
| dbt models, tests | 17, 86 |
| Quality check results stored | 410 (409 pass, 1 fail) |
| `markets_raw`, `macro_raw`, `company_prices_raw` | 63,771; 45,259; 593,893 rows |
| Streaming demo, 6 minute run | 19,796 rows, about 55 a second |
| oncall guardrails | 16 of 16 behave as expected |
| oncall cost per incident | about $0.20 LLM plus $0.20 warehouse, 1 to 6 minutes |

## Load test

I scaled the three largest bronze tables up to 1,000 times (about 900 million rows) in a scratch schema and measured dbt, ingest and queries. Harness: [loadtest/](loadtest/). Full write-up: [loadtest/results/REPORT.md](loadtest/results/REPORT.md).

| Scale | Daily bars / company bars / trades | dbt run | Re-run, no new data | dbt tests |
|---|---|---|---|---|
| 1x (real) | 64 K / 594 K / 249 K | 90 s | 67 s | 63 s |
| 10x | 638 K / 5.9 M / 2.5 M | 93 s | 59 s | 67 s |
| 100x | 6.4 M / 59 M / 25 M | 148 s | 120 s | 67 s |
| 1000x | 64 M / 594 M / 249 M | 967 s | 1,428 s | 124 s |

Serverless 2X-Small, the production size. The 1000x build took 406 s on a Medium warehouse.

| Test | Result |
|---|---|
| Auto Loader (at 100x) | 24.9 M events in 54 s, about 460,000 rows a second, against about 55 a second live |
| Queries, 10 users | p95 under 1 s on one 2X-Small cluster |
| Queries, 50 users | p95 8.1 s on one cluster, 4.8 s with 3 |
| Consumer, local benchmark | about 86,000 trades a second |
| Tests | 84 of 86 pass at 10x and up; the 2 failures are `relationships` tests synthetic symbols can't satisfy |
| Cost | about $6.45 estimated, against a $15 cap |

The warehouse coped. The limits are in my design: `stg_company_prices` rebuilds all history every run (725 s at 1000x), the consumer would write about 170 tiny files a second at its flush size, and the free Tiingo plan caps company prices at 30 symbols a day. Each number is one run, and the agents were not load-tested.

## What I learned

- Serverless compute rejects `trigger(processingTime=...)` (`INFINITE_STREAMING_TRIGGER_NOT_SUPPORTED`), so the demo loops short `availableNow` batches. That is also why the scheduled loader works that way.
- A quota can decide the architecture. Free Edition's single serverless slot is why streaming runs market hours only.
- Full rebuild versus incremental is a per-table decision. `stg_markets` must rebuild; trades would not scale that way.
- Documentation is what an agent reads. The dbt descriptions become Unity Catalog comments, and the MCP server and agents rely on them.
- An agent that can write needs guardrails in code. The first `oncall` demo pushed real draft PRs by accident because the approval setting was read at the wrong time. It is now checked where the push happens.

The hardest part was getting started: a new platform, then Spark, and learning how distributed computing works before the jobs made sense. Second was getting the agents to behave the way I wanted.

If I started over, I would find more data sources to enrich what I have so I can corroborate it, and I would make the streaming path clearer and look for better ways to do it.

## Future improvements

- More data sources to cross-check existing values.
- A clearer streaming path than a file hop plus a loop of batches.
- Run the MCP server under a service principal with SELECT only, so read-only is enforced by the account.
- A per-series release lag in `dim_indicator`. Macro values are dated by observation, so CPI shows about six weeks early, which is fine for regimes and wrong for backtesting.
- Make `stg_company_prices` incremental.
- Compare a non-Anthropic model for one oncall agent with `oncall eval`.
- A sector-to-company drill-down dashboard page, once company prices finish filling in.

## Technical decisions

See [technical_decisions.md](technical_decisions.md).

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
