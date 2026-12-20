# Handoff: Beacon Market Pulse — finish the charts, then add sector → company drill-down

You are picking up work on **Beacon**, a personal market + macro data pipeline on Databricks
(Tiingo/FRED/Finnhub ingest → dbt bronze/silver/gold → an AI/BI dashboard). This file has two
independent parts. **Do Part A first, in its own conversation if possible. Part B is much larger.**

- **Part A** — add charts to the dashboard for datasets that already exist but aren't shown. Dashboard-only, no pipeline changes.
- **Part B** — a drill-down page that goes SPY → sector ETF → the companies inside it → one company's trend. Needs new ingest, new dbt models, then dashboard work.

---

## 0. Before anything: check your environment

You need **both** of these. Check them first and stop if either is missing:

1. **The repo** at `C:\code\beacon` (read and write). Read `README.md`, `technical_decisions.md` and
   `docs/architecture_guide.md` before changing pipeline code. Match the existing style: short header
   comment on every model, column descriptions + tests in `_marts.yml`, Spark SQL.
2. **Databricks access** to the `beacon-paid` workspace, through the Databricks CLI
   (`databricks ... --profile beacon-paid`) or a Databricks connector. Test it with
   `databricks lakeview list --profile beacon-paid`. If the token has expired, the user must run
   `databricks auth login --profile beacon-paid` themselves (it opens a browser).

If you have the Databricks AI/BI dashboard skill (`databricks-aibi-dashboards`), load it before
editing dashboard JSON. It has the widget versions and JSON contracts.

### Working rules

- **Ask before anything outward-facing or hard to undo**: `databricks bundle deploy`, running jobs,
  publishing the dashboard, deleting datasets, git commits/pushes. Updating the dashboard **draft** is fine.
- **Back up before editing**: save the current dashboard JSON to a file before every update.
- **Test every SQL query** against the warehouse before putting it in the dashboard, and check that the
  results make sense (not empty, not flat, right sign and scale).
- Don't invent numbers or claim something rendered correctly unless you checked it. If you can't see the
  rendered dashboard, say so and ask the user to look.

---

## Reference: the current dashboard

| | |
|---|---|
| Name | Beacon Market Pulse |
| Dashboard ID | `01f1d7c9e0151680b1798767f2c05986` |
| Warehouse ID | `b7ee4f6654b61503` |
| Pages | one: "Market Overview" |
| Catalog / schema | `beacon.gold` (existing queries use fully-qualified names like `beacon.gold.mart_market_daily`; keep that convention) |

Export it:

```bash
databricks lakeview get 01f1d7c9e0151680b1798767f2c05986 --profile beacon-paid -o json > dashboard_backup.json
# the dashboard definition is the JSON string in .serialized_dashboard
```

Update it (always pass the catalog/schema flags; `update` replaces the whole definition):

```bash
databricks lakeview update 01f1d7c9e0151680b1798767f2c05986 --profile beacon-paid \
  --dataset-catalog beacon --dataset-schema gold \
  --serialized-dashboard "$(cat serialized_dashboard.json)"
```

`update` changes only the **draft**. Publishing (`databricks lakeview publish ... --warehouse-id b7ee4f6654b61503`)
needs the user's OK. **Re-export right before updating**: if the `etag` changed since your export, the user
edited the dashboard in the UI. Merge their changes instead of overwriting them.

### Current layout (12-column grid, rows y=0 to y=11 are taken)

| y | Widgets |
|---|---|
| 0–1 | Text header (w=12) |
| 2 | Date range filter (w=7), Symbols multi-select filter (w=5) |
| 3–5 | Six KPI counters, w=2 each: S&P Drawdown, 10Y-2Y spread, Yield curve, Fed regime, CPI YoY, Unemployment |
| 6–11 | Sector leaderboard bar (w=4), Sector rotation heatmap (w=8) |

### Current datasets

| ID | Display name | Used by |
|---|---|---|
| `eef898b8` | kpi_snapshot | the six counters |
| `04fc0500` | sector_leaderboard | leaderboard bar, Symbols filter |
| `ba83a42b` | sector_rotation_weekly | heatmap, both filters |
| `33628dd2` | trend_board | **Symbols filter only — no chart** |
| `49e087c2` | curve_vs_market | **Date filter only — no chart** |
| `163b7045` | SPY_mart_market_daily | **nothing** |
| `631d7e08` | regime_grid | **nothing** |
| `4d86feac` | mart_macro_market_signals (table-backed, has custom dimensions) | **nothing** |
| `6c75bb67` | mart_market_daily (table-backed, has custom measures) | **nothing** |

---

# PART A — Charts for the unused datasets

Add a new section **below** the existing widgets (start at y=12). Don't move or change existing widgets.

### Target layout

| y | Widget (w × h) |
|---|---|
| 12 | Text section header "Trend & macro context" (12 × 1) |
| 13 | A1 SPY price vs 50/200-day averages (6 × 6), A2 Yield curve vs S&P drawdown (6 × 6) |
| 19 | A3 SPY drawdown history (6 × 6), A4 Next-month SPY return by regime (6 × 6) |
| 25 | A5 Trend board table (12 × 7) |

### A1 — "SPY price vs 50/200-day averages"

- Dataset: `163b7045` SPY_mart_market_daily (already has `obs_date, adj_close, sma_50, sma_200, drawdown`). Add `ORDER BY obs_date`.
- Widget: `line`. x = `obs_date` (temporal). y = three series: `adj_close` "SPY", `sma_50` "50-day avg", `sma_200` "200-day avg". Format as USD.
- Data is daily back to ~1993. If it renders slowly or looks noisy, use weekly grain (`DATE_TRUNC("WEEK", obs_date)` with AVG).
- How to read it: price above the 200-day line means a long-term uptrend. A 50-day crossing above or below the 200-day is a golden cross or death cross.

### A2 — "Yield curve (10Y–2Y) vs S&P drawdown"

- Dataset: `49e087c2` curve_vs_market (`obs_date, spread_10y2y, spread_positive, spread_inverted, spy_drawdown`).
- Widget: `combo` (bar + line, two axes), weekly grain:
  - Bars (left axis, percentage points): AVG(`spread_positive`) in calm teal, AVG(`spread_inverted`) in warm coral (`#FF7E5C`). Splitting the spread into two columns is what lets inverted periods show in a different color.
  - Line (right axis, percent): MIN(`spy_drawdown`), `number-percent` format.
- If `combo` can't do this cleanly, use two line charts stacked vertically with the same x range.
- This is what the existing Date range filter already targets, so the filter will work here.
- How to read it: does a stretch below zero (inverted curve) come before a deep drawdown?

### A3 — "SPY drawdown history"

- Dataset: `163b7045` (same as A1).
- Widget: `area`. x = `obs_date`, y = `drawdown`, `number-percent` format. 0% at the top means a record high.
- Optional: annotations at −10% (correction) and −20% (bear market), if the widget supports reference lines.
- Add dataset `163b7045` to the existing **Date range** filter so A1 and A3 respond to it.

### A4 — "Next-month SPY return by Fed & inflation regime"

- Dataset: `631d7e08` regime_grid. Replace its query with this version, which adds sort keys and keeps `obs_date` for the date filter:

```sql
SELECT
  obs_date,
  INITCAP(fed_regime) AS fed_regime,
  CASE fed_regime WHEN 'hiking' THEN 1 WHEN 'holding' THEN 2 WHEN 'cutting' THEN 3 END AS fed_sort,
  INITCAP(inflation_trend) AS inflation_trend,
  CASE inflation_trend WHEN 'falling' THEN 1 WHEN 'stable' THEN 2 WHEN 'rising' THEN 3 END AS infl_sort,
  fwd_21d_return
FROM beacon.gold.mart_macro_market_signals
WHERE symbol = 'SPY'
  AND fwd_21d_return IS NOT NULL
  AND fed_regime IS NOT NULL
  AND inflation_trend IS NOT NULL
```

- Widget: `heatmap` (3 × 3). x = `inflation_trend`, y = `fed_regime`, color = AVG(`fwd_21d_return`) with a diverging scale (coral below 0, teal above 0), `number-percent`.
- **Show the sample size.** The tooltip, or a `pivot` instead of a heatmap, must include COUNT(*) per cell. A cell built from a handful of days is noise.
- Widget description to add: "Average SPY return over the following ~21 trading days, grouped by the regime on each day. The windows overlap, so the day counts overstate how much independent evidence each cell has. Past averages, not a forecast."
- First check that all 9 regime combinations exist and that the averages aren't all ~0. If a combination is missing, report it instead of hiding it.

### A5 — "Trend board"

- Dataset: `33628dd2` trend_board (one row per symbol, latest day).
- Widget: `table`, columns in this order: `symbol`, `segment`, `role`, `close` (USD), `vs_200d` (conditional color: Above = teal, Below = coral), `drawdown` (%), `vol_20d_ann` (%), `last_cross`, `cross_date`, `obs_date`.
- The Symbols filter already targets this dataset.
- **Future-proofing for Part B:** once companies are loaded into `mart_market_daily`, this table will grow to hundreds of rows. Add `WHERE d.role <> 'company'` now (it doesn't filter anything yet).

### A6 — The two table-backed datasets (`4d86feac`, `6c75bb67`)

These have hand-written dimensions and measures (e.g. a "Yield Curve" dimension, `worst_drawdown`), so
the user may have built them on purpose, possibly for Genie. **Don't delete them. Ask the user.**

### Part A done when

- [ ] Backup JSON saved; all new/changed queries run and return sensible data.
- [ ] Draft updated; layout rows at y=12+ fill the full 12 columns with no gaps.
- [ ] The user has checked the draft in the browser (ask them to), then OKs publishing.
- [ ] Ask whether to commit the dashboard JSON into the repo as a bundle resource
      (`resources/beacon_market_pulse.lvdash.json` + a `dashboards:` entry in a `resources/*.yml`).
      It isn't version-controlled today.

---

# PART B — Recursive drill-down: SPY → sector → companies → one company

## The goal

From the sector heatmap and leaderboard, the user wants to keep clicking down:

```
SPY (market)
 └─ XLK, XLF, XLE, XLU ...        sectors, ranked by return vs SPY       ← exists today
     └─ AAPL, MSFT, NVDA ...      companies, ranked by return vs their sector ETF   ← new
         └─ AAPL price trend      price, 50/200-day averages, drawdown   ← new
```

**Design principle: one generic parent → child model, not one model per level.** Every level asks the
same question: "which children of this parent are beating it?". Sectors are compared to SPY, companies
to their sector ETF. If both levels live in one table keyed by `(parent_symbol, child_symbol)`, one
dashboard page can show any level, and adding a level later (like industries) means adding rows, not
building a new page. That's what makes it recursive.

## Facts you'll need (checked against the repo on 2026-11-05)

- **There is no company-level data today.** Prices exist only for 9 ETFs (`WATCHLIST` in
  `ingest/batch_tiingo_eod.py`, also in `agent/config.py` and `ingest/stream_finnhub_consumer.py`).
  There are no ETF holdings anywhere.
- `beacon.bronze.tickers_universe` (weekly, `ingest/batch_tiingo_universe.py`) is every Tiingo
  ticker, but only exchange/asset type/currency. It has no sector or holdings data.
- `mart_market_daily` already computes SMA-50/200, crosses, 20-day volatility and drawdown for
  **every symbol in `stg_markets`**. Once company prices land in `markets_raw`, companies get those
  automatically.
- `dim_symbol` assigns `role` through a hard-coded CASE, and `_marts.yml` tests `role` with
  `accepted_values: [broad_market, sector, size, bond]`. Adding companies means updating both.
- `mart_sector_relative_strength` compares symbols with role `sector`/`size`/`bond` to SPY over
  21/63/126 trading days. Reuse that return math.

## Decisions to confirm with the user BEFORE writing code

Ask these together, with the default in parentheses:

1. **Tiingo plan limits.** Company prices mean roughly 200 more symbols. Tiingo's free tier caps unique
   symbols per month and requests per hour/day, so the first backfill may need to be spread over several
   runs. Ask which plan they're on and check the current limits on Tiingo's pricing page. Don't guess.
2. **Which ETFs to drill into.** (Default: the four sector SPDRs XLK, XLF, XLE, XLU, ~200 companies
   total. Skip IWM (~2,000 holdings), TLT (bonds, no companies), and QQQ/DIA for v1.)
3. **How far back company history goes.** (Default: 2015-01-01, not the 1990 ETF backfill, to save API calls.)
4. **Industry level between sector and company.** (Default: not in v1. See "Later" at the end.)

## B1 — Ingest ETF holdings

New file `ingest/batch_etf_holdings.py` → table `beacon.bronze.etf_holdings_raw`.

- **Source:** State Street publishes daily holdings for SPDR ETFs as an .xlsx, at a URL like
  `https://www.ssga.com/us/en/intermediary/library-content/products/fund-data/etfs/us/holdings-daily-us-en-xlk.xlsx`.
  **Check the URL and the file layout first** (header rows to skip, column names). Don't assume them.
- **Columns:** `as_of_date` (from the file header), `etf_symbol`, `holding_ticker`, `holding_name`,
  `weight` (store as a fraction, 0.12 = 12%), `shares_held`, `_ingested_at`.
- **Clean it:** drop cash/futures/blank-ticker rows. Normalize tickers to Tiingo's format (e.g. `BRK.B` →
  `BRK-B`; check how Tiingo spells share classes against `tickers_universe`). Log any holding with no
  match in `tickers_universe` instead of dropping it silently.
- **Write mode:** append by `as_of_date` (MERGE on `etf_symbol, as_of_date, holding_ticker`), so membership
  history builds up over time.
- **Schedule:** weekly is enough. Add it as a task in `resources/beacon_universe_weekly.job.yml` (needs
  `openpyxl` as an environment dependency) **before** anything that reads it.
- Add the source to `dbt/models/staging/_sources.yml`.

## B2 — Load company prices and metadata

- `ingest/batch_tiingo_eod.py`: build the symbol list as `WATCHLIST` **plus** the distinct tickers from the
  latest `as_of_date` in `etf_holdings_raw`. Companies backfill from the start date the user chose (separate
  constant from `BACKFILL_START`). The corporate-action full re-pull should also use the company start date
  for companies. Respect rate limits: throttle, catch HTTP 429, and resume on the next run through the
  existing watermark logic rather than failing the job.
- `ingest/batch_tiingo_tickers.py`: fetch metadata (name, description) for the same company tickers so
  `dim_symbol` has names to show.
- **Leave the Finnhub stream alone**: company intraday data is out of scope.
- Search the repo for every other watchlist assumption (`WATCHLIST`, freshness/quality checks in `agent/`,
  `resources/beacon_quality.job.yml`) and decide case by case. For example, a per-symbol freshness check
  will start failing for a company that gets delisted or leaves the index. Tell the user what you changed and why.

## B3 — dbt models

1. **`dim_symbol`:** add `role = 'company'` for symbols that come from holdings. `segment` for a company
   = its parent sector's segment (e.g. "Technology"). Update the `accepted_values` test.
2. **New `int_symbol_returns`** (intermediate): `symbol, obs_date, adj_close, return_1m, return_3m,
   return_6m`, using the same LAG(21/63/126) math as `mart_sector_relative_strength`. Don't refactor the
   existing mart onto it in this change, since the live dashboard depends on it. Note it as a follow-up.
3. **New `dim_symbol_hierarchy`:** one row per parent → child edge.

   | column | meaning |
   |---|---|
   | `parent_symbol` | SPY, or a sector ETF |
   | `child_symbol` | a sector ETF, or a company |
   | `level` | 1 = child of SPY, 2 = company in a sector |
   | `weight` | the child's weight in the parent (NULL for level 1, since sector ETFs aren't SPY holdings) |
   | `has_children` | true if the child is itself a parent (drives drill vs. leaf in the dashboard) |

   Level 1 = SPY → each symbol with role `sector`/`size`/`bond`, matching the current leaderboard.
   Level 2 = sector ETF → companies from the latest holdings snapshot.
   Tests: unique on `(parent_symbol, child_symbol)`, not_null, relationships to `dim_symbol` on both columns.
4. **New `mart_drilldown_relative_strength`:** grain `(parent_symbol, child_symbol, obs_date)`.
   Join `dim_symbol_hierarchy` → `int_symbol_returns` for the child and again for the parent on the same date.
   Columns: child and parent returns, `rel_1m/3m/6m = child − parent`, `rank_1m/3m/6m` **within
   (parent_symbol, obs_date)** (1 = strongest, NULLs unranked, same pattern as the existing mart),
   `weight`, `has_children`, and the child's `above_sma_200` and `drawdown` from `mart_market_daily`.
   Size check: ~200 symbols × ~2,700 days ≈ 0.5M rows, so a plain table is fine.
   Tests: unique on the grain, not_null on keys.
5. Document every new column in the `.yml` files in the same voice as the existing ones, and update
   `README.md` (watchlist/marts tables) and `docs/architecture_guide.md` (gold models table).

**Known caveat (put it in the model's header comment):** applying today's holdings to past dates
creates survivorship bias. A company's history only "counts" if it's in the ETF now. That's fine for
"who's leading this sector lately", but not for backtests.

Run `dbt build` on the new models and their parents. Spot-check results: ranks within XLK on the latest
date look plausible, `rel_*` is near 0 for the biggest holdings, and every sector has children.

## B4 — Dashboard: one "Drill-down" page that works at every level

### Datasets

- **`drill_children`**: `mart_drilldown_relative_strength` at the latest `obs_date`, joined to `dim_symbol`
  for labels: `parent_symbol`, `child_symbol`, `child_label` (e.g. "Apple (AAPL)", or the sector name for
  ETFs), `level`, `weight`, `rel_1m`, `rel_3m`, `rel_6m`, `rank_3m`, `has_children`, `above_sma_200`,
  `drawdown`, plus `drill_url` (see interaction below).
- **`drill_rotation_weekly`**: weekly 1-month rank within parent, same pattern as `sector_rotation_weekly`,
  **limited to the top 15 children by weight** per parent. A 70-row heatmap is unreadable.
- **`company_trend`**: `mart_market_daily` joined to `dim_symbol_hierarchy` so each row carries
  `parent_symbol`: `obs_date, symbol, parent_symbol, adj_close, sma_50, sma_200, drawdown`.

### Widgets (top to bottom)

1. Filter **"Drill into"**: single-select on `parent_symbol`, default **SPY**, applied to `drill_children`
   and `drill_rotation_weekly`. SPY shows sectors; XLK shows tech companies. Same page, any level.
2. Leaderboard bar: `rel_3m` by `child_label`, top and bottom 10 when there are more than 20 children.
   Leading/lagging colors match the overview page.
3. Rotation heatmap from `drill_rotation_weekly` (same look as the overview heatmap).
4. Table of all children: label, weight, rel_1m/3m/6m, above 200-day, drawdown, with the label as a link (below).
5. Filter **"Company"**: single-select on `symbol`, applied to `company_trend`, with its options limited to
   the current parent's children if the dashboard supports cascading filters.
6. Company price line (adj_close, sma_50, sma_200) and drawdown area, same specs as A1/A3.

### How clicking drills down. Pick the first option that works and tell the user which one you used.

1. **Native drill-through.** If this workspace's AI/BI dashboards offer drill-through to another page
   (look in the widget's interaction settings; check the current Databricks docs), set the overview
   heatmap and leaderboard to drill to the Drill-down page, passing `symbol` → "Drill into", and the
   Drill-down page's own charts to drill to themselves, passing `child_symbol` → "Drill into".
   Rename fields so they match if the mapping requires it.
2. **Link column (works anywhere).** Dashboard filter values can be set in the page URL. Find the exact
   format by asking the user to set "Drill into" = XLK in the browser and paste the resulting URL.
   Then build `drill_url` in SQL: rows with `has_children` link to the same page with
   "Drill into" = `child_symbol` (true recursion: one page, any depth), and leaf rows link with
   "Company" = `child_symbol`. Use the table column's `link.templatedURL` = `{{drill_url}}`.
3. **Fallback:** filters only (pick the parent, then the company). This still works, just with more clicks.

Also add a text widget on the Overview page under the heatmap: "Drill into a sector → Drill-down page".

### Part B done when

- [ ] User answered the 4 decisions; holdings ingest verified against the real file.
- [ ] Prices and metadata loaded for the chosen companies within rate limits; no existing check broken (or changed knowingly).
- [ ] New dbt models built with passing tests; README and architecture guide updated.
- [ ] Drill-down page works at level 1 (SPY → sectors) and level 2 (XLK → companies), and a company trend shows.
- [ ] The user has seen it in the browser before you publish or deploy anything.
- [ ] Changes on a feature branch; commit only when the user asks.

## Later (not v1, just mention it to the user)

- **Industry level** (e.g. Tech → Semiconductors → NVDA): insert industry nodes between sector and company
  in `dim_symbol_hierarchy`. One free classification source is the SEC's SIC code in
  `https://data.sec.gov/submissions/CIK##########.json` (SEC requires a User-Agent with the user's
  contact info, so ask the user what to put there). Industry "returns" would be weight-averaged from
  their companies, since there's no ETF to price them.
- Point `mart_sector_relative_strength` at `int_symbol_returns` to remove the duplicated return math.
- More parents: QQQ, DIA, IWM (top N by weight).
