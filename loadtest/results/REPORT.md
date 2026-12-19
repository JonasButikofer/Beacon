# Load test results

Run on 19 December 2026 against the paid workspace. Data was scaled by cloning real rows (see [README](../README.md)). The largest run held about 900 million raw rows: 64M daily ETF bars, 594M company bars and 249M trades. The warehouse was a serverless 2X-Small, the size production uses, unless a row says otherwise.

## Verdict

The platform handles roughly a billion rows with modest compute. It would not handle an enterprise workload as written, for four reasons that have nothing to do with raw capacity:

1. **One model rebuilds all history every run.** `stg_company_prices` and `stg_trades` took 62% of all model time at 1000x (725 s and 713 s on 2X-Small). `stg_trades` is incremental, so that was its first load and it was cheap on the rerun. `stg_company_prices` is a full rebuild with a window function over all history by design, so that cost comes back every morning.
2. **The no-change rerun took 1,428 s, longer than the 967 s first build.** `stg_company_prices` alone took 1,398 s, and `mart_macro_market_signals` took 1,238 s against 56 s the first time. That second number looks like queueing on a single small cluster with 4 dbt threads. It is one run, so treat it as noise to confirm, not as a model problem.
3. **Real ingest is limited by the APIs, not by Databricks.** Auto Loader loaded 24.9M events in 54 seconds (about 460,000 rows a second), roughly 8,000 times the 55 rows a second the live feed produced. But Tiingo's free plan allows 50 requests an hour, so company prices fill in at 30 symbols a day.
4. **The WebSocket consumer is one Python process.** On this machine its parse-and-write path handled about 86,000 trades a second. At its current 500-row flush that is about 170 small files a second, which Auto Loader would then have to list. It needs a larger flush size or several consumers.

What scaled well: dbt time grew about 10.7x for 1000x more data (90 s to 967 s), because the small run is mostly fixed overhead. `mart_market_daily` grew 5x. At 10x and above, 84 of 86 tests passed; the two failures are `relationships` tests that synthetic symbols cannot satisfy. Test time only doubled.

## Cost

About **$6.45 estimated** for the load test, against a $15 cap. That counts statement and job time at list price and leaves out warehouse start-up and the 1 minute idle before auto-stop. Databricks' own billing table lags by many hours: on the morning of 19 December it showed only the previous day's usage (SQL $0.60, jobs $0.42), so the load-test cost is not confirmed yet. Re-check `system.billing.usage` for 19 December.

## Scale ladder

| Scale | markets_raw | company_prices_raw | quotes_raw | dbt run | dbt re-run, no new data | dbt test | tests (pass/fail) |
|---|---|---|---|---|---|---|---|
| 1x | 63,771 | 593,893 | 248,716 | 90s | 67s | 63s | 86/0 |
| 10x | 637,710 | 5,938,930 | 2,487,160 | 93s | 59s | 67s | 84/2 |
| 100x | 6,377,100 | 59,389,300 | 24,871,600 | 148s | 120s | 67s | 84/2 |
| 1000x | 63,771,000 | 593,893,000 | 248,716,000 | 967s | 1428s | 124s | 84/2 |

## Slowest models at 1000x (seconds, and growth versus 1x)

| Model | 1x | 1000x | Growth |
|---|---|---|---|
| stg_company_prices | 18.8 | 724.75 | 38.6x |
| stg_trades | 10.62 | 713.49 | 67.2x |
| stg_markets | 9.3 | 182.98 | 19.7x |
| mart_company_daily | 12.53 | 171.44 | 13.7x |
| mart_intraday_bars | 11.6 | 128.4 | 11.1x |
| int_symbol_returns | 7.65 | 122.43 | 16.0x |
| mart_market_daily | 12.46 | 62.34 | 5.0x |
| mart_macro_market_signals | 15.43 | 55.67 | 3.6x |
| mart_sector_relative_strength | 13.61 | 39.61 | 2.9x |
| mart_drilldown_relative_strength | 18.79 | 37.53 | 2.0x |

## Same 1000x build on a Medium warehouse

Full refresh: 406s (2X-Small: 967s). Slowest: stg_company_prices 343s, stg_trades 266s, stg_markets 104s, int_symbol_returns 30s.

## Streaming ingest (Auto Loader)

| Scale | rows | files | run time | rows/second | result |
|---|---|---|---|---|---|
| 100x | 24,871,600 | 497 | 54s | 460,585 | SUCCESS |

## Concurrent queries

| Scale | Warehouse | Users | Queries | Errors | Queries/s | p50 | p95 | Max |
|---|---|---|---|---|---|---|---|---|
| 1000x | 2X-Small_1c | 1 | 10 | 0 | 1.23 | 0.6s | 1.0s | 1.57s |
| 1000x | 2X-Small_1c | 5 | 50 | 0 | 6.56 | 0.61s | 0.8s | 0.92s |
| 1000x | 2X-Small_1c | 10 | 100 | 0 | 10.68 | 0.74s | 0.97s | 1.25s |
| 1000x | 2X-Small_1c | 25 | 250 | 0 | 12.59 | 0.91s | 4.18s | 5.17s |
| 1000x | 2X-Small_1c | 50 | 500 | 0 | 14.19 | 0.92s | 8.08s | 9.47s |
| 1000x | 2X-Small_3c | 25 | 250 | 0 | 13.32 | 0.68s | 4.6s | 8.07s |
| 1000x | 2X-Small_3c | 50 | 500 | 0 | 26.68 | 0.83s | 4.78s | 9.58s |
| 1000x | Medium_1c | 25 | 250 | 0 | 24.43 | 0.49s | 1.91s | 3.0s |
| 1000x | Medium_1c | 50 | 500 | 0 | 28.62 | 0.42s | 5.13s | 7.45s |

Estimated spend: $6.45


## What the numbers say

- **Scaling up works but is not linear.** The same 1000x build took 406 s on a Medium warehouse against 967 s on 2X-Small: 2.4x faster for 6x the compute. The two big models still took 343 s and 266 s, so a bigger warehouse is not a substitute for making them incremental.
- **Dashboard-style queries are cheap.** Aggregates and lookups on the 64M-row gold table returned in about a second. On one 2X-Small cluster, p95 stayed under 1 second up to 10 users and reached 4.2 s at 25 and 8.1 s at 50. Autoscaling to 3 clusters cut p95 at 50 users to 4.8 s and doubled throughput. A Medium cluster gave similar throughput (28.6 queries a second).
- **Tests are not the bottleneck.** `dbt test` took 63 s at 1x and 124 s at 1000x.

## What this does not show

- **Agents.** The LLM agents were not load-tested. Their cost is API calls (about $0.20 per incident plus about $0.20 of warehouse time), so 100 incidents a day would be about $40 a day, if they ran one after another in separate sandboxes.
- **A real day of new data.** Every scale was a first load or a no-new-data rerun. A normal day adds a small increment on top of a large history, which only the incremental models are built for.
- **The network path.** The consumer benchmark is local CPU only. It has no WebSocket, no volume writes and no real Finnhub rate.
- **Sector and drill-down marts.** Synthetic symbols do not match the hardcoded roles in `dim_symbol`, so these marts only processed the 9 real symbols at every scale. Their timings say nothing about scale.
- **Query mix.** Three query shapes, result cache turned off. A first run with the cache on was discarded because it was flattering. Heavy joins or window functions across the 594M-row company table were not part of it.
- **Each number is a single run.** There was no repeat, so the rerun anomaly above could not be separated from noise.

## Next steps worth doing

1. Make `stg_company_prices` incremental, or partition-overwrite only the symbols that received new rows, then re-run the 1000x rerun to see whether the 1,398 s goes away.
2. Raise `FLUSH_MAX_MESSAGES` for the consumer and re-run `consumer_bench.py` to pick a value.
3. Repeat the 1000x rerun two or three times to measure the noise.
4. Re-check billing in a day and replace the estimate with the actual figure.

## Reproduce

See [../README.md](../README.md). The harness drops its own schemas (`cleanup`), and the dedicated test warehouse was deleted after the run.
