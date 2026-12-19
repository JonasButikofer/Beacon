# Load test

Answers one question: what happens to Beacon's pipeline and warehouse when the data is 10, 100 and 1000 times bigger?

The harness is [run_loadtest.py](run_loadtest.py). It builds a scratch schema `beacon.lt_<tag>_<k>x`, then measures:

1. **dbt**: wall time and per-model time for `dbt run`, a second run with no new data, and `dbt test`.
2. **Streaming ingest**: synthetic JSON files in a scratch volume loaded by the real `stream_finnhub_autoloader.py`.
3. **Concurrency**: p50 and p95 latency for typical gold queries at 1, 5, 10 and 25 parallel users.

Scale k copies the real rows of `markets_raw`, `company_prices_raw` and `quotes_raw` k times with new symbol names. Production tables are only read. A budget tracker stops the run at `LOADTEST_CAP_USD` (default $15) using an estimate of warehouse time times the list price.

Results are in [results/REPORT.md](results/REPORT.md). `python report.py` prints the tables from `results/*.json`. The Medium warehouse and 50-user rows come from `resize` and the `--users` option.

What this does not cover: the LLM agents. Their load is API calls, about $0.20 per incident, not data volume. Synthetic symbols also don't match the hardcoded role mapping in `dim_symbol`, so the sector and drill-down marts see only the real symbols at every scale.
