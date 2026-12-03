Fix note — stg_trades / mart_intraday_bars empty forever (commit 6b91c26)

Symptom: after turning beacon_stream back on, quotes_raw had thousands of trades but stg_trades and
mart_intraday_bars stayed at 0 rows on every dbt build. No error, builds "succeeded".

Cause: both are incremental models that filter on max() of their own table
(`_ingested_at > (select max(_ingested_at) from {{ this }})` and `trade_date >= (select max(bar_date) ...)`).
The first build ran while quotes_raw was empty, so the tables were created empty, max() is NULL,
and `> NULL` matches nothing. Every later incremental run added nothing.

Fix: coalesce the max to a floor date: coalesce(max(_ingested_at), timestamp'1900-01-01') in
dbt/models/staging/stg_trades.sql and coalesce(max(bar_date), date'1900-01-01') in
dbt/models/marts/mart_intraday_bars.sql. A full refresh is not needed after the fix.

Prevention: every incremental filter on max({{ this }}) needs a coalesce.
