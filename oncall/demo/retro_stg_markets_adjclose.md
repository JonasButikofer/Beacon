# Retro: stg_markets failed after a column rename (Dec 8)

**What happened:** A commit ("Read adjusted close with Tiingo's field name") changed
`dbt/models/staging/stg_markets.sql` to read `adjClose`. The bronze table
`markets_raw` names that column `adj_close`, so dbt build failed:

    [UNRESOLVED_COLUMN.WITH_SUGGESTION] ... name `adjClose` cannot be resolved.
    Did you mean one of the following? [`adj_close`, ...]. SQLSTATE: 42703

stg_markets errored and 6 downstream models were skipped, so prices on the
dashboard went stale.

**Root cause:** The rename assumed bronze keeps Tiingo's camelCase API names.
It doesn't. Ingest writes snake_case columns.

**Fix:** Read `adj_close` again in stg_markets.sql. `dbt build -s +stg_markets+` passes.

**Prevention:** Run `DESCRIBE beacon.bronze.markets_raw` before renaming a staging column.
