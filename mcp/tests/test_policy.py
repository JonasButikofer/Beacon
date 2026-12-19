import pytest

from beacon_mcp.policy import sql_problem, table_ref


@pytest.mark.parametrize("sql", [
    "select * from beacon.gold.mart_market_daily limit 5",
    "  WITH x AS (select 1) select * from x;",
    "describe table beacon.gold.dim_symbol",
    "show tables in beacon.gold",
    "select 'drop table x; insert' as s",                    # keywords inside a string are data
    "select * from beacon.gold.dim_symbol -- delete later",  # and inside a comment
    "select ai_flag from t",                                  # a column named ai_* is fine
])
def test_allowed(sql):
    assert sql_problem(sql) is None


@pytest.mark.parametrize("sql, why", [
    ("delete from beacon.gold.dim_symbol", "Only SELECT"),
    ("with x as (select 1) insert into t select * from x", "INSERT"),
    ("select 1; drop table beacon.gold.dim_symbol", "one statement"),
    ("select * from t where 1=1 /* */ ; select 2", "one statement"),
    ("select secret('beacon', 'TIINGO_TOKEN')", "secret()"),
    ("select try_secret('beacon', 'x')", "try_secret()"),
    ("SELECT Secret ('beacon','x')", "secret()"),
    ("select * from read_files('/Volumes/beacon/bronze/quote_landing')", "read_files()"),
    ("select http_request(conn => 'x', method => 'GET', path => '/')", "http_request()"),
    ("select ai_query('m', 'hi')", "ai_query()"),
    ("create or replace table t as select 1", "Only SELECT"),
    ("select * from t; ", None),  # trailing semicolon alone is fine
])
def test_refused(sql, why):
    problem = sql_problem(sql)
    if why is None:
        assert problem is None
    else:
        assert problem and why in problem


@pytest.mark.parametrize("name, expected", [
    ("mart_market_daily", ("gold", "mart_market_daily")),
    ("silver.stg_markets", ("silver", "stg_markets")),
    ("beacon.ops.dq_results", ("ops", "dq_results")),
    ("`Gold.Dim_Symbol`", ("gold", "dim_symbol")),
])
def test_table_ref(name, expected):
    assert table_ref(name) == expected


@pytest.mark.parametrize("name", [
    "system.billing.usage",
    "other.gold.t",
    "gold.t; drop table x",
    "gold.t limit 1",
    "information_schema.tables",
])
def test_table_ref_refused(name):
    with pytest.raises(ValueError):
        table_ref(name)
