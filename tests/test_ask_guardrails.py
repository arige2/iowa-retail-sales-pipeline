"""Unit tests for the AI assistant's safety rules. No database or AI needed, so they run in CI."""
import pytest

from ask import check_sql, extract_sql

SAFE = [
    "select 1",
    "SELECT county_name FROM marts.dim_county ORDER BY 1 LIMIT 5",
    "with t as (select 1 as x) select * from t",
    "select last_update, offset_days from marts.t offset 5",
]

UNSAFE = [
    "delete from marts.fct_sales",
    "update marts.dim_county set county_name = 'X'",
    "drop table marts.fct_sales",
    "select 1; drop table marts.fct_sales",
    "select * from raw.iowa_sales",
    "select * from staging.stg_sales",
    "select pg_sleep(60)",
    "with x as (delete from marts.fct_sales returning *) select * from x",
    "",
]


@pytest.mark.parametrize("sql", SAFE)
def test_safe_queries_pass(sql):
    check_sql(sql)


@pytest.mark.parametrize("sql", UNSAFE)
def test_unsafe_queries_are_blocked(sql):
    with pytest.raises(ValueError):
        check_sql(sql)


def test_extract_sql_from_code_block():
    reply = "Here you go:\n```sql\nselect 1;\n```\nHope it helps"
    assert extract_sql(reply) == "select 1"


def test_extract_sql_without_code_block():
    assert extract_sql("select 2;") == "select 2"
