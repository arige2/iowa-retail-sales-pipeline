"""Checks after CI has run: sample data -> load_postgres -> dbt build -> AI user.

Only runs on CI (CI=true), where the database holds the planted sample from src/make_sample_data.py.
"""
import os

import psycopg
import pytest

from make_sample_data import EXPECTED

pytestmark = pytest.mark.skipif(os.getenv("CI") != "true", reason="needs the CI sample database")


@pytest.fixture(scope="module")
def conn():
    with psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"), port=os.getenv("POSTGRES_PORT", "5434"),
        user=os.environ["POSTGRES_USER"], password=os.environ["POSTGRES_PASSWORD"],
        dbname=os.environ["POSTGRES_DB"],
    ) as c:
        yield c


def test_loader_caught_every_planted_problem(conn):
    exact, key, rejected, returns = conn.execute(
        "select sum(exact_dups), sum(key_dups), sum(rejected), sum(returns) from raw.load_audit"
    ).fetchone()
    assert (exact, key, rejected, returns) == (
        EXPECTED["exact_dups"], EXPECTED["key_dups"], EXPECTED["rejected"], EXPECTED["returns"]
    )


def test_gold_table_has_every_loaded_row(conn):
    loaded = conn.execute("select sum(loaded) from raw.load_audit").fetchone()[0]
    facts = conn.execute("select count(*) from marts.fct_sales").fetchone()[0]
    assert facts == loaded > 0


def test_missing_counties_were_filled(conn):
    unknown = conn.execute("select count(distinct store_no) from marts.fct_sales where county_fips = '00000'").fetchone()[0]
    assert unknown == 1


def test_ai_reader_can_read_but_not_write():
    with psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"), port=os.getenv("POSTGRES_PORT", "5434"),
        user="ai_reader", password=os.environ["AI_READER_PASSWORD"], dbname=os.environ["POSTGRES_DB"],
    ) as c:
        assert c.execute("select count(*) from marts.dim_county").fetchone()[0] == 100
        with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
            c.execute("delete from marts.dim_county")
        c.rollback()
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            c.execute("select count(*) from raw.iowa_sales")
