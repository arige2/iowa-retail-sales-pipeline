"""Golden questions: ask the AI questions whose right answer we already know, and compare.

Each case has a question and a reference SQL written by hand. The test runs both and checks that
every column of the reference answer also appears in the AI's answer (same values, any order).
Needs Postgres + Ollama running locally, so it is skipped automatically in CI.
Run: pytest tests/test_golden_questions.py -v
"""
import math
import os

import pytest
import requests

import ask

GOLDEN = [
    (
        "Which 5 counties had the highest total sales?",
        """select c.county_name, sum(f.sales_dollars) from marts.fct_sales f
           join marts.dim_county c using (county_fips) group by 1 order by 2 desc limit 5""",
    ),
    (
        "What were total sales by month in 2025?",
        """select to_char(sale_date, 'YYYY-MM'), sum(sales_dollars) from marts.fct_sales
           where sale_date between '2025-01-01' and '2025-12-31' group by 1""",
    ),
    (
        "What were total sales in Polk county in 2025?",
        """select sum(f.sales_dollars) from marts.fct_sales f join marts.dim_county c using (county_fips)
           where c.county_name = 'POLK' and f.sale_date between '2025-01-01' and '2025-12-31'""",
    ),
    (
        "Which 3 categories sold the most bottles?",
        """select p.category_name from marts.fct_sales f join marts.dim_product p using (item_no)
           group by 1 order by sum(f.sales_bottles) desc limit 3""",
    ),
    (
        "How many different stores placed orders?",
        "select count(distinct store_no) from marts.fct_sales",
    ),
    (
        "Which vendor had the highest total sales dollars?",
        """select p.vendor_name from marts.fct_sales f join marts.dim_product p using (item_no)
           group by 1 order by sum(f.sales_dollars) desc limit 1""",
    ),
    (
        "Which county had the highest sales per person in 2025?",
        """select county_name from marts.agg_county_month where year_month like '2025-%'
           group by county_name, population order by sum(sales_dollars) / max(population) desc limit 1""",
    ),
    (
        "What was the total gross profit in March 2026?",
        """select sum(gross_profit) from marts.fct_sales
           where sale_date between '2026-03-01' and '2026-03-31'""",
    ),
]


def _normalize(value):
    if value is None:
        return None
    if isinstance(value, (int, float)) or type(value).__name__ == "Decimal":
        return float(value)
    return str(value).strip().upper()


def _same(a, b) -> bool:
    if isinstance(a, float) and isinstance(b, float):
        return math.isclose(a, b, rel_tol=1e-4, abs_tol=0.5)
    return a == b


def _column(rows, i):
    values = [_normalize(r[i]) for r in rows]
    return sorted(values, key=lambda v: (v is None, str(type(v)), v if v is not None else 0))


def answers_match(ref_rows, ai_rows) -> bool:
    """True when the AI answer has the same number of rows and contains every reference column."""
    if len(ref_rows) != len(ai_rows):
        return False
    if not ref_rows:
        return True
    ai_columns = [_column(ai_rows, j) for j in range(len(ai_rows[0]))]
    for i in range(len(ref_rows[0])):
        ref_col = _column(ref_rows, i)
        if not any(len(c) == len(ref_col) and all(_same(x, y) for x, y in zip(ref_col, c)) for c in ai_columns):
            return False
    return True


@pytest.fixture(scope="module")
def conn():
    if not os.getenv("AI_READER_PASSWORD"):
        pytest.skip("AI_READER_PASSWORD not set")
    try:
        requests.get(f"{ask.OLLAMA_URL}/api/tags", timeout=3).raise_for_status()
    except requests.RequestException:
        pytest.skip("Ollama is not running")
    try:
        c = ask.db_connect()
    except Exception as err:
        pytest.skip(f"database not reachable: {err}")
    yield c
    c.close()


@pytest.mark.parametrize("question,reference_sql", GOLDEN, ids=[q for q, _ in GOLDEN])
def test_golden_question(conn, question, reference_sql):
    _, ref_rows = ask.run_sql(conn, reference_sql)
    result = ask.ask(question, conn=conn)
    assert answers_match(ref_rows, result["rows"]), f"AI SQL was:\n{result['sql']}\nAI rows: {result['rows'][:5]}"


def test_answers_match_helper():
    assert answers_match([("POLK", 10.0)], [(10.004, "polk", "extra")])
    assert not answers_match([("POLK",)], [("LINN",)])
    assert not answers_match([("POLK",), ("LINN",)], [("POLK",)])
