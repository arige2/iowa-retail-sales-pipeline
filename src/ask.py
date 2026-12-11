"""Ask the Iowa sales data a question in plain English; a local AI model writes the SQL.

How it works:
  1. Read the table and column names of the gold (marts) schema from Postgres.
  2. Send them + the question to a local model running in Ollama; it answers with one SQL query.
  3. Check the SQL with simple safety rules (one SELECT only, marts tables only).
  4. Run it as the read-only database user ai_reader. If Postgres returns an error,
     send the error back to the model once so it can fix its own query.

Usage: python src/ask.py "Which 5 counties had the highest sales in 2025?"
"""
import os
import re
import sys

import psycopg
import requests
from dotenv import find_dotenv, load_dotenv

load_dotenv(find_dotenv(usecwd=True))

OLLAMA_URL = os.getenv("OLLAMA_URL", "http://localhost:11434")
MODEL = os.getenv("OLLAMA_MODEL", "qwen2.5-coder:3b")
MAX_ROWS = 50

HINTS = """Facts about the data:
- marts.fct_sales has one row per invoice line: what an Iowa liquor store ordered from the state.
  sale_date is the order date (Aug 2024 to Mar 2026). sales_dollars is the money, sales_bottles the bottles.
  Returns have negative values (is_return = true). gross_profit is only filled from Jul 2025 on.
- Join fct_sales to marts.dim_county on county_fips, marts.dim_store on store_no, marts.dim_product on item_no.
- There is NO vendor or category table: vendor_name and category_name are columns of marts.dim_product.
- marts.dim_date has date_day, year, month_num, year_month ('2025-07'), day_name, is_weekend.
- marts.agg_county_month is a ready summary per county and year_month (sales_dollars, population,
  dollars_per_person, snow_days). Prefer it for county + month questions.
- County and category names are UPPER CASE, for example 'POLK', 'AMERICAN VODKAS'."""

RULES = """Write ONE PostgreSQL SELECT query that answers the question.
Rules: use only the tables listed; always write the schema name (marts.); never change data;
round money to 2 decimals; add ORDER BY and LIMIT 20 when listing rows.
Answer with the SQL only, inside a ```sql code block, no explanation."""

FORBIDDEN = re.compile(
    r"\b(insert|update|delete|merge|drop|alter|create|truncate|grant|revoke|copy|call|do|"
    r"vacuum|analyze|set|reset|lock|listen|notify|pg_sleep|pg_read_file|pg_ls_dir|lo_import|dblink)\b",
    re.IGNORECASE,
)


def db_connect() -> psycopg.Connection:
    """Connect as the read-only AI user, never as the owner."""
    conn = psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5434"),
        user="ai_reader",
        password=os.environ["AI_READER_PASSWORD"],
        dbname=os.environ["POSTGRES_DB"],
    )
    conn.read_only = True  # second lock: every transaction is READ ONLY
    return conn


def schema_text(conn: psycopg.Connection) -> str:
    """List every marts table with its columns, e.g. marts.dim_county(county_fips text, ...)."""
    rows = conn.execute(
        """select table_name, string_agg(column_name || ' ' || data_type, ', ' order by ordinal_position)
           from information_schema.columns
           where table_schema = 'marts'
           group by table_name order by table_name"""
    ).fetchall()
    conn.rollback()
    return "\n".join(f"marts.{table}({cols})" for table, cols in rows)


def call_model(messages: list[dict]) -> str:
    """Send the chat to Ollama and return the model's reply text."""
    resp = requests.post(
        f"{OLLAMA_URL}/api/chat",
        json={"model": MODEL, "messages": messages, "stream": False, "options": {"temperature": 0}},
        timeout=180,
    )
    resp.raise_for_status()
    return resp.json()["message"]["content"]


def extract_sql(reply: str) -> str:
    """Take the SQL out of a ```sql ... ``` block (or the whole reply) and drop the last semicolon."""
    match = re.search(r"```(?:sql)?\s*(.*?)```", reply, re.DOTALL | re.IGNORECASE)
    sql = match.group(1) if match else reply
    return sql.strip().rstrip(";").strip()


def check_sql(sql: str) -> None:
    """Safety rules. Raises ValueError when the query is not a single read-only SELECT on marts."""
    if not sql:
        raise ValueError("empty query")
    if ";" in sql:
        raise ValueError("only one statement is allowed")
    if not re.match(r"^\s*(select|with)\b", sql, re.IGNORECASE):
        raise ValueError("query must start with SELECT or WITH")
    bad = FORBIDDEN.search(sql)
    if bad:
        raise ValueError(f"forbidden keyword: {bad.group(0)}")
    if re.search(r"\b(raw|staging|public|information_schema|pg_catalog)\.", sql, re.IGNORECASE):
        raise ValueError("only marts tables are allowed")


def run_sql(conn: psycopg.Connection, sql: str) -> tuple[list[str], list[tuple]]:
    """Run the query and return (column names, up to MAX_ROWS rows). Always ends with a rollback."""
    try:
        cur = conn.execute(sql)
        columns = [d.name for d in cur.description]
        return columns, cur.fetchmany(MAX_ROWS)
    finally:
        conn.rollback()


def ask(question: str, conn: psycopg.Connection | None = None) -> dict:
    """Question in, answer out: {'question', 'sql', 'columns', 'rows', 'attempts'}."""
    own_conn = conn is None
    conn = conn or db_connect()
    try:
        messages = [
            {"role": "system", "content": f"{RULES}\n\nTables:\n{schema_text(conn)}\n\n{HINTS}"},
            {"role": "user", "content": question},
        ]
        for attempt in (1, 2):
            reply = call_model(messages)
            sql = extract_sql(reply)
            try:
                check_sql(sql)
                columns, rows = run_sql(conn, sql)
                return {"question": question, "sql": sql, "columns": columns, "rows": rows, "attempts": attempt}
            except (ValueError, psycopg.Error) as err:
                if attempt == 2:
                    raise RuntimeError(f"could not answer after 2 tries. Last SQL:\n{sql}\nError: {err}") from err
                messages += [
                    {"role": "assistant", "content": reply},
                    {"role": "user", "content": f"That query failed with: {err}\nFix it. Reply with the SQL only."},
                ]
    finally:
        if own_conn:
            conn.close()


def main() -> None:
    if len(sys.argv) < 2:
        raise SystemExit('usage: python src/ask.py "your question"')
    result = ask(" ".join(sys.argv[1:]))
    print(f"\nSQL (attempt {result['attempts']}):\n{result['sql']}\n")
    print(" | ".join(result["columns"]))
    for row in result["rows"]:
        print(" | ".join("" if v is None else str(v) for v in row))
    print(f"\n{len(result['rows'])} rows (max {MAX_ROWS})")


if __name__ == "__main__":
    main()
