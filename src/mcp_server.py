"""MCP server: lets any MCP app (Claude Desktop, IDEs, agents) query the Iowa sales gold tables safely.

Tools:
  list_tables   - the marts tables and their columns
  run_query     - run one read-only SELECT (same safety rules and read-only user as ask.py)
  ask_local_ai  - ask the local Ollama model a question; it writes and runs the SQL

Start (Claude Desktop starts it for you): python src/mcp_server.py
"""
from pathlib import Path

from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parents[1] / ".env")

from mcp.server.fastmcp import FastMCP  # noqa: E402

import ask  # noqa: E402

mcp = FastMCP("iowa-retail")


def as_markdown(columns: list[str], rows: list[tuple]) -> str:
    lines = ["| " + " | ".join(columns) + " |", "|" + "---|" * len(columns)]
    lines += ["| " + " | ".join("" if v is None else str(v) for v in row) + " |" for row in rows]
    return "\n".join(lines) + f"\n\n{len(rows)} rows (max {ask.MAX_ROWS})"


@mcp.tool()
def list_tables() -> str:
    """List the Iowa liquor sales tables (schema marts) with their columns, plus notes about the data.
    Call this first, before writing SQL."""
    with ask.db_connect() as conn:
        return ask.schema_text(conn) + "\n\n" + ask.HINTS


@mcp.tool()
def run_query(sql: str) -> str:
    """Run ONE read-only PostgreSQL SELECT on the marts tables and return up to 50 rows as a table.
    Always use the schema name, e.g. marts.fct_sales. Writes are refused."""
    sql = ask.extract_sql(sql)
    try:
        ask.check_sql(sql)
    except ValueError as err:
        return f"Refused by safety rules: {err}"
    with ask.db_connect() as conn:
        try:
            columns, rows = ask.run_sql(conn, sql)
        except Exception as err:
            return f"Database error: {err}"
    return as_markdown(columns, rows)


@mcp.tool()
def ask_local_ai(question: str) -> str:
    """Ask a question in plain English. A local AI model (Ollama) writes the SQL, it is checked and run,
    and the SQL plus the answer table are returned."""
    try:
        result = ask.ask(question)
    except Exception as err:
        return f"Could not answer: {err}"
    return f"SQL:\n```sql\n{result['sql']}\n```\n\n" + as_markdown(result["columns"], result["rows"])


if __name__ == "__main__":
    mcp.run()
