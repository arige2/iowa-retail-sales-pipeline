"""Validate, deduplicate and load bronze Parquet into PostgreSQL (schema raw).

For each month folder in data/bronze/iowa_sales:
  1. Read the Parquet file(s) for that month.
  2. Convert text to real types (dates, numbers) and trim spaces.
  3. Remove exact duplicate rows, then keep one row per (invoice_id, item_no).
  4. Validate: rows that break a hard rule go to raw.iowa_sales_rejects with a reason.
     Softer problems are kept but flagged (missing county, missing prices, dollars mismatch).
  5. Replace that month in raw.iowa_sales using fast COPY, and record counts in raw.load_audit.
Months already in raw.load_audit are skipped, unless --force is given.
"""
import argparse
import io
import logging
import os
import time
from pathlib import Path

import pandas as pd
import psycopg
import pyarrow.parquet as pq
from dotenv import find_dotenv, load_dotenv

BRONZE_DIR = Path("data/bronze/iowa_sales")
SOURCE_COLUMNS = [
    "invoice_id", "ordered_on", "store_no", "store_name", "store_address",
    "store_city", "store_zip_code", "county_fips_code", "county_name",
    "category_code", "category_name", "vendor_number", "vendor_name",
    "item_no", "im_desc", "pack", "bottle_volume_ml", "state_bottle_cost",
    "state_bottle_retail", "sales_bottles", "sales_dollars", "sales_liters",
    "sales_gallons",
]
NUMERIC_COLUMNS = [
    "pack", "bottle_volume_ml", "state_bottle_cost", "state_bottle_retail",
    "sales_bottles", "sales_dollars",
]
REQUIRED_COLUMNS = ["invoice_id", "item_no", "ordered_on", "store_no"]

LOAD_COLUMNS = [
    "invoice_id", "item_no", "ordered_on", "month", "store_no", "store_name",
    "store_address", "store_city", "store_zip_code", "county_fips_code",
    "county_name", "category_code", "category_name", "vendor_number",
    "vendor_name", "im_desc", "pack", "bottle_volume_ml", "state_bottle_cost",
    "state_bottle_retail", "sales_bottles", "sales_dollars", "sales_liters",
    "is_return", "flag_missing_county", "flag_missing_price",
    "flag_dollars_mismatch", "_source_file", "_ingested_at",
]

DDL = """
CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.iowa_sales (
    invoice_id            text NOT NULL,
    item_no               text NOT NULL,
    ordered_on            date NOT NULL,
    month                 text NOT NULL,
    store_no              text NOT NULL,
    store_name            text,
    store_address         text,
    store_city            text,
    store_zip_code        text,
    county_fips_code      text,
    county_name           text,
    category_code         text,
    category_name         text,
    vendor_number         text,
    vendor_name           text,
    im_desc               text,
    pack                  integer,
    bottle_volume_ml      numeric,
    state_bottle_cost     numeric(10,2),
    state_bottle_retail   numeric(10,2),
    sales_bottles         integer NOT NULL,
    sales_dollars         numeric(12,2) NOT NULL,
    sales_liters          numeric(12,3),
    is_return             boolean NOT NULL,
    flag_missing_county   boolean NOT NULL,
    flag_missing_price    boolean NOT NULL,
    flag_dollars_mismatch boolean NOT NULL,
    _source_file          text,
    _ingested_at          timestamptz,
    _loaded_at            timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (invoice_id, item_no)
);
CREATE INDEX IF NOT EXISTS iowa_sales_month_idx ON raw.iowa_sales (month);

CREATE TABLE IF NOT EXISTS raw.iowa_sales_rejects (
    month         text NOT NULL,
    reason        text NOT NULL,
    row_data      jsonb NOT NULL,
    _rejected_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS raw.load_audit (
    month           text PRIMARY KEY,
    rows_in         integer NOT NULL,
    exact_dups      integer NOT NULL,
    key_dups        integer NOT NULL,
    rejected        integer NOT NULL,
    loaded          integer NOT NULL,
    flagged_county  integer NOT NULL,
    flagged_price   integer NOT NULL,
    returns         integer NOT NULL,
    seconds         numeric(8,1) NOT NULL,
    loaded_at       timestamptz NOT NULL DEFAULT now()
);
"""

log = logging.getLogger("load")


def connect() -> psycopg.Connection:
    load_dotenv(find_dotenv(usecwd=True))
    return psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5434"),
        user=os.environ["POSTGRES_USER"],
        password=os.getenv("POSTGRES_PASSWORD", ""),
        dbname=os.environ["POSTGRES_DB"],
    )


def clean_month(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, dict]:
    """Type, dedup and validate one month. Returns (good rows, rejected rows, stats)."""
    stats = {"rows_in": len(df)}

    for col in SOURCE_COLUMNS:
        df[col] = df[col].str.strip().replace("", None)

    before = len(df)
    df = df.drop_duplicates(subset=SOURCE_COLUMNS)
    stats["exact_dups"] = before - len(df)

    before = len(df)
    df = df.drop_duplicates(subset=["invoice_id", "item_no"], keep="first")
    stats["key_dups"] = before - len(df)

    for col in NUMERIC_COLUMNS:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df["ordered_on"] = pd.to_datetime(df["ordered_on"], format="%Y-%m-%d", errors="coerce").dt.date

    reason = pd.Series(None, index=df.index, dtype="object")
    for col in REQUIRED_COLUMNS:
        reason = reason.mask(reason.isna() & df[col].isna(), f"missing_{col}")
    reason = reason.mask(reason.isna() & df["sales_bottles"].isna(), "bad_sales_bottles")
    reason = reason.mask(reason.isna() & df["sales_dollars"].isna(), "bad_sales_dollars")
    reason = reason.mask(reason.isna() & (df["sales_bottles"] == 0), "zero_bottles")
    reason = reason.mask(
        reason.isna() & ((df["sales_bottles"] > 0) != (df["sales_dollars"] > 0)),
        "sign_mismatch",
    )

    rejects = df[reason.notna()].copy()
    rejects["reason"] = reason[reason.notna()]
    good = df[reason.isna()].copy()
    stats["rejected"] = len(rejects)

    good["sales_bottles"] = good["sales_bottles"].astype(int)
    good["sales_liters"] = (good["sales_bottles"] * good["bottle_volume_ml"] / 1000).round(3)
    good["is_return"] = good["sales_bottles"] < 0
    good["flag_missing_county"] = good["county_name"].isna()
    good["flag_missing_price"] = good["state_bottle_retail"].isna()
    expected = good["sales_bottles"] * good["state_bottle_retail"]
    good["flag_dollars_mismatch"] = (expected - good["sales_dollars"]).abs() > 1.0
    good["flag_dollars_mismatch"] = good["flag_dollars_mismatch"] & ~good["flag_missing_price"]

    stats["loaded"] = len(good)
    stats["flagged_county"] = int(good["flag_missing_county"].sum())
    stats["flagged_price"] = int(good["flag_missing_price"].sum())
    stats["returns"] = int(good["is_return"].sum())
    return good, rejects, stats


def copy_frame(cur: psycopg.Cursor, table: str, df: pd.DataFrame, columns: list) -> None:
    """Stream a DataFrame into Postgres with COPY (much faster than INSERT)."""
    buf = io.StringIO()
    df[columns].to_csv(buf, index=False, header=False)
    buf.seek(0)
    with cur.copy(f"COPY {table} ({', '.join(columns)}) FROM STDIN WITH (FORMAT csv)") as cp:
        while data := buf.read(1 << 20):
            cp.write(data)


def load_month(conn: psycopg.Connection, month: str, files: list) -> dict:
    started = time.time()
    df = pq.read_table(files).to_pandas()
    df = df.drop(columns=["month"], errors="ignore")
    df["month"] = month
    good, rejects, stats = clean_month(df)

    with conn.cursor() as cur:
        cur.execute("DELETE FROM raw.iowa_sales WHERE month = %s", (month,))
        cur.execute("DELETE FROM raw.iowa_sales_rejects WHERE month = %s", (month,))
        copy_frame(cur, "raw.iowa_sales", good, LOAD_COLUMNS)
        if len(rejects):
            rejects["row_data"] = rejects[SOURCE_COLUMNS].astype(str).to_json(orient="records", lines=True).splitlines()
            copy_frame(cur, "raw.iowa_sales_rejects", rejects, ["month", "reason", "row_data"])
        stats["seconds"] = round(time.time() - started, 1)
        cur.execute(
            """
            INSERT INTO raw.load_audit (month, rows_in, exact_dups, key_dups, rejected, loaded,
                                        flagged_county, flagged_price, returns, seconds)
            VALUES (%(month)s, %(rows_in)s, %(exact_dups)s, %(key_dups)s, %(rejected)s, %(loaded)s,
                    %(flagged_county)s, %(flagged_price)s, %(returns)s, %(seconds)s)
            ON CONFLICT (month) DO UPDATE SET
                rows_in = EXCLUDED.rows_in, exact_dups = EXCLUDED.exact_dups,
                key_dups = EXCLUDED.key_dups, rejected = EXCLUDED.rejected,
                loaded = EXCLUDED.loaded, flagged_county = EXCLUDED.flagged_county,
                flagged_price = EXCLUDED.flagged_price, returns = EXCLUDED.returns,
                seconds = EXCLUDED.seconds, loaded_at = now()
            """,
            {"month": month, **stats},
        )
    conn.commit()
    return stats


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--months", nargs="+", help="only these months, e.g. 2025-12")
    parser.add_argument("--force", action="store_true", help="reload months already loaded")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    month_dirs = sorted(BRONZE_DIR.glob("month=*"))
    if not month_dirs:
        raise SystemExit("no bronze data found: run src/ingest_iowa.py first")

    with connect() as conn:
        conn.execute(DDL)
        conn.commit()
        done = {row[0] for row in conn.execute("SELECT month FROM raw.load_audit")}
        for month_dir in month_dirs:
            month = month_dir.name.split("=", 1)[1]
            if args.months and month not in args.months:
                continue
            if month in done and not args.force:
                log.info("%s already loaded, skipping", month)
                continue
            files = [str(p) for p in sorted(month_dir.glob("*.parquet"))]
            s = load_month(conn, month, files)
            log.info(
                "%s: in %s | exact dups %s | key dups %s | rejected %s | loaded %s | returns %s | %.1fs",
                month, f"{s['rows_in']:,}", f"{s['exact_dups']:,}", f"{s['key_dups']:,}",
                f"{s['rejected']:,}", f"{s['loaded']:,}", f"{s['returns']:,}", s["seconds"],
            )


if __name__ == "__main__":
    main()
