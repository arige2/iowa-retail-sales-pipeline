"""Make a small, fake but realistic dataset so CI can run the whole pipeline without internet or keys.

Creates:
  - data/bronze/iowa_sales/month=2025-07 and month=2025-12 Parquet files (all text, like the real bronze),
    with planted problems: exact duplicates, key duplicates, returns, missing counties, missing prices
    and a few rows that must be rejected.
  - raw.county_ref (99 Iowa counties with population) and raw.weather_daily in Postgres,
    replacing what the API script would download.

It REPLACES data, so it only runs on CI (GitHub sets CI=true) unless you pass --force.
"""
import argparse
import os
import random
from datetime import date, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

import enrich_apis
import load_postgres

BRONZE_DIR = Path("data/bronze/iowa_sales")
MONTHS = {"2025-07": (date(2025, 7, 1), 31), "2025-12": (date(2025, 12, 1), 31)}
COUNTY_FIPS = [f"19{n:03d}" for n in range(1, 198, 2)]
CATEGORIES = [("1031100", "AMERICAN VODKAS"), ("1011200", "STRAIGHT BOURBON WHISKIES"),
              ("1012100", "CANADIAN WHISKIES"), ("1022200", "100% AGAVE TEQUILA"),
              ("1062200", "SPICED RUM"), ("1081600", "WHISKEY LIQUEUR")]
VENDORS = [("260", "DIAGEO AMERICAS"), ("421", "SAZERAC COMPANY  INC"), ("035", "BACARDI USA INC"),
           ("065", "JIM BEAM BRANDS"), ("370", "PERNOD RICARD USA")]

# What the tests expect from this sample (tests/test_sample_pipeline.py checks them after loading).
EXPECTED = {"exact_dups": 40, "key_dups": 5, "rejected": 5, "returns": 15}


def make_dimensions(rng: random.Random):
    stores = []
    for i in range(30):
        fips = rng.choice(COUNTY_FIPS[:20])
        stores.append({"store_no": str(5000 + i), "store_name": f"SAMPLE STORE {i:02d}",
                       "store_city": f"TOWN {i:02d}", "store_zip_code": str(50000 + i),
                       "county_fips_code": fips, "county_name": f"COUNTY {fips[2:]}"})
    stores[-1]["county_fips_code"] = stores[-1]["county_name"] = ""   # a store that never has a county
    items = []
    for i in range(40):
        cost = round(rng.uniform(3, 40), 2)
        cat, vendor = rng.choice(CATEGORIES), rng.choice(VENDORS)
        items.append({"item_no": str(80000 + i), "im_desc": f"SAMPLE ITEM {i:02d}",
                      "category_code": cat[0], "category_name": cat[1],
                      "vendor_number": vendor[0], "vendor_name": vendor[1],
                      "pack": str(rng.choice([6, 12, 24])),
                      "bottle_volume_ml": str(rng.choice([50, 375, 750, 1000, 1750])),
                      "cost": cost, "retail": round(cost * 1.5, 2)})
    return stores, items


def make_month(rng: random.Random, month: str, stores: list, items: list) -> list[dict]:
    start, days = MONTHS[month]
    rows, invoice = [], 0
    for store in stores:
        for _ in range(rng.randint(4, 8)):
            day = start + timedelta(days=rng.randrange(days))
            invoice += 1
            for item in rng.sample(items, rng.randint(3, 8)):
                bottles = rng.randint(1, 24)
                rows.append({
                    "invoice_id": f"S{month.replace('-', '')}-{invoice:05d}", "ordered_on": day.isoformat(),
                    "store_no": store["store_no"], "store_name": store["store_name"],
                    "store_address": "1 MAIN ST", "store_city": store["store_city"],
                    "store_zip_code": store["store_zip_code"],
                    "county_fips_code": store["county_fips_code"], "county_name": store["county_name"],
                    "category_code": item["category_code"], "category_name": item["category_name"],
                    "vendor_number": item["vendor_number"], "vendor_name": item["vendor_name"],
                    "item_no": item["item_no"], "im_desc": item["im_desc"], "pack": item["pack"],
                    "bottle_volume_ml": item["bottle_volume_ml"],
                    "state_bottle_cost": f"{item['cost']:.2f}", "state_bottle_retail": f"{item['retail']:.2f}",
                    "sales_bottles": str(bottles), "sales_dollars": f"{bottles * item['retail']:.2f}",
                    "sales_liters": "0", "sales_gallons": "0",
                })
    return rows


def plant_problems(rng: random.Random, rows: list[dict], month: str) -> list[dict]:
    """Add the data-quality problems the loader must handle (totals over both months = EXPECTED)."""
    july = month == "2025-07"
    n_returns, n_key_dups, n_bad = (8, 2, 3) if july else (7, 3, 2)
    rows = rows[:]
    rng.shuffle(rows)
    for r in rows[0:n_returns]:                                   # returns: negative bottles and dollars
        r["sales_bottles"] = str(-int(r["sales_bottles"]))
        r["sales_dollars"] = f"-{r['sales_dollars']}"
    for r in rows[20:26]:                                         # county missing on some rows only
        r["county_fips_code"] = r["county_name"] = ""
    if july:
        for r in rows[30:50]:                                     # prices missing (like the early data)
            r["state_bottle_cost"] = r["state_bottle_retail"] = ""
    exact_dups = [dict(r) for r in rows[60:80]]                   # 20 exact copies per month
    key_dups = []
    for r in rows[80:80 + n_key_dups]:                            # same invoice + item, other numbers
        d = dict(r)
        d["sales_bottles"] = str(int(d["sales_bottles"]) + 1)
        key_dups.append(d)
    bad = []
    for n, r in enumerate(rows[100:100 + n_bad]):                 # rows that must be rejected
        b = dict(r, invoice_id=f"{r['invoice_id']}-BAD{n}")
        if n == 0:
            b["sales_bottles"], b["sales_dollars"] = "0", "0"     # zero bottles
        elif n == 1:
            b["sales_dollars"] = f"-{b['sales_dollars']}"          # bottles > 0 but dollars < 0
        else:
            b["invoice_id"] = ""                                  # missing invoice id
        bad.append(b)
    return rows + exact_dups + key_dups + bad


def write_bronze(rows: list[dict], month: str) -> None:
    out = BRONZE_DIR / f"month={month}"
    out.mkdir(parents=True, exist_ok=True)
    for r in rows:
        r["_source_file"] = "sample"
        r["_ingested_at"] = "2026-01-01T00:00:00+00:00"
    columns = load_postgres.SOURCE_COLUMNS + ["_source_file", "_ingested_at"]
    table = pa.table({c: pa.array([r[c] for r in rows], pa.string()) for c in columns})
    pq.write_table(table, out / "part-sample.parquet")


def write_reference(rng: random.Random) -> None:
    with enrich_apis.connect() as conn:
        conn.execute(enrich_apis.DDL)
        conn.execute("TRUNCATE raw.county_ref, raw.weather_daily")
        with conn.cursor() as cur:
            for fips in COUNTY_FIPS:
                cur.execute(
                    "INSERT INTO raw.county_ref (county_fips, county_name, latitude, longitude, population, pop_year)"
                    " VALUES (%s, %s, %s, %s, %s, 2023)",
                    (fips, f"County {fips[2:]}", round(rng.uniform(40.4, 43.5), 6),
                     round(rng.uniform(-96.6, -90.1), 6), rng.randint(3000, 500000)),
                )
            with cur.copy("COPY raw.weather_daily (county_fips, day, temp_max_c, precip_mm, snow_cm) FROM STDIN") as cp:
                for fips in COUNTY_FIPS:
                    for start, days in MONTHS.values():
                        winter = start.month == 12
                        for d in range(days):
                            snow = round(rng.uniform(0, 6), 2) if winter and rng.random() < 0.2 else 0
                            cp.write_row((fips, start + timedelta(days=d),
                                          round(rng.uniform(-8, 4) if winter else rng.uniform(24, 33), 1),
                                          round(rng.uniform(0, 12), 2) if rng.random() < 0.3 else 0, snow))
        conn.commit()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--force", action="store_true", help="run outside CI (replaces local data!)")
    args = parser.parse_args()
    if os.getenv("CI") != "true" and not args.force:
        raise SystemExit("make_sample_data.py replaces county/weather tables and writes bronze files: CI only")

    rng = random.Random(42)
    stores, items = make_dimensions(rng)
    total = 0
    for month in MONTHS:
        rows = plant_problems(rng, make_month(rng, month, stores, items), month)
        write_bronze(rows, month)
        total += len(rows)
    write_reference(rng)
    print(f"sample data: {total} bronze rows in {len(MONTHS)} months, {len(COUNTY_FIPS)} counties")


if __name__ == "__main__":
    main()
