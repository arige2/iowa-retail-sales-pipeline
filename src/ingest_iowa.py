"""Bronze ingestion: download Iowa liquor sales yearly files and save them as monthly Parquet.

Steps for each year:
  1. Download the yearly zip from the Iowa Data Hub API (streamed, with retries).
  2. Read every CSV inside the zip in chunks, keeping all columns as text (bronze = raw).
  3. Keep only rows inside the project date range.
  4. Write one Parquet file per month: data/bronze/iowa_sales/month=YYYY-MM/part-<dataset>.parquet
  5. Write a marker file so a re-run skips finished years, then delete the zip to save disk.
"""
import argparse
import logging
import time
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
import requests

DATASETS = {2024: 1261, 2025: 1262, 2026: 1263}
URL = "https://idh-be.iowa.gov/api/v1/datasets/{dataset_id}/rows.csv"
START_DATE = "2024-08-01"
END_DATE = "2026-03-31"

RAW_DIR = Path("data/raw")
BRONZE_DIR = Path("data/bronze/iowa_sales")

COLUMNS = [
    "invoice_id", "ordered_on", "store_no", "store_name", "store_address",
    "store_city", "store_zip_code", "county_fips_code", "county_name",
    "category_code", "category_name", "vendor_number", "vendor_name",
    "item_no", "im_desc", "pack", "bottle_volume_ml", "state_bottle_cost",
    "state_bottle_retail", "sales_bottles", "sales_dollars", "sales_liters",
    "sales_gallons",
]

log = logging.getLogger("ingest")


def download(dataset_id: int, dest: Path, retries: int = 4) -> Path:
    """Stream the zip to disk. Retry with growing waits if the network fails."""
    if dest.exists() and zipfile.is_zipfile(dest):
        log.info("zip already downloaded: %s", dest)
        return dest
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(".part")
    url = URL.format(dataset_id=dataset_id)
    for attempt in range(1, retries + 1):
        try:
            log.info("downloading %s (attempt %d)", url, attempt)
            with requests.get(url, stream=True, timeout=(10, 120)) as resp:
                resp.raise_for_status()
                with open(tmp, "wb") as f:
                    for chunk in resp.iter_content(chunk_size=1 << 20):
                        f.write(chunk)
            if not zipfile.is_zipfile(tmp):
                raise ValueError("downloaded file is not a zip")
            tmp.rename(dest)
            log.info("saved %s (%.0f MB)", dest, dest.stat().st_size / 1e6)
            return dest
        except (requests.RequestException, ValueError) as err:
            wait = 2 ** attempt
            log.warning("download failed: %s, retrying in %ds", err, wait)
            time.sleep(wait)
    raise RuntimeError(f"could not download dataset {dataset_id} after {retries} tries")


def zip_to_parquet(zip_path: Path, dataset_id: int) -> dict:
    """Convert every CSV in the zip to monthly Parquet files. Returns rows per month."""
    for old in BRONZE_DIR.glob(f"month=*/part-{dataset_id}.parquet"):
        old.unlink()

    ingested_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    convert = pacsv.ConvertOptions(column_types={c: pa.string() for c in COLUMNS})
    read = pacsv.ReadOptions(block_size=64 << 20)
    writers = {}
    counts = {}
    try:
        with zipfile.ZipFile(zip_path) as zf:
            csv_names = sorted(n for n in zf.namelist() if n.endswith(".csv"))
            for name in csv_names:
                log.info("reading %s", name)
                with zf.open(name) as fh:
                    reader = pacsv.open_csv(fh, read_options=read, convert_options=convert)
                    for batch in reader:
                        table = pa.Table.from_batches([batch])
                        day = table["ordered_on"]
                        in_range = pc.and_(
                            pc.greater_equal(day, START_DATE), pc.less_equal(day, END_DATE)
                        )
                        table = table.filter(in_range)
                        if table.num_rows == 0:
                            continue
                        n = table.num_rows
                        table = table.append_column("_source_file", pa.array([name] * n))
                        table = table.append_column("_ingested_at", pa.array([ingested_at] * n))
                        months = pc.utf8_slice_codeunits(table["ordered_on"], 0, 7)
                        for month in pc.unique(months).to_pylist():
                            part = table.filter(pc.equal(months, month))
                            if month not in writers:
                                out = BRONZE_DIR / f"month={month}" / f"part-{dataset_id}.parquet"
                                out.parent.mkdir(parents=True, exist_ok=True)
                                writers[month] = pq.ParquetWriter(out, part.schema, compression="zstd")
                            writers[month].write_table(part)
                            counts[month] = counts.get(month, 0) + part.num_rows
    finally:
        for writer in writers.values():
            writer.close()
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--years", type=int, nargs="+", default=list(DATASETS))
    parser.add_argument("--force", action="store_true", help="redo years already finished")
    parser.add_argument("--keep-zip", action="store_true", help="keep the zip after converting")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    grand_total = 0
    for year in args.years:
        dataset_id = DATASETS[year]
        marker = BRONZE_DIR / f"_done_{dataset_id}"
        if marker.exists() and not args.force:
            log.info("year %d already in bronze, skipping (use --force to redo)", year)
            continue
        started = time.time()
        zip_path = download(dataset_id, RAW_DIR / f"sales_{year}_{dataset_id}.zip")
        counts = zip_to_parquet(zip_path, dataset_id)
        total = sum(counts.values())
        grand_total += total
        for month in sorted(counts):
            log.info("  %s: %s rows", month, f"{counts[month]:,}")
        log.info("year %d done: %s rows in %.0fs", year, f"{total:,}", time.time() - started)
        marker.write_text(f"{total}\n")
        if not args.keep_zip:
            zip_path.unlink()
            log.info("deleted %s to save disk", zip_path)
    log.info("all done: %s new rows in bronze", f"{grand_total:,}")


if __name__ == "__main__":
    main()
