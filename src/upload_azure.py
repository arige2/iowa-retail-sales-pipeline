"""Upload bronze Parquet files to Azure Blob Storage (container: bronze).

- Reads AZURE_STORAGE_CONNECTION_STRING from .env.
- If it is not set, it says so and exits normally: the pipeline keeps using the local
  data/ folder (local fallback, e.g. after the Azure trial ends or in CI).
- Incremental: a file is skipped when a blob with the same name and size already exists.
"""
import argparse
import logging
import os
from pathlib import Path

from dotenv import find_dotenv, load_dotenv

BRONZE_DIR = Path("data/bronze")
CONTAINER = "bronze"

log = logging.getLogger("azure")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--force", action="store_true", help="upload even if the blob exists")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    load_dotenv(find_dotenv(usecwd=True))

    conn_str = os.getenv("AZURE_STORAGE_CONNECTION_STRING", "").strip()
    if not conn_str or conn_str.startswith("your_"):
        log.warning("AZURE_STORAGE_CONNECTION_STRING not set: skipping upload, using local data/ only")
        return

    from azure.storage.blob import BlobServiceClient

    service = BlobServiceClient.from_connection_string(conn_str)
    container = service.get_container_client(CONTAINER)
    if not container.exists():
        container.create_container()
        log.info("created container %s", CONTAINER)

    existing = {b.name: b.size for b in container.list_blobs()}
    files = sorted(BRONZE_DIR.rglob("*.parquet"))
    if not files:
        raise SystemExit("no Parquet files in data/bronze: run src/ingest_iowa.py first")

    uploaded = skipped = total_bytes = 0
    for path in files:
        blob_name = path.relative_to(BRONZE_DIR).as_posix()
        size = path.stat().st_size
        if not args.force and existing.get(blob_name) == size:
            skipped += 1
            continue
        with open(path, "rb") as f:
            container.upload_blob(blob_name, f, overwrite=True)
        uploaded += 1
        total_bytes += size
        log.info("uploaded %s (%.1f MB)", blob_name, size / 1e6)

    log.info(
        "done: %d uploaded (%.1f MB), %d already there, container %s/%s",
        uploaded, total_bytes / 1e6, skipped, service.account_name, CONTAINER,
    )


if __name__ == "__main__":
    main()
