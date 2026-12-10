"""Enrichment: pull county locations, population and daily weather from public REST APIs into PostgreSQL.

Three APIs:
  1. Census TIGERweb (no key): center point of each Iowa county, read page by page.
  2. Census ACS 5-year (free key in .env as CENSUS_API_KEY): population per county.
  3. Open-Meteo archive (no key): daily max temperature, rain and snow per county.

All calls go through get_json(), which retries on network errors, rate limits (HTTP 429)
and server errors (5xx), waiting longer each time.
Weather is incremental: counties that already have the full date range are skipped.
"""
import argparse
import logging
import os
import time

import psycopg
import requests
from dotenv import find_dotenv, load_dotenv

STATE_FIPS = "19"
START_DATE = "2024-08-01"
END_DATE = "2026-03-31"

TIGER_URL = (
    "https://tigerweb.geo.census.gov/arcgis/rest/services/TIGERweb/State_County/MapServer/55/query"
)
ACS_YEAR = 2023
ACS_URL = f"https://api.census.gov/data/{ACS_YEAR}/acs/acs5"
WEATHER_URL = "https://archive-api.open-meteo.com/v1/archive"
WEATHER_VARS = ["temperature_2m_max", "precipitation_sum", "snowfall_sum"]

DDL = """
CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.county_ref (
    county_fips   text PRIMARY KEY,
    county_name   text NOT NULL,
    latitude      numeric(9,6) NOT NULL,
    longitude     numeric(9,6) NOT NULL,
    population    integer,
    pop_year      integer,
    _loaded_at    timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS raw.weather_daily (
    county_fips   text NOT NULL,
    day           date NOT NULL,
    temp_max_c    numeric(5,1),
    precip_mm     numeric(6,2),
    snow_cm       numeric(6,2),
    _loaded_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (county_fips, day)
);
"""

log = logging.getLogger("enrich")
session = requests.Session()


def get_json(url: str, params: dict, retries: int = 6):
    """GET a URL and return JSON. Retry politely on errors and rate limits."""
    for attempt in range(1, retries + 1):
        try:
            resp = session.get(url, params=params, timeout=(10, 60), allow_redirects=False)
            if resp.status_code == 429 or resp.status_code >= 500:
                wait = int(resp.headers.get("Retry-After", 0)) or min(60, 2 ** attempt)
                log.warning("HTTP %s from %s, waiting %ss", resp.status_code, url, wait)
                time.sleep(wait)
                continue
            if resp.status_code in (301, 302):
                raise RuntimeError(f"redirected to {resp.headers.get('location')} (missing or bad API key?)")
            resp.raise_for_status()
            return resp.json()
        except (requests.ConnectionError, requests.Timeout) as err:
            wait = min(60, 2 ** attempt)
            log.warning("network error %s, waiting %ss", err, wait)
            time.sleep(wait)
    raise RuntimeError(f"giving up on {url} after {retries} tries")


def fetch_counties(page_size: int = 40) -> list:
    """Read every Iowa county from TIGERweb, one page at a time."""
    counties, offset = [], 0
    while True:
        data = get_json(TIGER_URL, {
            "where": f"STATE='{STATE_FIPS}'",
            "outFields": "GEOID,BASENAME,INTPTLAT,INTPTLON",
            "returnGeometry": "false",
            "orderByFields": "GEOID",
            "resultOffset": offset,
            "resultRecordCount": page_size,
            "f": "json",
        })
        if "error" in data:
            raise RuntimeError(f"TIGERweb error: {data['error']}")
        page = [f["attributes"] for f in data.get("features", [])]
        log.info("TIGERweb page at offset %d: %d counties", offset, len(page))
        counties += [
            {
                "county_fips": a["GEOID"],
                "county_name": a["BASENAME"],
                "latitude": float(a["INTPTLAT"]),
                "longitude": float(a["INTPTLON"]),
            }
            for a in page
        ]
        if len(page) < page_size and not data.get("exceededTransferLimit"):
            break
        offset += page_size
    return counties


def fetch_population(api_key: str) -> dict:
    """Return {county_fips: population} from the ACS 5-year estimates."""
    rows = get_json(ACS_URL, {
        "get": "NAME,B01003_001E",
        "for": "county:*",
        "in": f"state:{STATE_FIPS}",
        "key": api_key,
    })
    header, body = rows[0], rows[1:]
    i_pop, i_state, i_county = header.index("B01003_001E"), header.index("state"), header.index("county")
    return {r[i_state] + r[i_county]: int(r[i_pop]) for r in body}


def fetch_weather(lat: float, lon: float) -> list:
    """Daily weather for one point over the project date range."""
    data = get_json(WEATHER_URL, {
        "latitude": round(lat, 4),
        "longitude": round(lon, 4),
        "start_date": START_DATE,
        "end_date": END_DATE,
        "daily": ",".join(WEATHER_VARS),
        "timezone": "America/Chicago",
    })
    d = data["daily"]
    return list(zip(d["time"], d["temperature_2m_max"], d["precipitation_sum"], d["snowfall_sum"]))


def connect() -> psycopg.Connection:
    return psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5434"),
        user=os.environ["POSTGRES_USER"],
        password=os.getenv("POSTGRES_PASSWORD", ""),
        dbname=os.environ["POSTGRES_DB"],
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--skip-weather", action="store_true")
    parser.add_argument("--pause", type=float, default=5.0, help="seconds between weather calls (free tier limit)")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    load_dotenv(find_dotenv(usecwd=True))

    counties = fetch_counties()
    log.info("got %d counties", len(counties))

    api_key = os.getenv("CENSUS_API_KEY", "").strip()
    population = {}
    if api_key and api_key != "your_census_key_here":
        population = fetch_population(api_key)
        log.info("got population for %d counties", len(population))
    else:
        log.warning("CENSUS_API_KEY not set: population left empty for now")

    with connect() as conn:
        conn.execute(DDL)
        with conn.cursor() as cur:
            for c in counties:
                cur.execute(
                    """
                    INSERT INTO raw.county_ref (county_fips, county_name, latitude, longitude, population, pop_year)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (county_fips) DO UPDATE SET
                        county_name = EXCLUDED.county_name,
                        latitude = EXCLUDED.latitude,
                        longitude = EXCLUDED.longitude,
                        population = COALESCE(EXCLUDED.population, raw.county_ref.population),
                        pop_year = COALESCE(EXCLUDED.pop_year, raw.county_ref.pop_year),
                        _loaded_at = now()
                    """,
                    (c["county_fips"], c["county_name"], c["latitude"], c["longitude"],
                     population.get(c["county_fips"]), ACS_YEAR if population else None),
                )
        conn.commit()
        log.info("saved %d counties to raw.county_ref", len(counties))

        if args.skip_weather:
            return
        expected_days = conn.execute(
            "SELECT %s::date - %s::date + 1", (END_DATE, START_DATE)
        ).fetchone()[0]
        complete = {
            row[0] for row in conn.execute(
                "SELECT county_fips FROM raw.weather_daily GROUP BY 1 HAVING count(*) >= %s",
                (expected_days,),
            )
        }
        todo = [c for c in counties if c["county_fips"] not in complete]
        log.info("weather: %d counties done, %d to fetch", len(complete), len(todo))
        for n, c in enumerate(todo, start=1):
            days = fetch_weather(c["latitude"], c["longitude"])
            with conn.cursor() as cur:
                cur.execute("DELETE FROM raw.weather_daily WHERE county_fips = %s", (c["county_fips"],))
                with cur.copy("COPY raw.weather_daily (county_fips, day, temp_max_c, precip_mm, snow_cm) FROM STDIN") as cp:
                    for day, tmax, rain, snow in days:
                        cp.write_row((c["county_fips"], day, tmax, rain, snow))
            conn.commit()
            log.info("weather %d/%d: %s (%s) %d days", n, len(todo), c["county_name"], c["county_fips"], len(days))
            time.sleep(args.pause)


if __name__ == "__main__":
    main()
