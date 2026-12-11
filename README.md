# Iowa Retail Sales Pipeline

[![CI](https://github.com/arige2/iowa-retail-sales-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/arige2/iowa-retail-sales-pipeline/actions/workflows/ci.yml)

An end-to-end data engineering project on **4.7 million real retail sales rows** (Iowa liquor sales, Aug 2024 – Mar 2026).
It pulls public data from REST APIs, cleans and de-duplicates it, models it with dbt, schedules it with Airflow, serves it through a GraphQL API and two dashboards, and lets you ask questions in plain English with a **local AI model** that is locked to read-only access.

> Personal portfolio project built on public open data. No secrets are stored in this repo.

---

## Results at a glance

| | |
|---|---|
| Raw rows ingested | **4,703,710** (20 months, 3 yearly datasets) |
| Clean rows loaded | **4,148,173** |
| Exact duplicates removed | **554,077** (Oct–Dec 2025 were published twice) |
| Key duplicates removed | **1,460** (same invoice + item) |
| Total sales (clean) | **$712.1M**, **50.6M bottles**, **2,336 stores**, 99 counties |
| Raw data to Parquet | 1m24s (88 MB) |
| Airflow DAG run | 6 tasks green in 1m40s |
| dbt | 10 models, schema tests + 3 custom tests, `dbt build` with 0 errors |
| Tests | 32 pytest tests + 8 AI "golden questions" (8/8 correct) |
| CI | GitHub Actions on every push, with synthetic data and planted defects |

Without de-duplication, December 2025 would show **$83M** in sales instead of the real **$41.6M**. Catching that is the main data quality win of this project.

---

## Architecture

```
 Iowa Data Hub (REST)      Census ACS + TIGERweb (REST)     Open-Meteo (REST)
          |                           |                            |
          v                           |                            |
  src/ingest_iowa.py                  +------ src/enrich_apis.py --+
          |                                          |
          v                                          v
  Bronze Parquet (month=YYYY-MM)          raw.county_ref, raw.weather_daily
     |            |
     |            +--> Azure Blob Storage (container "bronze") --> Google Colab notebook
     v
  src/load_postgres.py  (dedup, validate, rejects table, load audit, COPY)
     |
     v
  PostgreSQL 17 (Docker)  raw.iowa_sales
     |
     v
  dbt: staging views --> marts (star schema + aggregates + inventory_risk)
     |
     +--> 12 advanced SQL analyses --> docs/analysis_results.md
     +--> AI assistant (Ollama, local) + MCP server for Claude Desktop
     +--> GraphQL API (FastAPI + Strawberry) --> web dashboard (Chart.js)
     +--> Metabase dashboard

  Airflow DAG runs the whole chain monthly.  GitHub Actions tests it on every push.
```

**Medallion layers**

| Layer | Where | What it holds |
|---|---|---|
| Bronze | `data/bronze/` Parquet + Azure Blob | Raw rows exactly as published, all text, partitioned by month |
| Silver | Postgres `raw` schema | Typed, de-duplicated, validated rows, plus `iowa_sales_rejects` and `load_audit` |
| Gold | Postgres `marts` schema (dbt) | `fct_sales`, `dim_date`, `dim_store`, `dim_product`, `dim_county`, `agg_county_month`, `inventory_risk` |

---

## What is built

| Area | How |
|---|---|
| REST API ingestion | Iowa Data Hub yearly datasets (streamed ZIP of CSV parts), Census ACS population (API key), TIGERweb county data (paged), Open-Meteo daily weather |
| Python ETL | pandas + PyArrow, Parquet partitions, idempotent `_done_` markers, zips deleted after conversion |
| Dedup & validation | Exact duplicates, key duplicates (`invoice_id + item_no`), rejects with a reason, return flags, liters recomputed from bottles × ml |
| Cloud storage | Azure Blob Storage (raw layer) read from Google Colab; storage behind one module with a local fallback |
| Database | PostgreSQL 17.4 in Docker Compose, loaded with `COPY` |
| Modeling | dbt-core 1.9 staging + marts, schema tests and custom tests |
| Orchestration | Airflow 2.10 DAG: ingest → (load, upload) → enrich → dbt build → analysis report |
| Advanced SQL | Window functions (`RANK`, `NTILE`, `ROW_NUMBER`, `LAG`, moving averages), conditional aggregation, HHI, Pareto |
| AI | Text-to-SQL with a local model (Ollama, `qwen2.5-coder:3b`), golden-question tests, MCP server |
| Serving | GraphQL API (FastAPI + Strawberry) feeding a web dashboard |
| BI | Metabase dashboard (Docker Compose profile) |
| Quality | pytest unit + integration tests, GitHub Actions CI |

---

## Data quality findings

These came from profiling the real data and are handled in `src/load_postgres.py` and dbt:

1. **The publisher duplicated three months.** Oct, Nov and Dec 2025 were published twice: 554,077 exact duplicate rows. Raw December 2025 = $83M, de-duplicated = $41.6M.
2. **`invoice_id` is not unique.** One invoice has many items, so the real key is `invoice_id + item_no`. 1,460 rows shared a key with different values and were removed.
3. **Prices are missing for Aug 2024 – Jun 2025.** `state_bottle_cost` and `state_bottle_retail` are empty there, so margin analysis only covers Jul 2025 onward.
4. **Liters and gallons are rounded** in the source, so liters are recomputed as bottles × bottle size.
5. **Negative bottle counts are returns** (~250 a month): kept and flagged, not deleted.
6. **County names are messy:** 100 spellings for Iowa's 99 counties, and ~120–370 rows a month have no county. Counties are matched to a Census FIPS reference table instead.
7. **0 rows rejected** in the final load, and every load writes a row to `raw.load_audit`.

![Raw vs de-duplicated monthly sales](docs/images/duplicates_chart.png)

---

## Analysis highlights

All 12 queries are in `sql/analysis/`; full results in [docs/analysis_results.md](docs/analysis_results.md).

| # | Question | Finding |
|---|---|---|
| 1 | Sales per person by county | **Dickinson** leads at **$331.50 per person** in 2025 (Lake Okoboji tourism) |
| 4 | Which store/items are overdue for reorder? | Another Round (DeWitt), Jameson: quiet for **5.0×** its usual gap |
| 5 | Inventory risk by county | Delaware County: **3.9%** of store-item pairs at risk (normal is 1.2–1.6%) |
| 6 | Most volatile categories | Special Order Items, coefficient of variation **1.48** |
| 7 | Vendor concentration (HHI) | Whiskey Liqueur: one vendor (Sazerac) has **97.9%** share, HHI **9,582** |
| 8 | Monthly trend | October peaks, January crashes; Q1 2026 is **−3.5%** vs Q1 2025 |
| 9 | Day of week | **97.7%** of orders are Monday–Friday |
| 10 | Weather | Snow days show **−11%** sales (partly seasonality) |
| 11 | Margins | State markup gives **33.2–33.5%** margin, except Whiskey Liqueur at **31.6%**; vodka is #1 for profit |
| 12 | Pareto | **651 of 5,836 items (11.2%)** make 80% of sales; just 133 items make 50% |

Inventory risk is **estimated from order gaps**, because there is no public inventory table: if a store usually orders an item every 7 days and it has been quiet for 35, that pair is flagged.

**Open questions** (things I would ask the business):
- Why are there a few small Sunday orders when stores order on weekdays?
- Why is Whiskey Liqueur's margin lower than the standard state markup?
- How much of the snow effect is just winter seasonality?

---

## AI assistant (local, read-only)

Ask a question in plain English, get SQL and an answer. The model runs **on my laptop** with Ollama, so no data leaves the machine and it costs nothing.

```
.venv/bin/python src/ask.py "Which 5 counties had the highest sales per person in 2025?"
```

**Four safety layers** so the AI can only read:

1. **Database role `ai_reader`**: read-only by default, `SELECT` on `marts` only, 15-second query timeout.
2. **SQL checker** (`check_sql`): blocks `INSERT`/`UPDATE`/`DELETE`/`DROP` and any schema other than `marts`.
3. **Read-only connection** that always rolls back.
4. **Row limit** of 50 rows per answer.

**Golden-question exam:** `tests/test_golden_questions.py` asks 8 questions with known answers. The first run scored 7/8 because the model invented a `dim_vendor` table; one line added to the prompt hints fixed it, and it now scores **8/8**.

**MCP server:** `src/mcp_server.py` exposes `list_tables`, `run_query` and `ask_local_ai` to Claude Desktop through the same read-only locks. Asked to delete data, it refused.

![Claude Desktop using the MCP server](docs/images/mcp_claude_desktop.png)

---

## Screenshots

**Airflow DAG (all 6 tasks green)**
![Airflow DAG](docs/images/airflow_dag.png)

**Azure Blob Storage bronze layer**
![Azure bronze](docs/images/azure_bronze.png)

**GraphQL API (GraphiQL)**
![GraphQL playground](docs/images/graphql_playground.png)

**Web dashboard (served by the API)**
![Web dashboard](docs/images/web_dashboard.png)

**Metabase dashboard**
![Metabase dashboard](docs/images/metabase_dashboard.png)

---

## How to run it

Requires: macOS or Linux, Docker Desktop, Python 3.10, Git.

**1. Set up**
```
git clone https://github.com/arige2/iowa-retail-sales-pipeline.git
cd iowa-retail-sales-pipeline
python3.10 -m venv .venv
.venv/bin/pip install -r requirements.txt
cp .env.example .env
```
Edit `.env` and set your own passwords, your free Census API key, and (optional) an Azure connection string.

**2. Start Postgres**
```
docker compose up -d
```

**3. Run the pipeline**
```
.venv/bin/python src/ingest_iowa.py
.venv/bin/python src/load_postgres.py
.venv/bin/python src/enrich_apis.py
.venv/bin/python src/upload_azure.py
.venv/bin/dotenv run -- .venv/bin/dbt build --project-dir dbt --profiles-dir dbt
.venv/bin/python src/run_analysis.py
```
Every step is safe to re-run: finished months are skipped.

**4. Create the read-only AI role**
```
.venv/bin/dotenv run -- sh -c 'docker exec -i iowa_retail_pg psql -v ON_ERROR_STOP=1 -U retail -d iowa_retail -v pw="$AI_READER_PASSWORD"' < sql/security/01_ai_reader.sql
```

**5. Airflow (optional, separate venv)**
```
python3.10 -m venv .venv-airflow
.venv-airflow/bin/pip install "apache-airflow==2.10.5" --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.10.txt"
export AIRFLOW_HOME=$PWD/airflow AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags no_proxy="*"
.venv-airflow/bin/airflow standalone
```
Open http://localhost:8080 and trigger `iowa_retail_pipeline`.

**6. AI assistant**
Install [Ollama](https://ollama.com), then:
```
ollama serve
ollama pull qwen2.5-coder:3b
.venv/bin/python src/ask.py "Top 5 categories by sales in 2025"
```

**7. GraphQL API + web dashboard**
```
.venv/bin/uvicorn api:app --app-dir src --port 8000
```
Dashboard: http://localhost:8000 · GraphiQL: http://localhost:8000/graphql

**8. Metabase**
```
docker compose --profile dashboard up -d
```
Open http://localhost:3000 and connect to host `postgres`, port 5432, user `ai_reader`, schema `marts`.

**9. Tests**
```
.venv/bin/pytest
```
AI and database tests skip themselves if Ollama or Postgres is not running.

---

## Testing and CI

- **Unit tests** for the cleaning logic (duplicates, key duplicates, rejects, returns).
- **Guardrail tests** (15) prove the SQL checker blocks writes and other schemas.
- **API tests** (8) include one proving the API cannot write to the database.
- **Golden questions** (8) check the AI's answers against real SQL.
- **GitHub Actions** (`.github/workflows/ci.yml`) starts Postgres 17.4, generates **synthetic sample data with planted defects** (40 exact duplicates, 5 key duplicates, 5 bad rows, 15 returns), runs the real loader, dbt build, the read-only role, the analysis report and pytest, and checks that every planted defect was caught. CI needs no Azure account and no real data.

---

## Project structure

```
src/          ingest_iowa, load_postgres, enrich_apis, upload_azure, run_analysis,
              ask (AI), mcp_server, api (GraphQL), make_sample_data (CI)
dbt/          staging + marts models and tests
dags/         Airflow DAG
sql/          analysis/ (12 queries), security/ (ai_reader role)
notebooks/    Colab notebook reading bronze from Azure
web/          dashboard page (Chart.js)
tests/        pytest suite
docs/         analysis results and screenshots
```

---

## Tech stack

Python 3.10 · pandas 2.2 · PyArrow 18 · psycopg 3 · PostgreSQL 17.4 · Docker Compose · dbt-core 1.9 · Apache Airflow 2.10 · Azure Blob Storage · Google Colab · Ollama (qwen2.5-coder 3B) · MCP · FastAPI · Strawberry GraphQL · Chart.js · Metabase · pytest · GitHub Actions

---

## Data sources

- **Iowa Liquor Sales**: Iowa Data Hub, Iowa Department of Revenue, Alcoholic Beverages Division (datasets 1261, 1262, 1263). Public open data.
- **County population**: U.S. Census Bureau, American Community Survey 5-year 2023.
- **County reference**: U.S. Census Bureau TIGERweb (2020 counties).
- **Daily weather**: Open-Meteo Historical Weather API (CC BY 4.0).

This product uses the Census Bureau Data API but is not endorsed or certified by the Census Bureau.

## License

MIT
