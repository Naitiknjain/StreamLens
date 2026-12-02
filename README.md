# StreamLens — Mini Data Platform

An end-to-end e-commerce data platform: a public REST API is ingested into an
immutable raw layer, validated, transformed and loaded into a normalised
PostgreSQL model, checked for data quality, and presented in an analytics
dashboard — with **Apache Airflow** orchestrating, scheduling and monitoring every
step.

---

## Problem Statement

> **Application Built up: Build a Mini Data Platform**
>
> Groups build a pipeline combining:
> • API ingestion
> • NoSQL/SQL modeling
> • Validation
> • ETL
> • Analytics dashboard
>
> **Outcome:** Full data engineering life cycle.

Additional requirement from the instructor: **Apache Airflow** must be used for
orchestration, scheduling and monitoring.

## Objective

StreamLens demonstrates the complete data engineering lifecycle on one coherent
e-commerce dataset — products, customers and orders — from the moment data leaves
an external API to the moment it becomes a KPI on a dashboard, with every step
automated, observable, re-runnable and tested.

| Requirement | Where it lives |
|---|---|
| API ingestion | `ingestion/api_ingestion.py` — DummyJSON `/products`, `/users`, `/carts` |
| SQL modeling | `database/schema.sql` — 7 normalised tables, keys, constraints, indexes, analytics views |
| Validation | `validation/` — 12 reason-coded checks incl. types, ranges, references, totals |
| ETL | `extraction/` → `validation/` → `transformation/` → `loading/`, chained in `etl/etl_pipeline.py` |
| Analytics dashboard | `dashboard/app.py` — Streamlit, reads PostgreSQL |
| Orchestration (Airflow) | `airflow/dags/streamlens_pipeline.py` — scheduled DAG, retries, failure handling |

## Architecture

```
                  ┌──────────────────────────────┐
                  │  DummyJSON e-commerce API    │   /products  /users  /carts
                  └──────────────┬───────────────┘
                                 │ HTTPS, timeout + retries
                                 ▼
                  ┌──────────────────────────────┐
                  │  API INGESTION               │   ingestion/api_ingestion.py
                  └──────────────┬───────────────┘
                                 ▼
                  ┌──────────────────────────────┐
                  │  RAW DATA (immutable)        │   raw_data/<batch>/*.json + _manifest.json
                  └──────────────┬───────────────┘
                                 ▼
                  ┌──────────────────────────────┐
                  │  EXTRACT                     │   extraction/extractor.py
                  └──────────────┬───────────────┘
                                 ▼
                  ┌──────────────────────────────┐
                  │  VALIDATE                    │   validation/validator.py
                  └───────┬──────────────┬───────┘
                   valid  │              │ rejected
                          ▼              ▼
          ┌──────────────────────┐  ┌──────────────────────────────┐
          │  TRANSFORM           │  │  REJECTED DATA               │
          │  transformation/     │  │  etl_rejected_records table  │
          └──────────┬───────────┘  │  + rejected_records/<run>/   │
                     ▼              └──────────────────────────────┘
          ┌──────────────────────┐
          │  LOAD (1 transaction)│   loading/loader.py
          └──────────┬───────────┘
                     ▼
          ┌──────────────────────────────────────────┐
          │  PostgreSQL                              │
          │  categories · products · customers ·     │
          │  addresses · companies · orders ·        │
          │  order_items · etl_run_log ·             │
          │  data_quality_results                    │
          └──────────┬───────────────────────────────┘
                     ▼
          ┌──────────────────────┐
          │  DATA QUALITY CHECKS │   quality/data_quality.py
          └──────────┬───────────┘
                     ▼
          ┌──────────────────────┐
          │  ANALYTICS VIEWS     │   mv_product_sales · mv_category_sales
          └──────────┬───────────┘
                     ▼
          ┌──────────────────────┐
          │  ANALYTICS DASHBOARD │   dashboard/app.py (Streamlit)
          └──────────────────────┘

  ┌─────────────────────────────────────────────────────────────────────┐
  │  APACHE AIRFLOW — orchestrates every box above as a separate task: │
  │  scheduling (@daily), retries, failure handling, logs, monitoring  │
  └─────────────────────────────────────────────────────────────────────┘
```

More detail — data model diagram, design decisions, and what came from each team
member's task — is in [docs/architecture.md](docs/architecture.md).

## Technologies

| Layer | Technology |
|---|---|
| Language | Python 3.10+ (tested on 3.12 and 3.13) |
| Data source | [DummyJSON](https://dummyjson.com) e-commerce demo API (free, no key) |
| HTTP | requests (+ urllib3 retry/back-off) |
| Processing | pandas |
| Database | PostgreSQL 14+ (tested on 17) via SQLAlchemy 2 + psycopg 3 |
| Orchestration | Apache Airflow 3.3.2 (Linux / WSL) |
| Dashboard | Streamlit + Plotly |
| Tests | pytest |

## Project Structure

```
StreamLens/
├── README.md, requirements.txt, requirements-airflow.txt, .env.example, pytest.ini
├── config/settings.py            all paths, API endpoints, thresholds (reads .env)
├── utils/logger.py               stdout + daily file logging (captured by Airflow)
├── ingestion/api_ingestion.py    API → raw_data/<batch>/  (Task 1)
├── raw_data/                     immutable raw batches (git-ignored)
├── extraction/extractor.py       raw JSON → flat tables
├── validation/                   rules.py (per-entity rules) + validator.py
├── transformation/transformer.py cleaning + derived e-commerce fields
├── loading/loader.py             upserts, rejected records, run log
├── quality/data_quality.py       post-load checks + analytics view refresh
├── etl/etl_pipeline.py           step functions + standalone runner
├── database/                     schema.sql, queries.sql, connection.py
├── airflow/dags/                 streamlens_pipeline.py (the DAG)
├── dashboard/                    app.py (Streamlit) + data.py (SQL queries)
├── tests/                        unit tests, integration tests, fixture raw batch
├── scripts/                      Airflow setup/start, sample/error batch builder
├── staging/, rejected_records/, logs/   per-run working output (git-ignored)
└── docs/                         architecture.md, setup.md
```

## Pipeline

**API → Ingestion → Raw Data → Validation → ETL → Database → Dashboard**

1. **Ingestion** fetches all products, users and carts (`limit=0`), with a timeout,
   retry/back-off on 429/5xx, and explicit handling of timeout, connection, HTTP
   and invalid-response errors. The response is checked for shape, emptiness and
   completeness (records received = API total). For `/users`, only the fields
   the platform needs are requested — the demo payload also contains fake
   passwords, SSNs and bank cards, which are never written to disk.
2. **Raw data** — each run writes a new timestamped batch folder with the Task 1
   metadata wrapper (`source`, `ingestion_timestamp`, `record_count`, `data`, …).
   `_manifest.json` is written last; a batch without it is never processed.
3. **Extract** flattens nested JSON into four tables (products, customers,
   orders, order_items) without changing any values.
4. **Validate** runs 12 reason-coded checks (see *Data Quality* below). Valid and
   rejected records are split; rejected ones keep their original values and are
   stored in `etl_rejected_records` plus a CSV and a JSON report per run.
5. **Transform** cleans text, normalises categories, and derives final price,
   stock status, rating band, age group, order discount amount/rate and line
   discount.
6. **Load** upserts everything in **one transaction** (insert new, update
   changed, never duplicate) and logs the run in `etl_run_log`.
7. **Data-quality checks** verify the loaded database (totals across tables,
   orphans, load completeness). A failed critical check fails the run.
8. **Refresh analytics** rebuilds the materialized views the dashboard reads.

### Airflow's role

Airflow does not contain ETL logic — it **orchestrates** the step functions in
`etl/etl_pipeline.py` (the same functions the standalone runner uses):

```
ingest_api_data → extract_raw_data → validate_data → transform_data → load_to_database
    → run_data_quality_checks → refresh_analytics → cleanup_staging (always runs)
                                          report_pipeline_failure (only if a task failed)
```

- **Schedule:** `@daily`, `catchup=False`, one active run at a time.
- **Retries:** 2 per task (3 with exponential back-off for API ingestion).
- **Failure handling:** a failure callback writes the error to `etl_run_log`
  (visible on the dashboard); cleanup always runs; a watcher task marks the whole
  run failed.
- **Monitoring:** Airflow UI (grid, graph, per-task logs) plus the dashboard's
  *Pipeline & data quality* tab.

## Setup

Full, step-by-step instructions (including WSL for Windows users and
troubleshooting) are in [docs/setup.md](docs/setup.md). Short version:

**Prerequisites:** Python 3.10+, PostgreSQL 14+, and — for Airflow — Linux, macOS
or Windows with WSL 2 (Ubuntu).

```powershell
# 1. Python environment (Windows PowerShell; on Linux/macOS use: python3 -m venv .venv && source .venv/bin/activate)
cd StreamLens
py -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt

# 2. Configuration
Copy-Item .env.example .env
notepad .env          # set DB_PASSWORD (and the other DB_* values if different)
```

### Database setup

```powershell
createdb -U postgres streamlens                 # or create it in pgAdmin
python -m database.connection --init            # tests the connection, applies database/schema.sql
```

(`psql -U postgres -d streamlens -f database/schema.sql` does the same. The
pipeline also applies the schema automatically — every statement is idempotent.)

### Airflow setup (WSL / Linux / macOS)

```bash
cd "/mnt/c/path/to/StreamLens"       # the same project folder, seen from WSL
bash scripts/setup_airflow.sh        # venv in ~/streamlens-airflow, Airflow 3.3.2 + deps, metadata DB
```

## Running

1. **Start the database** — make sure the PostgreSQL service is running
   (Windows: *Services → postgresql-x64-17*, or `pg_ctl start`).
2. **Start Airflow** (in WSL / Linux):
   ```bash
   bash scripts/start_airflow.sh
   ```
   Open **http://localhost:8080** — the `streamlens_pipeline` DAG is listed.
3. **Trigger the DAG** — un-pause it with the toggle (the scheduler then runs the
   latest daily interval automatically) and/or click **▶ Trigger**. From a
   second WSL terminal:
   ```bash
   source scripts/airflow_env.sh
   airflow dags unpause streamlens_pipeline
   airflow dags trigger streamlens_pipeline
   ```
   Without Airflow, the same pipeline runs standalone:
   ```powershell
   python -m etl.etl_pipeline                 # ingest from the API, then ETL
   python -m etl.etl_pipeline --skip-ingest   # re-process the newest raw batch
   ```
4. **Start the dashboard** (Windows or Linux, from the project folder):
   ```powershell
   streamlit run dashboard/app.py
   ```
5. **View results** — dashboard at **http://localhost:8501**; task logs and run
   history in the Airflow UI; raw batches in `raw_data/`; validation reports in
   `rejected_records/<run_id>/`; SQL examples in `database/queries.sql`.

### Demonstrating validation

Real DummyJSON data is clean, so to *show* rejection handling build a copy of the
latest raw batch with ten documented faults injected, and process it:

```powershell
python scripts/make_sample_batch.py --dest sample_data/error_demo_batch --inject-errors
python -m etl.etl_pipeline --batch-dir sample_data/error_demo_batch
```

25 of 1,412 records are rejected (the faults plus the orders/lines they
invalidate), everything else loads, and the dashboard's *Pipeline & data
quality* tab shows the reasons and the original records.

## Dashboard

`streamlit run dashboard/app.py` → http://localhost:8501

- **KPIs:** net revenue, orders, customers, average order value, units sold,
  products, stock alerts — all respond to the sidebar filters (category, stock
  status, rating band).
- **Sales:** revenue by category, top 10 products, discounts given by category.
- **Products & stock:** rating distribution, units sold per product by rating
  band, stock status by category, stock-alert table.
- **Customers & orders:** revenue by age group and gender, top states, order-value
  distribution, largest orders.
- **Pipeline & data quality:** per-run status, records extracted / valid /
  rejected, data-quality score, post-load check results, rejection reasons with
  the original records, run history.

Every value is queried from PostgreSQL (`dashboard/data.py`); nothing is
hard-coded. Results are cached for 5 minutes — **⟳ Refresh data** reloads
immediately.

## Testing

```powershell
python -m pytest                    # everything
python -m pytest tests -m "not integration"   # unit tests only, no database needed
```

- **Unit tests** — ingestion (mocked HTTP: success, timeout, connection, HTTP and
  JSON errors, invalid/incomplete responses, sensitive-field exclusion),
  extraction, every validation rule, transformations, schema/transformer
  consistency.
- **Integration tests** (`tests/integration/`) — full pipeline against a real
  PostgreSQL database using the committed fixture batch (no network): tables and
  relationships, idempotent re-runs, updates of changed source values, rejected
  records, failure on excessive rejections, staging cleanup, and dashboard
  queries matching SQL. They use a separate database (`streamlens_test`, created
  with `createdb -U postgres streamlens_test`) which is wiped; they are skipped if
  it is unreachable.
- **DAG tests** (`tests/test_dag.py`) — run where Airflow is installed (WSL):
  import errors, task order, trigger rules, schedule, retries.

Latest results: 78 passed on Windows (DAG tests skipped — no Airflow there) and
81 passed in WSL with Airflow 3.3.2.

## Data Quality

**Before loading** (per record, `validation/`), each rejection carries a reason
code such as `OUT_OF_RANGE(price)`:

| Check | Examples |
|---|---|
| `MALFORMED_RECORD` | record or nested field is not a JSON object |
| `NULL_IN_REQUIRED_FIELD` | product without title/price, customer without email |
| `INVALID_DATA_TYPE` | price `"abc"`, stock `3.9`, `true` as a quantity, title that isn't text |
| `BLANK_TEXT` | whitespace-only title or category |
| `INVALID_FORMAT` | email without `@` / domain |
| `OUT_OF_RANGE` | price ≤ 0, discount outside 0–100, rating outside 0–5, stock < 0, quantity < 1 |
| `DUPLICATE_RECORD` | same product / customer / order id, or order line, twice in a batch |
| `INVALID_REFERENCE` | order for an unknown customer, line for an unknown product |
| `INCONSISTENT_TOTALS` | line total ≠ price × quantity; order total ≠ sum of lines |
| `ORDER_WITHOUT_ITEMS`, `ORDER_HAS_REJECTED_ITEMS`, `PARENT_ORDER_REJECTED` | an order and its lines are accepted or rejected together |

The run fails if more than 20 % of records are rejected (a sign the source
changed), or if any entity has no valid records left.

**After loading** (against the database, `quality/`): critical checks — tables
not empty, every order has lines, order gross/net/quantity equal the sum of its
lines, final price ≤ list price, loaded count = valid count; warnings — every
customer has an address, rejection rate ≤ 5 %, orders listing the same product
on two lines. Results are stored per run in `data_quality_results`.

## Limitations

Stated plainly, because the dashboard is only as honest as its source:

- **DummyJSON is a static demo dataset**, not a live store. Each run returns the
  same ~194 products, 208 users and 208 carts; the pipeline would pick up changes
  (upserts), but the source rarely has any. StreamLens is *not* real-time
  analytics.
- **Carts are used as orders.** Carts have **no dates**, so there are **no
  sales-over-time charts** — inventing dates would be fabricating data. The only
  time axis on the dashboard is pipeline run history (real execution timestamps).
  Product review dates in the source are all identical, so they aren't used
  either.
- Each demo user has exactly one cart, so "repeat customers" can't be analysed.
- 12 source carts list the same product on two lines; they are kept as delivered
  and reported as a data-quality warning.
- Records removed from the source are not deleted from the database (the latest
  valid version is kept).
- Airflow needs Linux, macOS or WSL; it does not run natively on Windows. The
  local demo runs Airflow with SQLite metadata and login disabled — fine for a
  demo, not for production.

## Future Improvements

- Switch to a source with real, dated transactions (e.g. a store's own API or an
  exported order history) to enable time-series revenue analysis.
- Keep product price/stock history (slowly changing dimension) instead of
  overwriting on each run.
- Move Airflow's metadata DB to PostgreSQL and run it with Docker Compose for a
  team-shareable setup.
- Alerting (email/Slack) from the Airflow failure callback.
- Purge or archive old raw batches after a retention period.
