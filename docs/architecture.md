# StreamLens — Architecture

## 1. Layers

| Layer | Component | Stores / produces |
|---|---|---|
| Source | DummyJSON `/products`, `/users`, `/carts` | JSON over HTTPS |
| Ingestion | `ingestion/api_ingestion.py` | `raw_data/<batch_id>/{products,users,carts}.json` + `_manifest.json` |
| Extract | `extraction/extractor.py` | 4 flat DataFrames: products, customers, orders, order_items |
| Validate | `validation/rules.py`, `validation/validator.py` | clean frames; rejected frames with reason codes; `rejected_records/<run>/validation_report.json` + CSVs; `etl_rejected_records` |
| Transform | `transformation/transformer.py` | 7 table-shaped frames matching `database/schema.sql` |
| Load | `loading/loader.py` | upserts into PostgreSQL in one transaction; `etl_run_log` |
| Quality | `quality/data_quality.py` | `data_quality_results`; refreshes `mv_product_sales`, `mv_category_sales` |
| Orchestration | `airflow/dags/streamlens_pipeline.py` | scheduled DAG runs, retries, task logs |
| Presentation | `dashboard/app.py`, `dashboard/data.py` | Streamlit dashboard |

Steps pass data through `staging/<run_id>/` (pandas pickles) because each Airflow
task runs in its own process and XCom is meant for small values only. XCom carries
just the raw-batch path and summary counts. The `cleanup_staging` task deletes the
folder after every run, successful or not.

## 2. Data model

```mermaid
erDiagram
    categories ||--o{ products : "category_slug"
    products   ||--o{ order_items : "product_id"
    customers  ||--|| addresses : "customer_id (unique)"
    customers  ||--|| companies : "customer_id (unique)"
    customers  ||--o{ orders : "customer_id"
    orders     ||--|{ order_items : "order_id"

    categories { varchar category_slug PK
                 varchar category_name }
    products   { int product_id PK
                 varchar title
                 varchar category_slug FK
                 varchar brand
                 numeric price
                 numeric discount_percentage
                 numeric final_price
                 numeric rating
                 varchar rating_band
                 int stock
                 varchar stock_status }
    customers  { int customer_id PK
                 varchar full_name
                 varchar email
                 smallint age
                 varchar age_group
                 varchar gender }
    addresses  { bigint address_id PK
                 int customer_id FK
                 varchar city
                 varchar state
                 numeric latitude
                 numeric longitude }
    companies  { bigint company_id PK
                 int customer_id FK
                 varchar company_name
                 varchar department
                 varchar job_title }
    orders     { int order_id PK
                 int customer_id FK
                 int total_products
                 int total_quantity
                 numeric gross_amount
                 numeric net_amount
                 numeric discount_amount
                 numeric discount_rate }
    order_items { int order_id PK
                  smallint line_number PK
                  int product_id FK
                  int quantity
                  numeric unit_price
                  numeric line_gross
                  numeric line_net
                  numeric line_discount }
```

Audit and monitoring tables: `etl_run_log` (one row per run, updated as the run
progresses), `etl_rejected_records` (JSONB copy of every rejected record plus its
reasons), and `data_quality_results`. Analytics layer: `mv_product_sales` and
`mv_category_sales` (materialized views refreshed by Airflow), and
`v_etl_run_summary`.

### Design decisions

- **Source ids as primary keys** for products, customers and orders. DummyJSON is
  the system of record and its ids are stable. That makes upserts and foreign keys
  trivial, and lets the validator check references before anything is written.
- **Normalised to 3NF where it pays off.** Categories are a dimension (the slug
  is the key, the display name is derived). Addresses and companies are split out
  1:1 as in the Task 2 model. Order lines are their own table.
- **`order_items` keyed by (order_id, line_number).** The source has 12 carts
  listing the same product twice. A (order_id, product_id) key would force us to
  merge or drop real data.
- **No order timestamp.** The source doesn't have one, and we don't invent it.
- **Upsert (`ON CONFLICT DO UPDATE`), not insert-or-ignore.** Prices and stock
  can change between runs, and those changes should be picked up.
- **One transaction per load.** A failure never leaves orders without their
  lines, or customers without their addresses.
- **Rejected ≠ lost.** Every rejected record is stored with its original values
  and reason codes, in the DB, as CSV, and in a JSON report.
- **Defence in depth.** `CHECK` constraints repeat the key validation rules, and
  foreign keys are enforced by PostgreSQL. The validator catches problems first
  and records why.

## 3. Validation cascade

Entities are validated parents-first so that references are checked against
records that actually **passed** validation:

```
products ─┐
          ├─► order_items (product must be valid) ─┐
customers ┴──────────────────────────────────────── ├─► orders (customer valid, totals = Σ lines,
                                                     │           no rejected lines)
                                                     └─► lines of rejected orders → PARENT_ORDER_REJECTED
```

An order and its lines are always accepted or rejected together, so the database
never contains an order whose total disagrees with its lines.

## 4. The Airflow DAG

| Task | Calls | Notes |
|---|---|---|
| `ingest_api_data` | `step_ingest()` | 3 retries with exponential back-off; returns the batch path via XCom |
| `extract_raw_data` | `step_extract()` | applies the schema, registers the run (`running`) |
| `validate_data` | `step_validate()` | stores rejected records; fails above 20 % rejected |
| `transform_data` | `step_transform()` | |
| `load_to_database` | `step_load()` | single transaction |
| `run_data_quality_checks` | `step_quality_checks()` | fails on a critical check |
| `refresh_analytics` | `step_refresh_analytics()` | refreshes the views, marks the run `success` |
| `cleanup_staging` | `step_cleanup()` | `trigger_rule=all_done` |
| `report_pipeline_failure` | — | `trigger_rule=one_failed`; makes the DAG run *failed* even though cleanup succeeded |

Every task has an `on_failure_callback` that writes the error into `etl_run_log`,
so failures show up on the dashboard too. Schedule: `@daily`, `catchup=False`,
`max_active_runs=1`, 1-hour run timeout.

## 5. How the three task submissions were integrated

The original submissions used three different datasets: JSONPlaceholder users
(Tasks 1–2), synthetic Open-Meteo weather (Task 3), and an e-commerce topic
nobody had implemented. StreamLens moves all of them onto one e-commerce dataset,
keeping the engineering and replacing only the domain-specific parts.

| From | Kept | Changed / replaced | Removed |
|---|---|---|---|
| **Task 1 — ingestion** | `fetch → validate → save` structure, `requests` with timeout, explicit Timeout / ConnectionError / HTTPError / RequestException / invalid-response handling, raw wrapper `{source, ingestion_timestamp, record_count, data}`, reusable `ingest_api_data()` returning the output path | JSONPlaceholder `/users` → DummyJSON products/users/carts; added retry/back-off, completeness check, malformed-record count, timestamped immutable batches + manifest (was: one overwritten file), atomic writes, logging instead of `print` | `run_task1.ps1` (it reported success even on failure; replaced by `python -m ingestion.api_ingestion` / Airflow) |
| **Task 2 — modeling & DB** | PostgreSQL + psycopg 3, `.env` configuration with a clear error for missing settings, idempotent schema (`IF NOT EXISTS`), customer → address / company one-to-one model with unique FKs and `ON DELETE CASCADE`, non-unique indexed email/username (documented decision), `ON CONFLICT DO UPDATE` upserts, whole-batch transaction | Users model mapped onto DummyJSON users; extended with categories, products, orders, order_items; source id as PK (was surrogate + `external_id`) | Row-by-row loader and its validation (superseded by the Task 3-based validator — which also fixes the id-truncation bug found in review, where `3.9` silently became `3`) |
| **Task 3 — validation & ETL** | Extract → Validate → Transform → Load structure with `step_*` functions shared by the runner and the DAG, config-driven rule tables, reason-code accumulation, clean/rejected split, JSON validation report + rejected CSV, `etl_rejected_records`, `etl_run_log`, `v_etl_run_summary`, logger, NaN/numpy → SQL value helpers, batched SQLAlchemy inserts, pytest structure, DAG pattern (file handoff, XCom for small values, `all_done` cleanup) | Weather rules → e-commerce rules; added referential-integrity, format, blank-text, consistency and cascade checks; `ON CONFLICT DO NOTHING` → `DO UPDATE`; DDL consolidated into one `schema.sql`; DAG moved to Airflow 3 (`days_ago` removed), extended with ingestion, data-quality and analytics tasks and a failure watcher | Heat index, temperature/humidity/wind bands, `weather_processed`, synthetic weather generator and the **silent fallback to synthetic data** (a missing raw batch is now an error). The idea of injecting deliberate faults survives as `scripts/make_sample_batch.py --inject-errors`, using real e-commerce records |

Task 3's 32 weather unit tests (7 of which failed: 6 used `numpy_bool is True`,
one disagreed with the band boundary) were replaced by e-commerce tests with the
same structure.

## 6. Dashboard visual system

The charts use a validated reference palette:
- A single blue (`#2a78d6`) for single-series bars.
- An ordinal blue ramp for ordered bands (rating band, age group, order-value band).
- Reserved status colours (green / amber / red) only for stock status and
  valid/rejected, always paired with a text label.
- Hairline gridlines, no dual axes, hover tooltips on every mark.
