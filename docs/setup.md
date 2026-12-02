# StreamLens — Setup Guide

This guide assumes the typical team machine: **Windows + PostgreSQL** for the
database, pipeline and dashboard, and **WSL 2 (Ubuntu)** for Airflow, which does
not run natively on Windows. On Linux or macOS, run everything in one shell and
skip the WSL notes.

## 1. PostgreSQL

1. Install PostgreSQL 14+ (https://www.postgresql.org/download/). Remember the
   `postgres` password.
2. Create the databases (PowerShell; add PostgreSQL's `bin` folder to `PATH`,
   or use pgAdmin):
   ```powershell
   createdb -U postgres streamlens
   createdb -U postgres streamlens_test     # only needed for integration tests
   ```

## 2. Python environment (Windows)

```powershell
cd path\to\StreamLens
py -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
Copy-Item .env.example .env
notepad .env                                # set DB_PASSWORD etc.
python -m database.connection --init        # "Connection successful" + schema applied
```

> Tip: if the project lives in OneDrive, create the virtual environment outside
> it (e.g. `py -m venv $HOME\venvs\streamlens`) to avoid syncing thousands of
> files.

## 3. First pipeline run (without Airflow)

```powershell
python -m etl.etl_pipeline
```

This calls the API, writes `raw_data/<batch>/`, then validates, transforms and
loads the data. The last lines print a summary: extracted = valid = loaded =
1410 on the current DummyJSON dataset.

## 4. Dashboard

```powershell
streamlit run dashboard/app.py
```

Open http://localhost:8501. Run it **from the project folder**, so Streamlit
picks up `.streamlit/config.toml` (theme, no first-run e-mail prompt).

## 5. Airflow in WSL

### 5.1 WSL and networking

```powershell
wsl --install -d Ubuntu      # once, if WSL isn't installed yet
```

Airflow tasks inside WSL must reach PostgreSQL on Windows. Check the WSL
networking mode from Ubuntu:

```bash
wslinfo --networking-mode
```

- **`mirrored`** (recommended): `DB_HOST=localhost` works from WSL as-is.
- **`nat`** (older default): either switch to mirrored mode — create
  `%UserProfile%\.wslconfig` containing

  ```ini
  [wsl2]
  networkingMode=mirrored
  ```

  and run `wsl --shutdown` — or point WSL at the Windows host IP
  (`ip route show default | awk '{print $3}'`). In that case PostgreSQL must
  listen on that interface (`listen_addresses` in `postgresql.conf`) and allow
  the WSL subnet in `pg_hba.conf`.

### 5.2 Install and start

The project folder is visible from WSL under `/mnt/c/...`. Airflow reads the
same `.env`, so the dashboard and Airflow use the same database.

```bash
cd "/mnt/c/Users/<you>/path/to/StreamLens"
bash scripts/setup_airflow.sh     # ~5 min: venv ~/streamlens-airflow, Airflow 3.3.2, metadata DB
bash scripts/start_airflow.sh     # scheduler + DAG processor + triggerer + UI on :8080
```

`setup_airflow.sh` also handles Ubuntu images without `python3-venv` (no
`ensurepip`): it bootstraps pip with the official `get-pip.py`, so no `sudo`
is needed.

### 5.3 Trigger and monitor

Open http://localhost:8080 → **streamlens_pipeline**.

- Un-pause the DAG with the toggle. With `@daily` and `catchup=False`, the
  scheduler immediately runs the latest daily interval.
- **▶ Trigger** starts an extra manual run.
- The **Grid** view shows each task's state. Click a task square → **Logs** to
  see the pipeline's own log lines (validation counts, load counts, DQ results).

CLI equivalents (second WSL terminal):

```bash
source scripts/airflow_env.sh
airflow dags list-import-errors               # should print "No data found"
airflow dags unpause streamlens_pipeline
airflow dags trigger streamlens_pipeline
airflow dags list-runs streamlens_pipeline
airflow dags test streamlens_pipeline         # one full run in the foreground, no scheduler needed
```

`scripts/airflow_env.sh` sets `STREAMLENS_HOME`, `AIRFLOW_HOME`
(`~/airflow-streamlens`, outside OneDrive) and `AIRFLOW__CORE__DAGS_FOLDER`
(this project's `airflow/dags`), and activates the Airflow virtualenv.

## 6. Tests

```powershell
python -m pytest                              # Windows: unit + integration (DAG tests skip)
```

```bash
source scripts/airflow_env.sh && python -m pytest   # WSL: also runs the DAG tests
```

Integration tests use `streamlens_test` (override with
`STREAMLENS_TEST_DB_NAME`, which must end in `_test`) and wipe it. They are
skipped when it is unreachable.

## 7. Troubleshooting

| Symptom | Fix |
|---|---|
| `Missing database settings` / `password authentication failed` | Check `.env` in the project root (`DB_*`). |
| Dashboard: "Cannot reach the StreamLens database" | PostgreSQL service not running, or wrong `.env`. |
| Dashboard: "The database has no data yet" | Run the pipeline once (section 3 or the DAG). |
| DAG not listed in Airflow | Start Airflow with `scripts/start_airflow.sh` (it sets the DAGs folder); check `airflow dags list-import-errors`. |
| Airflow tasks can't connect to PostgreSQL | WSL networking (section 5.1). |
| `No complete raw batch found` | Run ingestion first (`python -m ingestion.api_ingestion`) — the pipeline never falls back to fake data. |
| `Rejection rate … exceeds the limit` | The source or schema changed; read `rejected_records/<run_id>/validation_report.json`. |
| Port 8080 or 8501 already in use | `AIRFLOW__API__PORT=8081 bash scripts/start_airflow.sh` / `streamlit run dashboard/app.py --server.port 8502` |
