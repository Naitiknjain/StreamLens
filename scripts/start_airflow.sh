#!/usr/bin/env bash
# Start Airflow (scheduler, DAG processor, triggerer and web UI) for StreamLens.
#     bash scripts/start_airflow.sh
# Web UI: http://localhost:8080   (Ctrl+C to stop)
#
# The project's .env (DB_* settings) is read by the pipeline code itself, so the
# Airflow tasks use the same PostgreSQL database as the dashboard.
set -euo pipefail
SCRIPTS="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "$SCRIPTS/airflow_env.sh"

# Local demo only: skip the login page (every visitor is admin).  Remove this
# line to use Airflow's generated admin password instead
# ($AIRFLOW_HOME/simple_auth_manager_passwords.json.generated).
export AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS="${AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS:-True}"
export AIRFLOW__API__PORT="${AIRFLOW__API__PORT:-8080}"

exec airflow standalone
