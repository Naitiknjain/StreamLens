# StreamLens — Airflow environment.  Source it (don't execute it):
#
#     source scripts/airflow_env.sh
#
# Works from any directory.  Override any variable by exporting it first.

_streamlens_scripts="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export STREAMLENS_HOME="${STREAMLENS_HOME:-$(dirname "$_streamlens_scripts")}"

# Airflow keeps its own metadata DB, logs and config here — outside the project
# folder (and outside OneDrive/Dropbox, which do not cope well with SQLite).
export AIRFLOW_HOME="${AIRFLOW_HOME:-$HOME/airflow-streamlens}"
export AIRFLOW__CORE__DAGS_FOLDER="$STREAMLENS_HOME/airflow/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False

# Python virtual environment with Airflow + project dependencies.
STREAMLENS_AIRFLOW_VENV="${STREAMLENS_AIRFLOW_VENV:-$HOME/streamlens-airflow}"
if [ -f "$STREAMLENS_AIRFLOW_VENV/bin/activate" ]; then
    # shellcheck disable=SC1091
    source "$STREAMLENS_AIRFLOW_VENV/bin/activate"
else
    echo "Airflow venv not found at $STREAMLENS_AIRFLOW_VENV — run scripts/setup_airflow.sh first." >&2
fi

echo "STREAMLENS_HOME=$STREAMLENS_HOME"
echo "AIRFLOW_HOME=$AIRFLOW_HOME"
