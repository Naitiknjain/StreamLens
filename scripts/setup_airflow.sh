#!/usr/bin/env bash
# One-time Airflow setup (Linux / WSL / macOS).  Run from anywhere:
#     bash scripts/setup_airflow.sh
# Creates a virtualenv (default ~/streamlens-airflow), installs Airflow 3.3.2 +
# project dependencies with the official constraints file, and initialises
# Airflow's metadata database.
set -euo pipefail

AIRFLOW_VERSION="3.3.2"
VENV="${STREAMLENS_AIRFLOW_VENV:-$HOME/streamlens-airflow}"
PY_VERSION="$(python3 -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
CONSTRAINTS="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PY_VERSION}.txt"
SCRIPTS="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "Python ${PY_VERSION}; virtualenv: ${VENV}"
if [ ! -x "$VENV/bin/python" ]; then
    if ! python3 -m venv "$VENV" 2>/dev/null; then
        # Ubuntu without the python3-venv package (no ensurepip) and no sudo:
        # create the venv without pip and bootstrap pip with the official PyPA script.
        echo "ensurepip unavailable - bootstrapping pip with get-pip.py"
        rm -rf "$VENV"
        python3 -m venv --without-pip "$VENV"
        curl -sS https://bootstrap.pypa.io/get-pip.py -o /tmp/get-pip.py
        "$VENV/bin/python" /tmp/get-pip.py -q
    fi
fi

"$VENV/bin/pip" install -q --upgrade pip
"$VENV/bin/pip" install -q -r "$SCRIPTS/../requirements-airflow.txt" --constraint "$CONSTRAINTS"

# shellcheck disable=SC1091
source "$SCRIPTS/airflow_env.sh"
airflow db migrate
airflow version
echo "Airflow is ready.  Start it with:  bash scripts/start_airflow.sh"
