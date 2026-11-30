#!/usr/bin/env bash
set -euo pipefail

# Reset the entire local environment back to a completely clean state:
#   - Stops and removes Docker containers & Postgres metadata volume
#   - Removes DuckDB warehouse files, output CSVs, alert JSONs
#   - Clears airflow_input/, airflow_success/, airflow_fail/ CSVs
#   - Removes Airflow logs and dbt target/logs artifacts
#   - Preserves sample_data/ and all .gitkeep files untouched

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

cd "${PROJECT_ROOT}"

echo "[1/4] Stopping Docker Compose stack and removing volumes..."
docker compose down -v --remove-orphans

echo "[2/4] Clearing DuckDB warehouse and output artifacts..."
find "${PROJECT_ROOT}/data/warehouse" -maxdepth 1 -name '*.duckdb*' -delete
find "${PROJECT_ROOT}/output" -maxdepth 1 -name '*.csv' -delete
find "${PROJECT_ROOT}/output/alerts" -maxdepth 1 -name '*.json' -delete

echo "[3/4] Clearing airflow_input/, airflow_success/, airflow_fail/ CSV files..."
find "${PROJECT_ROOT}/airflow/airflow_input" \
     "${PROJECT_ROOT}/airflow/airflow_success" \
     "${PROJECT_ROOT}/airflow/airflow_fail" \
     -maxdepth 1 -name '*.csv' -delete

echo "[4/4] Removing Airflow logs and dbt build/log artifacts..."
rm -rf "${PROJECT_ROOT}/airflow/logs" \
       "${PROJECT_ROOT}/dbt/target" \
       "${PROJECT_ROOT}/dbt/logs"

echo "Done! Environment is completely clean (sample_data/ preserved)."

