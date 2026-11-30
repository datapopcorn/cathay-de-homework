#!/usr/bin/env bash
set -euo pipefail

# Copy original sample CSV files from sample_data/ into airflow/airflow_input/
# while preserving sample_data/ untouched for repeatable testing.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

SAMPLE_DIR="${PROJECT_ROOT}/sample_data"
INPUT_DIR="${PROJECT_ROOT}/airflow/airflow_input"
SUCCESS_DIR="${PROJECT_ROOT}/airflow/airflow_success"
FAIL_DIR="${PROJECT_ROOT}/airflow/airflow_fail"

mkdir -p "${INPUT_DIR}" "${SUCCESS_DIR}" "${FAIL_DIR}"

if [[ "${1:-}" == "--reset" ]]; then
  echo "[reset] Clearing airflow_input/, airflow_success/, airflow_fail/ CSV files..."
  rm -f "${INPUT_DIR}"/*.csv "${SUCCESS_DIR}"/*.csv "${FAIL_DIR}"/*.csv
fi

cp "${SAMPLE_DIR}"/transactions_*.csv "${INPUT_DIR}/"
echo "Staged sample CSV files into ${INPUT_DIR}:"
ls -la "${INPUT_DIR}"/transactions_*.csv

