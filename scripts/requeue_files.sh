#!/usr/bin/env bash
set -euo pipefail

# Move archived CSV files from airflow_success/ or airflow_fail/ back to airflow_input/
# before running Airflow backfill or rerun (strict manual re-stage SOP).
#
# Usage:
#   ./scripts/requeue_files.sh 20260602 [20260603 ...]
#   ./scripts/requeue_files.sh 2026-06-02
#   ./scripts/requeue_files.sh --all

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

INPUT_DIR="${PROJECT_ROOT}/airflow/airflow_input"
SUCCESS_DIR="${PROJECT_ROOT}/airflow/airflow_success"
FAIL_DIR="${PROJECT_ROOT}/airflow/airflow_fail"

mkdir -p "${INPUT_DIR}" "${SUCCESS_DIR}" "${FAIL_DIR}"

if [[ $# -eq 0 ]]; then
  echo "Usage: $0 <YYYYMMDD|YYYY-MM-DD> [...] | --all" >&2
  exit 1
fi

if [[ "$1" == "--all" ]]; then
  moved=0
  for src_dir in "${SUCCESS_DIR}" "${FAIL_DIR}"; do
    for f in "${src_dir}"/transactions_*.csv; do
      [[ -e "$f" ]] || continue
      mv "$f" "${INPUT_DIR}/"
      echo "Requeued $(basename "$f") from $(basename "${src_dir}")/ -> airflow_input/"
      moved=$((moved + 1))
    done
  done
  if [[ ${moved} -eq 0 ]]; then
    echo "No archived files found in airflow_success/ or airflow_fail/."
  fi
  exit 0
fi

for raw_date in "$@"; do
  ymd="${raw_date//-/}"
  filename="transactions_${ymd}.csv"

  if [[ -f "${INPUT_DIR}/${filename}" ]]; then
    echo "Already in airflow_input/: ${filename}"
  elif [[ -f "${SUCCESS_DIR}/${filename}" ]]; then
    mv "${SUCCESS_DIR}/${filename}" "${INPUT_DIR}/"
    echo "Requeued ${filename} from airflow_success/ -> airflow_input/"
  elif [[ -f "${FAIL_DIR}/${filename}" ]]; then
    mv "${FAIL_DIR}/${filename}" "${INPUT_DIR}/"
    echo "Requeued ${filename} from airflow_fail/ -> airflow_input/"
  else
    echo "ERROR: ${filename} not found in airflow_input/, airflow_success/, or airflow_fail/." >&2
    exit 1
  fi
done

