"""Daily Transaction Batch Pipeline DAG (Airflow 2.x + DuckDB + dbt).

Schedule:
  - Daily at 00:30 UTC+8 (Asia/Taipei) via CronTriggerTimetable so logical_date
    (`ds`) directly matches the same-day file date YYYYMMDD.
  - max_active_runs=1 to honor DuckDB's single-writer lock safely during backfills.

Execution Modes:
  1. Scheduled / Backfill: processes `transactions_{{ ds_nodash }}.csv`.
  2. Manual with `conf.batch_date`: processes that single batch_date.
  3. Manual with `conf.start_date` + `conf.end_date`: processes all dates in range.
  4. Manual without parameters: scans and processes all CSV files in airflow_input/
     ordered chronologically.

Strict File State Machine:
  - Tasks strictly read from airflow_input/ ONLY.
  - Succeeded CSVs move to airflow_success/; failed CSVs move to airflow_fail/.
  - Rerun/Backfill requires explicit manual re-staging via scripts/requeue_files.sh.
"""

from __future__ import annotations

import json
import shlex
from datetime import date, datetime
from pathlib import Path
from typing import Any

import pendulum
from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.timetables.trigger import CronTriggerTimetable

from pipeline.alerting import AlertManager, AlertPayload, airflow_on_failure_callback
from pipeline.config import TAIPEI_TZ, PipelineConfig
from pipeline.file_manager import (
    archive_file,
    batch_date_to_filename,
    expand_date_range,
    parse_date_str,
    resolve_input_file,
    scan_input_files,
)
from pipeline.validator import validate_transaction_file
from pipeline.warehouse_client import WarehouseClient

DAG_ID = "daily_transaction_pipeline"


def _determine_targets(context: dict[str, Any], config: PipelineConfig) -> tuple[str, list[tuple[date, Path | None, str | None]]]:
    dag_run = context["dag_run"]
    conf = (dag_run.conf or {}) if dag_run else {}
    run_type = str(getattr(dag_run, "run_type", "")).lower()

    start_date_param = (conf.get("start_date") or "").strip()
    end_date_param = (conf.get("end_date") or "").strip()
    batch_date_param = (conf.get("batch_date") or "").strip()

    if start_date_param or end_date_param:
        if not (start_date_param and end_date_param):
            raise AirflowFailException(
                "Both 'start_date' and 'end_date' must be provided for range mode."
            )
        dates = expand_date_range(start_date_param, end_date_param)
        targets = [
            (dt, *resolve_input_file(dt, config))
            for dt in dates
        ]
        return "manual_range", targets

    if batch_date_param:
        dt = parse_date_str(batch_date_param)
        path, hint = resolve_input_file(dt, config)
        return "manual_single_date", [(dt, path, hint)]

    if run_type == "manual":
        scanned = scan_input_files(config)
        return "manual_scan_all", [(dt, path, None) for dt, path in scanned]

    # Scheduled or Backfill run: use logical_date in Asia/Taipei
    logical_dt = context["logical_date"].in_timezone("Asia/Taipei").date()
    path, hint = resolve_input_file(logical_dt, config)
    mode = "backfill" if "backfill" in run_type else "scheduled"
    return mode, [(logical_dt, path, hint)]


def discover_and_validate_files(**context: Any) -> dict[str, Any]:
    config = PipelineConfig.from_env()
    alert_manager = AlertManager.from_config(config)
    warehouse = WarehouseClient(config.duckdb_path)

    started_at = datetime.now(TAIPEI_TZ)
    ti = context["task_instance"]
    dag_run = context["dag_run"]
    run_id = dag_run.run_id
    log_url = getattr(ti, "log_url", None)

    execution_mode, targets = _determine_targets(context, config)

    if not targets:
        finished_at = datetime.now(TAIPEI_TZ)
        today_str = datetime.now(TAIPEI_TZ).date().isoformat()
        alert_manager.emit(
            AlertPayload(
                severity="ERROR",
                event_type="NO_INPUT_FILES",
                dag_id=DAG_ID,
                run_id=run_id,
                task_id=ti.task_id,
                batch_date=today_str,
                try_number=ti.try_number,
                file_path=str(config.airflow_input_dir),
                message=(
                    f"No transactions_YYYYMMDD.csv files found in {config.airflow_input_dir}. "
                    "Stage files via ./scripts/stage_sample_data.sh or ./scripts/requeue_files.sh."
                ),
                details={"execution_mode": execution_mode},
                log_url=log_url,
            )
        )
        raise AirflowFailException(
            f"[ALERT_EMITTED] No CSV files found in {config.airflow_input_dir}."
        )

    valid_files: list[dict[str, Any]] = []
    failed_files: list[dict[str, Any]] = []

    for batch_dt, file_path, missing_hint in targets:
        result = validate_transaction_file(batch_dt, file_path, missing_hint, config)
        if result.is_valid:
            valid_files.append(result.to_dict())
            continue

        # Invalid file: archive to airflow_fail/ if present, record FAILED run, emit ERROR alert
        archived_path = result.file_path
        if file_path is not None and file_path.is_file():
            archived_path = str(archive_file(file_path, config.airflow_fail_dir))

        finished_at = datetime.now(TAIPEI_TZ)
        warehouse.record_pipeline_run(
            run_id=run_id,
            batch_date=result.batch_date,
            try_number=ti.try_number,
            execution_mode=execution_mode,
            status="FAILED",
            source_file=result.source_file,
            file_size_bytes=result.file_size_bytes,
            schema_columns=result.schema_columns,
            schema_drift_detected=result.schema_drift_detected,
            raw_row_count=result.raw_row_count,
            valid_row_count=0,
            quarantined_row_count=0,
            recalculated_dates=[],
            started_at=started_at,
            finished_at=finished_at,
            error_code=result.error_code,
            error_message=result.error_message,
        )
        alert_manager.emit(
            AlertPayload(
                severity="ERROR",
                event_type=result.error_code or "FILE_VALIDATION_FAILED",
                dag_id=DAG_ID,
                run_id=run_id,
                task_id=ti.task_id,
                batch_date=result.batch_date,
                try_number=ti.try_number,
                file_path=archived_path,
                file_size_bytes=result.file_size_bytes,
                message=result.error_message or "File validation failed.",
                details={
                    "execution_mode": execution_mode,
                    "source_file": result.source_file,
                    "schema_columns": result.schema_columns,
                    "archived_to": archived_path,
                },
                log_url=log_url,
            )
        )
        failed_files.append(result.to_dict())

    if not valid_files:
        warehouse.export_pipeline_runs_only(config.output_dir)
        summary = "; ".join(
            f"{f['source_file']} ({f['error_code']})" for f in failed_files
        )
        raise AirflowFailException(
            f"[ALERT_EMITTED] Validation failed for all target file(s): {summary}"
        )

    return {
        "execution_mode": execution_mode,
        "started_at": started_at.isoformat(),
        "valid_files": valid_files,
        "failed_files": failed_files,
    }


def ingest_to_raw(**context: Any) -> dict[str, Any]:
    config = PipelineConfig.from_env()
    alert_manager = AlertManager.from_config(config)
    warehouse = WarehouseClient(config.duckdb_path)

    ti = context["task_instance"]
    dag_run = context["dag_run"]
    run_id = dag_run.run_id
    log_url = getattr(ti, "log_url", None)

    manifest = ti.xcom_pull(task_ids="discover_and_validate_files")
    valid_files: list[dict[str, Any]] = manifest["valid_files"]

    loaded_counts = warehouse.replace_raw_batches(
        [(item["batch_date"], Path(item["file_path"])) for item in valid_files]
    )
    batch_dates: list[str] = []

    for item in valid_files:
        file_path = Path(item["file_path"])
        item["loaded_raw_rows"] = loaded_counts.get(item["batch_date"], 0)
        batch_dates.append(item["batch_date"])

        if item["schema_drift_detected"]:
            alert_manager.emit(
                AlertPayload(
                    severity="WARNING",
                    event_type="SCHEMA_DRIFT_MISSING_CURRENCY",
                    dag_id=DAG_ID,
                    run_id=run_id,
                    task_id=ti.task_id,
                    batch_date=item["batch_date"],
                    try_number=ti.try_number,
                    file_path=str(file_path),
                    file_size_bytes=item["file_size_bytes"],
                    message=item["schema_drift_detail"] or "Schema drift detected.",
                    details={
                        "source_file": item["source_file"],
                        "schema_columns": item["schema_columns"],
                    },
                    log_url=log_url,
                )
            )

    dbt_vars_json = json.dumps(
        {"batch_dates": batch_dates, "run_id": run_id},
        ensure_ascii=False,
    )
    return {
        **manifest,
        "batch_dates": batch_dates,
        "dbt_vars_shell": shlex.quote(dbt_vars_json),
    }


def export_and_archive(**context: Any) -> dict[str, Any]:
    config = PipelineConfig.from_env()
    alert_manager = AlertManager.from_config(config)
    warehouse = WarehouseClient(config.duckdb_path)

    ti = context["task_instance"]
    dag_run = context["dag_run"]
    run_id = dag_run.run_id
    log_url = getattr(ti, "log_url", None)

    manifest = ti.xcom_pull(task_ids="ingest_to_raw")
    execution_mode: str = manifest["execution_mode"]
    started_at = datetime.fromisoformat(manifest["started_at"])
    valid_files: list[dict[str, Any]] = manifest["valid_files"]
    failed_files: list[dict[str, Any]] = manifest["failed_files"]
    batch_dates: list[str] = manifest["batch_dates"]

    dq_metrics = warehouse.get_batch_dq_metrics(
        batch_dates, lookback_days=config.lookback_days
    )
    finished_at = datetime.now(TAIPEI_TZ)

    archived_success: list[str] = []
    for item in valid_files:
        bdate = item["batch_date"]
        metrics = dq_metrics.get(bdate, {})
        quarantine_records = metrics.get("quarantine_records", [])

        if quarantine_records:
            error_breakdown: dict[str, int] = {}
            for rec in quarantine_records:
                code = rec["error_code"]
                error_breakdown[code] = error_breakdown.get(code, 0) + 1

            alert_manager.emit(
                AlertPayload(
                    severity="WARNING",
                    event_type="QUARANTINED_TRANSACTIONS",
                    dag_id=DAG_ID,
                    run_id=run_id,
                    task_id=ti.task_id,
                    batch_date=bdate,
                    try_number=ti.try_number,
                    file_path=item["file_path"],
                    file_size_bytes=item["file_size_bytes"],
                    message=(
                        f"Quarantined {len(quarantine_records)} anomalous transaction row(s) "
                        f"in {item['source_file']}: {error_breakdown}"
                    ),
                    details={
                        "source_file": item["source_file"],
                        "quarantined_row_count": len(quarantine_records),
                        "error_breakdown": error_breakdown,
                        "records": quarantine_records,
                    },
                    log_url=log_url,
                )
            )

        warehouse.record_pipeline_run(
            run_id=run_id,
            batch_date=bdate,
            try_number=ti.try_number,
            execution_mode=execution_mode,
            status="SUCCESS",
            source_file=item["source_file"],
            file_size_bytes=item["file_size_bytes"],
            schema_columns=item["schema_columns"],
            schema_drift_detected=item["schema_drift_detected"],
            raw_row_count=metrics.get("raw_row_count", item["raw_row_count"]),
            valid_row_count=metrics.get("valid_row_count", 0),
            quarantined_row_count=metrics.get("quarantined_row_count", 0),
            recalculated_dates=metrics.get("recalculated_dates", []),
            started_at=started_at,
            finished_at=finished_at,
        )

        src_path = Path(item["file_path"])
        if src_path.is_file():
            dest_path = archive_file(src_path, config.airflow_success_dir)
            archived_success.append(str(dest_path))

    exported_paths = warehouse.export_all_outputs(config.output_dir)

    if failed_files:
        summary = "; ".join(
            f"{f['source_file']} ({f['error_code']})" for f in failed_files
        )
        raise AirflowFailException(
            f"[ALERT_EMITTED] Batch completed {len(valid_files)} valid file(s) "
            f"but failed {len(failed_files)} invalid file(s): {summary}"
        )

    return {
        "execution_mode": execution_mode,
        "processed_batch_dates": batch_dates,
        "archived_success": archived_success,
        "exported_paths": exported_paths,
    }


default_args = {
    "owner": "cathay-data-engineering",
    "depends_on_past": False,
    "retries": 0,
    "on_failure_callback": airflow_on_failure_callback,
}

with DAG(
    dag_id=DAG_ID,
    description=(
        "Daily transaction ELT pipeline (Airflow + DuckDB + dbt) with "
        "file validation, anomaly quarantine, 2-day lookback recalculation, "
        "latest-state idempotency, and pluggable alerting."
    ),
    default_args=default_args,
    schedule=CronTriggerTimetable("30 0 * * *", timezone="Asia/Taipei"),
    start_date=pendulum.datetime(2026, 6, 1, tz="Asia/Taipei"),
    catchup=False,
    max_active_runs=1,
    tags=["cathay", "transactions", "duckdb", "dbt", "daily-batch"],
    params={
        "batch_date": Param(
            default="",
            type=["string", "null"],
            description="Optional single batch date (YYYY-MM-DD). Leave empty in manual run to scan all airflow_input/ CSVs.",
        ),
        "start_date": Param(
            default="",
            type=["string", "null"],
            description="Optional range start date (YYYY-MM-DD). Must be paired with end_date.",
        ),
        "end_date": Param(
            default="",
            type=["string", "null"],
            description="Optional range end date (YYYY-MM-DD). Must be paired with start_date.",
        ),
    },
) as dag:
    t_validate = PythonOperator(
        task_id="discover_and_validate_files",
        python_callable=discover_and_validate_files,
    )

    t_ingest = PythonOperator(
        task_id="ingest_to_raw",
        python_callable=ingest_to_raw,
    )

    t_dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            '"${DBT_BIN:-/opt/dbt-venv/bin/dbt}" build '
            '--project-dir "${DBT_PROJECT_DIR:-/opt/airflow/dbt}" '
            '--profiles-dir "${DBT_PROFILES_DIR:-/opt/airflow/dbt}" '
            '--vars {{ ti.xcom_pull(task_ids="ingest_to_raw")["dbt_vars_shell"] }}'
        ),
    )

    t_export = PythonOperator(
        task_id="export_and_archive",
        python_callable=export_and_archive,
    )

    t_validate >> t_ingest >> t_dbt_build >> t_export

