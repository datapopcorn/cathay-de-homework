"""Pure-DML DuckDB warehouse client for raw ingestion, ops tracking, and CSV export.

NOTE: Schema and table DDL live strictly in `warehouse/init/*.sql` and are applied
by the standalone `warehouse-init` service (separation of concerns). This client
performs runtime DML and read-only queries only.
"""

from __future__ import annotations

import csv
import json
import os
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb

from pipeline.config import LOOKBACK_DAYS, TAIPEI_TZ


class WarehouseClient:
    def __init__(self, db_path: Path | str) -> None:
        self.db_path = Path(db_path)

    def _connect(self) -> duckdb.DuckDBPyConnection:
        if not self.db_path.exists():
            raise FileNotFoundError(
                f"DuckDB warehouse not initialized at {self.db_path}. "
                "Run warehouse-init (python warehouse/init_warehouse.py) first."
            )
        return duckdb.connect(str(self.db_path))

    def replace_raw_batches(
        self,
        batches: list[tuple[str, Path]],
    ) -> dict[str, int]:
        """Truncate transient raw.transactions and atomically load the current run's batch(es).

        Stores every source CSV column verbatim as VARCHAR (1:1 column names),
        with system ingestion metadata placed last. Historical persistence is
        handled downstream by incremental dbt models (stg_transactions_history,
        fct_transactions, mart_quarantine_transactions, mart_daily_summary).
        """
        ingested_at = datetime.now(TAIPEI_TZ)
        rows_to_insert: list[tuple[Any, ...]] = []
        counts_by_batch: dict[str, int] = {}

        for batch_date, file_path in batches:
            row_num = 0
            with file_path.open("r", encoding="utf-8-sig", newline="") as f:
                reader = csv.reader(f)
                raw_header = next(reader)
                columns = [col.strip() for col in raw_header]

                for raw_values in reader:
                    if not any(cell.strip() for cell in raw_values):
                        continue
                    row_num += 1
                    row_dict = {
                        columns[idx]: (
                            raw_values[idx] if idx < len(raw_values) else ""
                        )
                        for idx in range(len(columns))
                    }
                    rows_to_insert.append(
                        (
                            row_dict.get("transaction_id"),
                            row_dict.get("customer_id"),
                            row_dict.get("transaction_time"),
                            row_dict.get("amount"),
                            row_dict.get("status"),
                            row_dict.get("currency"),
                            batch_date,
                            file_path.name,
                            row_num,
                            json.dumps(row_dict, ensure_ascii=False),
                            ingested_at,
                        )
                    )
            counts_by_batch[batch_date] = row_num

        con = self._connect()
        try:
            con.execute("BEGIN TRANSACTION")
            con.execute("DELETE FROM raw.transactions")
            con.executemany(
                """
                INSERT INTO raw.transactions (
                    transaction_id,
                    customer_id,
                    transaction_time,
                    amount,
                    status,
                    currency,
                    batch_date,
                    source_file,
                    source_row_num,
                    raw_payload,
                    ingested_at
                ) VALUES (
                    ?, ?, ?, ?, ?, ?, CAST(? AS DATE), ?, ?, ?, ?
                )
                """,
                rows_to_insert,
            )
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
        finally:
            con.close()

        return counts_by_batch

    def record_pipeline_run(
        self,
        *,
        run_id: str,
        batch_date: str,
        try_number: int = 1,
        execution_mode: str,
        status: str,
        source_file: str,
        file_size_bytes: int | None,
        schema_columns: list[str],
        schema_drift_detected: bool,
        raw_row_count: int,
        valid_row_count: int,
        quarantined_row_count: int,
        recalculated_dates: list[str],
        started_at: datetime,
        finished_at: datetime,
        error_code: str | None = None,
        error_message: str | None = None,
    ) -> None:
        duration_sec = round(
            max((finished_at - started_at).total_seconds(), 0.0), 3
        )
        con = self._connect()
        try:
            con.execute(
                """
                INSERT OR REPLACE INTO ops.pipeline_runs (
                    run_id,
                    batch_date,
                    try_number,
                    execution_mode,
                    status,
                    source_file,
                    file_size_bytes,
                    schema_columns,
                    schema_drift_detected,
                    raw_row_count,
                    valid_row_count,
                    quarantined_row_count,
                    recalculated_dates,
                    started_at,
                    finished_at,
                    duration_sec,
                    error_code,
                    error_message
                ) VALUES (
                    ?, CAST(? AS DATE), ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
                )
                """,
                [
                    run_id,
                    batch_date,
                    try_number,
                    execution_mode,
                    status,
                    source_file,
                    file_size_bytes,
                    ",".join(schema_columns),
                    schema_drift_detected,
                    raw_row_count,
                    valid_row_count,
                    quarantined_row_count,
                    ",".join(recalculated_dates),
                    started_at,
                    finished_at,
                    duration_sec,
                    error_code,
                    error_message,
                ],
            )
        finally:
            con.close()

    def insert_alert(self, alert_dict: dict[str, Any]) -> None:
        con = self._connect()
        try:
            con.execute(
                """
                INSERT OR REPLACE INTO ops.pipeline_alerts (
                    alert_id,
                    timestamp_utc8,
                    severity,
                    event_type,
                    dag_id,
                    run_id,
                    task_id,
                    batch_date,
                    try_number,
                    file_path,
                    file_size_bytes,
                    message,
                    details,
                    log_url
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    alert_dict["alert_id"],
                    alert_dict["timestamp_utc8"],
                    alert_dict["severity"],
                    alert_dict["event_type"],
                    alert_dict.get("dag_id"),
                    alert_dict.get("run_id"),
                    alert_dict.get("task_id"),
                    alert_dict.get("batch_date"),
                    alert_dict.get("try_number"),
                    alert_dict.get("file_path"),
                    alert_dict.get("file_size_bytes"),
                    alert_dict["message"],
                    json.dumps(alert_dict.get("details") or {}, ensure_ascii=False),
                    alert_dict.get("log_url"),
                ],
            )
        finally:
            con.close()

    def get_batch_dq_metrics(
        self, batch_dates: list[str], lookback_days: int = LOOKBACK_DAYS
    ) -> dict[str, dict[str, Any]]:
        """Query dbt staging/quarantine models to gather per-batch DQ metrics and recalc dates."""
        if not batch_dates:
            return {}

        con = self._connect()
        try:
            results: dict[str, dict[str, Any]] = {}
            for batch_date_str in batch_dates:
                counts_row = con.execute(
                    """
                    SELECT
                        COUNT(*) AS raw_count,
                        SUM(CASE WHEN is_valid THEN 1 ELSE 0 END) AS valid_count,
                        SUM(CASE WHEN NOT is_valid THEN 1 ELSE 0 END) AS quarantine_count
                    FROM analytics.stg_transactions
                    WHERE batch_date = CAST(? AS DATE)
                    """,
                    [batch_date_str],
                ).fetchone()

                involved_rows = con.execute(
                    """
                    SELECT DISTINCT CAST(transaction_date AS VARCHAR) AS txn_date
                    FROM analytics.stg_transactions
                    WHERE batch_date = CAST(? AS DATE)
                      AND is_valid = TRUE
                      AND transaction_date IS NOT NULL
                    ORDER BY txn_date
                    """,
                    [batch_date_str],
                ).fetchall()

                quarantine_rows = con.execute(
                    """
                    SELECT
                        source_row_num,
                        transaction_id,
                        error_code,
                        error_detail,
                        raw_payload
                    FROM analytics.mart_quarantine_transactions
                    WHERE batch_date = CAST(? AS DATE)
                    ORDER BY source_row_num
                    """,
                    [batch_date_str],
                ).fetchall()

                batch_dt = date.fromisoformat(batch_date_str)
                recalc_set = {row[0] for row in involved_rows}
                for offset in range(lookback_days + 1):
                    recalc_set.add((batch_dt - timedelta(days=offset)).isoformat())

                results[batch_date_str] = {
                    "raw_row_count": int(counts_row[0] or 0),
                    "valid_row_count": int(counts_row[1] or 0),
                    "quarantined_row_count": int(counts_row[2] or 0),
                    "involved_dates": sorted(row[0] for row in involved_rows),
                    "recalculated_dates": sorted(recalc_set),
                    "quarantine_records": [
                        {
                            "source_row_num": r[0],
                            "transaction_id": r[1],
                            "error_code": r[2],
                            "error_detail": r[3],
                            "raw_payload": r[4],
                        }
                        for r in quarantine_rows
                    ],
                }
            return results
        finally:
            con.close()

    def _export_query_to_csv(
        self, con: duckdb.DuckDBPyConnection, query: str, dest_path: Path
    ) -> Path:
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = dest_path.with_suffix(dest_path.suffix + ".tmp")

        cursor = con.execute(query)
        headers = [col[0] for col in cursor.description]
        rows = cursor.fetchall()

        with tmp_path.open("w", encoding="utf-8", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(headers)
            for row in rows:
                writer.writerow(
                    ["" if val is None else str(val) for val in row]
                )

        os.replace(tmp_path, dest_path)
        return dest_path

    def export_pipeline_runs_only(self, output_dir: Path) -> Path:
        """Export ops.pipeline_runs even when validation fails before dbt models exist."""
        con = self._connect()
        try:
            return self._export_query_to_csv(
                con,
                """
                SELECT
                    run_id,
                    CAST(batch_date AS VARCHAR) AS batch_date,
                    try_number,
                    execution_mode,
                    status,
                    source_file,
                    file_size_bytes,
                    schema_columns,
                    schema_drift_detected,
                    raw_row_count,
                    valid_row_count,
                    quarantined_row_count,
                    recalculated_dates,
                    CAST(started_at AS VARCHAR) AS started_at,
                    CAST(finished_at AS VARCHAR) AS finished_at,
                    duration_sec,
                    error_code,
                    error_message
                FROM ops.pipeline_runs
                ORDER BY started_at, batch_date, try_number
                """,
                output_dir / "pipeline_runs.csv",
            )
        finally:
            con.close()

    def export_all_outputs(self, output_dir: Path) -> dict[str, str]:
        """Atomically export daily_summary, transactions, quarantine, and pipeline_runs CSVs."""
        con = self._connect()
        try:
            exports = {
                "daily_summary": str(
                    self._export_query_to_csv(
                        con,
                        """
                        SELECT
                            CAST(transaction_date AS VARCHAR) AS transaction_date,
                            currency,
                            transaction_count,
                            CAST(total_amount AS VARCHAR) AS total_amount,
                            CAST(updated_at AS VARCHAR) AS updated_at
                        FROM analytics.mart_daily_summary
                        ORDER BY transaction_date, currency
                        """,
                        output_dir / "daily_summary.csv",
                    )
                ),
                "transactions": str(
                    self._export_query_to_csv(
                        con,
                        """
                        SELECT
                            transaction_id,
                            customer_id,
                            CAST(transaction_time AS VARCHAR) AS transaction_time,
                            CAST(transaction_date AS VARCHAR) AS transaction_date,
                            CAST(amount AS VARCHAR) AS amount,
                            status,
                            currency,
                            CAST(batch_date AS VARCHAR) AS batch_date,
                            source_file,
                            CAST(ingested_at AS VARCHAR) AS ingested_at
                        FROM analytics.fct_transactions
                        ORDER BY transaction_date, transaction_id
                        """,
                        output_dir / "transactions.csv",
                    )
                ),
                "quarantine_transactions": str(
                    self._export_query_to_csv(
                        con,
                        """
                        SELECT
                            transaction_id,
                            customer_id,
                            transaction_time,
                            amount,
                            status,
                            currency,
                            error_code,
                            error_detail,
                            CAST(batch_date AS VARCHAR) AS batch_date,
                            source_file,
                            source_row_num,
                            raw_payload,
                            CAST(ingested_at AS VARCHAR) AS ingested_at
                        FROM analytics.mart_quarantine_transactions
                        ORDER BY batch_date, source_row_num
                        """,
                        output_dir / "quarantine_transactions.csv",
                    )
                ),
                "pipeline_runs": str(
                    self._export_query_to_csv(
                        con,
                        """
                        SELECT
                            run_id,
                            CAST(batch_date AS VARCHAR) AS batch_date,
                            try_number,
                            execution_mode,
                            status,
                            source_file,
                            file_size_bytes,
                            schema_columns,
                            schema_drift_detected,
                            raw_row_count,
                            valid_row_count,
                            quarantined_row_count,
                            recalculated_dates,
                            CAST(started_at AS VARCHAR) AS started_at,
                            CAST(finished_at AS VARCHAR) AS finished_at,
                            duration_sec,
                            error_code,
                            error_message
                        FROM ops.pipeline_runs
                        ORDER BY started_at, batch_date, try_number
                        """,
                        output_dir / "pipeline_runs.csv",
                    )
                ),
            }
            return exports
        finally:
            con.close()

