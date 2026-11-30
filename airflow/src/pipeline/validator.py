"""File-level validation and schema drift detection for incoming CSV batches."""

from __future__ import annotations

import csv
from dataclasses import asdict, dataclass
from datetime import date
from pathlib import Path
from typing import Any

from pipeline.config import (
    EXPECTED_FULL_COLUMNS,
    REQUIRED_CORE_COLUMNS,
    PipelineConfig,
)
from pipeline.file_manager import batch_date_to_filename


@dataclass
class FileValidationResult:
    batch_date: str
    source_file: str
    file_path: str
    is_valid: bool
    file_size_bytes: int | None
    schema_columns: list[str]
    schema_drift_detected: bool
    schema_drift_detail: str | None
    raw_row_count: int
    error_code: str | None = None
    error_message: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def validate_transaction_file(
    batch_date: date,
    file_path: Path | None,
    missing_hint: str | None,
    config: PipelineConfig,
) -> FileValidationResult:
    """Validate file existence, minimum byte size, required columns, and non-empty rows.

    Blocking errors (fail batch + move to airflow_fail + ERROR alert):
      - FILE_NOT_FOUND
      - FILE_SIZE_TOO_SMALL (< 50 bytes)
      - EMPTY_FILE (no header)
      - MISSING_REQUIRED_COLUMNS (missing any core 5 column)
      - EMPTY_DATA_ROWS (header present, 0 non-empty data rows)

    Non-blocking schema drift (proceed + DQ WARNING alert):
      - Missing optional evolved column `currency` (defaults to UNKNOWN in dbt staging)
      - Unexpected extra columns beyond expected 6 columns
    """
    batch_date_str = batch_date.isoformat()
    filename = file_path.name if file_path is not None else batch_date_to_filename(batch_date)
    expected_path_str = (
        str(file_path)
        if file_path is not None
        else str(config.airflow_input_dir / filename)
    )

    if file_path is None or not file_path.is_file():
        return FileValidationResult(
            batch_date=batch_date_str,
            source_file=filename,
            file_path=expected_path_str,
            is_valid=False,
            file_size_bytes=None,
            schema_columns=[],
            schema_drift_detected=False,
            schema_drift_detail=None,
            raw_row_count=0,
            error_code="FILE_NOT_FOUND",
            error_message=missing_hint or f"Input file not found: {expected_path_str}",
        )

    file_size = file_path.stat().st_size
    if file_size < config.min_file_size_bytes:
        return FileValidationResult(
            batch_date=batch_date_str,
            source_file=filename,
            file_path=str(file_path),
            is_valid=False,
            file_size_bytes=file_size,
            schema_columns=[],
            schema_drift_detected=False,
            schema_drift_detail=None,
            raw_row_count=0,
            error_code="FILE_SIZE_TOO_SMALL",
            error_message=(
                f"File '{filename}' size is {file_size} bytes, "
                f"which is below the minimum threshold of {config.min_file_size_bytes} bytes."
            ),
        )

    with file_path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.reader(f)
        try:
            raw_header = next(reader)
        except StopIteration:
            return FileValidationResult(
                batch_date=batch_date_str,
                source_file=filename,
                file_path=str(file_path),
                is_valid=False,
                file_size_bytes=file_size,
                schema_columns=[],
                schema_drift_detected=False,
                schema_drift_detail=None,
                raw_row_count=0,
                error_code="EMPTY_FILE",
                error_message=f"File '{filename}' is empty and contains no header.",
            )

        columns = [col.strip() for col in raw_header]
        missing_core = [col for col in REQUIRED_CORE_COLUMNS if col not in columns]
        if missing_core:
            return FileValidationResult(
                batch_date=batch_date_str,
                source_file=filename,
                file_path=str(file_path),
                is_valid=False,
                file_size_bytes=file_size,
                schema_columns=columns,
                schema_drift_detected=True,
                schema_drift_detail=f"Missing required core columns: {missing_core}",
                raw_row_count=0,
                error_code="MISSING_REQUIRED_COLUMNS",
                error_message=(
                    f"File '{filename}' is missing required core columns {missing_core}. "
                    f"Found columns: {columns}."
                ),
            )

        data_row_count = sum(
            1 for row in reader if any(cell.strip() for cell in row)
        )
        if data_row_count == 0:
            return FileValidationResult(
                batch_date=batch_date_str,
                source_file=filename,
                file_path=str(file_path),
                is_valid=False,
                file_size_bytes=file_size,
                schema_columns=columns,
                schema_drift_detected=False,
                schema_drift_detail=None,
                raw_row_count=0,
                error_code="EMPTY_DATA_ROWS",
                error_message=(
                    f"File '{filename}' contains header only with 0 data rows."
                ),
            )

    drift_notes: list[str] = []
    if "currency" not in columns:
        drift_notes.append(
            "Missing evolved column 'currency' (5-column legacy schema); "
            "dbt staging will assign 'UNKNOWN' without assuming TWD."
        )
    extra_cols = [c for c in columns if c not in EXPECTED_FULL_COLUMNS]
    if extra_cols:
        drift_notes.append(f"Unexpected extra columns detected: {extra_cols}.")

    return FileValidationResult(
        batch_date=batch_date_str,
        source_file=filename,
        file_path=str(file_path),
        is_valid=True,
        file_size_bytes=file_size,
        schema_columns=columns,
        schema_drift_detected=bool(drift_notes),
        schema_drift_detail=" ".join(drift_notes) if drift_notes else None,
        raw_row_count=data_row_count,
    )

