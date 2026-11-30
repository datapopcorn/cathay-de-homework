"""File discovery and archival lifecycle management.

Enforces the strict single-entry state machine:
  - airflow_input/   : PENDING / IN-FLIGHT (sole read source for DAG tasks)
  - airflow_success/ : PROCESSED_OK archive
  - airflow_fail/    : PROCESSED_FAIL archive

Rerun/Backfill files MUST be explicitly re-staged back into airflow_input/
(e.g. via scripts/requeue_files.sh) before execution.
"""

from __future__ import annotations

import re
import shutil
from datetime import date, datetime, timedelta
from pathlib import Path

from pipeline.config import PipelineConfig

FILENAME_PATTERN = re.compile(r"^transactions_(\d{8})\.csv$")


def batch_date_to_filename(batch_date: date) -> str:
    return f"transactions_{batch_date.strftime('%Y%m%d')}.csv"


def parse_date_str(date_str: str) -> date:
    cleaned = date_str.strip()
    for fmt in ("%Y-%m-%d", "%Y%m%d"):
        try:
            return datetime.strptime(cleaned, fmt).date()
        except ValueError:
            continue
    raise ValueError(
        f"Invalid date string '{date_str}'. Expected YYYY-MM-DD or YYYYMMDD."
    )


def parse_batch_date_from_filename(filename: str) -> date | None:
    match = FILENAME_PATTERN.match(filename)
    if not match:
        return None
    try:
        return datetime.strptime(match.group(1), "%Y%m%d").date()
    except ValueError:
        return None


def expand_date_range(start_date_str: str, end_date_str: str) -> list[date]:
    start = parse_date_str(start_date_str)
    end = parse_date_str(end_date_str)
    if start > end:
        raise ValueError(
            f"start_date ({start.isoformat()}) must be <= end_date ({end.isoformat()})."
        )
    days = (end - start).days + 1
    return [start + timedelta(days=offset) for offset in range(days)]


def resolve_input_file(
    batch_date: date, config: PipelineConfig
) -> tuple[Path | None, str | None]:
    """Strictly locate target CSV inside airflow_input/.

    Never returns archived paths from airflow_success/ or airflow_fail/.
    If missing from airflow_input/, inspects archive folders solely to produce
    an actionable diagnostic hint for operators.
    """
    filename = batch_date_to_filename(batch_date)
    input_path = config.airflow_input_dir / filename
    if input_path.is_file():
        return input_path, None

    ymd = batch_date.strftime("%Y%m%d")
    if (config.airflow_success_dir / filename).is_file():
        hint = (
            f"{filename} is already archived in airflow_success/. "
            f"For rerun/backfill, explicitly re-stage it first via: "
            f"./scripts/requeue_files.sh {ymd}"
        )
        return None, hint

    if (config.airflow_fail_dir / filename).is_file():
        hint = (
            f"{filename} is archived in airflow_fail/. "
            f"Fix/verify the file and re-stage it first via: "
            f"./scripts/requeue_files.sh {ymd}"
        )
        return None, hint

    return None, (
        f"{filename} was not found in airflow_input/ "
        f"(nor in airflow_success/ or airflow_fail/)."
    )


def scan_input_files(config: PipelineConfig) -> list[tuple[date, Path]]:
    """Scan all transactions_YYYYMMDD.csv files in airflow_input/ ordered by date."""
    if not config.airflow_input_dir.exists():
        return []

    discovered: list[tuple[date, Path]] = []
    for entry in config.airflow_input_dir.iterdir():
        if not entry.is_file():
            continue
        batch_dt = parse_batch_date_from_filename(entry.name)
        if batch_dt is not None:
            discovered.append((batch_dt, entry))

    discovered.sort(key=lambda item: item[0])
    return discovered


def archive_file(src_path: Path, target_dir: Path) -> Path:
    """Move a processed file from airflow_input/ into success or fail archive."""
    target_dir.mkdir(parents=True, exist_ok=True)
    dest_path = target_dir / src_path.name
    if dest_path.exists():
        dest_path.unlink()
    shutil.move(str(src_path), str(dest_path))
    return dest_path

