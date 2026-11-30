"""Centralized configuration for the daily transaction pipeline."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from zoneinfo import ZoneInfo

REPO_ROOT = Path(__file__).resolve().parents[3]
TAIPEI_TZ = ZoneInfo("Asia/Taipei")

MIN_FILE_SIZE_BYTES = 50
LOOKBACK_DAYS = 2
REQUIRED_CORE_COLUMNS = (
    "transaction_id",
    "customer_id",
    "transaction_time",
    "amount",
    "status",
)
EXPECTED_FULL_COLUMNS = REQUIRED_CORE_COLUMNS + ("currency",)


@dataclass(frozen=True)
class PipelineConfig:
    duckdb_path: Path
    airflow_input_dir: Path
    airflow_success_dir: Path
    airflow_fail_dir: Path
    output_dir: Path
    dbt_bin: str
    dbt_project_dir: Path
    dbt_profiles_dir: Path
    alert_webhook_url: str = ""
    telegram_bot_token: str = ""
    telegram_chat_id: str = ""
    min_file_size_bytes: int = MIN_FILE_SIZE_BYTES
    lookback_days: int = LOOKBACK_DAYS

    @property
    def alerts_dir(self) -> Path:
        return self.output_dir / "alerts"

    @classmethod
    def from_env(cls) -> PipelineConfig:
        return cls(
            duckdb_path=Path(
                os.environ.get(
                    "DUCKDB_PATH",
                    str(REPO_ROOT / "data" / "warehouse" / "warehouse.duckdb"),
                )
            ),
            airflow_input_dir=Path(
                os.environ.get(
                    "AIRFLOW_INPUT_DIR",
                    str(REPO_ROOT / "airflow" / "airflow_input"),
                )
            ),
            airflow_success_dir=Path(
                os.environ.get(
                    "AIRFLOW_SUCCESS_DIR",
                    str(REPO_ROOT / "airflow" / "airflow_success"),
                )
            ),
            airflow_fail_dir=Path(
                os.environ.get(
                    "AIRFLOW_FAIL_DIR",
                    str(REPO_ROOT / "airflow" / "airflow_fail"),
                )
            ),
            output_dir=Path(
                os.environ.get("OUTPUT_DIR", str(REPO_ROOT / "output"))
            ),
            dbt_bin=os.environ.get("DBT_BIN", "/opt/dbt-venv/bin/dbt"),
            dbt_project_dir=Path(
                os.environ.get("DBT_PROJECT_DIR", str(REPO_ROOT / "dbt"))
            ),
            dbt_profiles_dir=Path(
                os.environ.get("DBT_PROFILES_DIR", str(REPO_ROOT / "dbt"))
            ),
            alert_webhook_url=os.environ.get("ALERT_WEBHOOK_URL", "").strip(),
            telegram_bot_token=os.environ.get("TELEGRAM_BOT_TOKEN", "").strip(),
            telegram_chat_id=os.environ.get("TELEGRAM_CHAT_ID", "").strip(),
        )

