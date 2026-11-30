"""Pluggable alerting framework and Airflow failure callbacks.

Supports two severity levels:
  - ERROR   : blocking pipeline / file validation / dbt failures
  - WARNING : non-blocking DQ anomalies (schema drift, quarantined rows)

Default sinks (persistence, zero external dependencies):
  1. StructuredLogSink -> JSON log line in Airflow task logs
  2. LocalFileSink     -> JSON file under output/alerts/
  3. DuckDBAlertSink   -> ops.pipeline_alerts table (fault-tolerant)

Optional active push notifiers:
  4. WebhookNotifier   -> Slack/Teams webhook if ALERT_WEBHOOK_URL is set
  5. TelegramNotifier  -> Telegram Bot API if TELEGRAM_BOT_TOKEN & TELEGRAM_CHAT_ID are set
"""

from __future__ import annotations

import json
import logging
import os
import urllib.request
import uuid
from abc import ABC, abstractmethod
from dataclasses import asdict, dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

from pipeline.config import TAIPEI_TZ, PipelineConfig
from pipeline.warehouse_client import WarehouseClient

logger = logging.getLogger("pipeline.alerting")


class AlreadyAlertedError(Exception):
    """Sentinel wrapper indicating a specific ERROR alert has already been emitted."""


@dataclass
class AlertPayload:
    severity: str  # "ERROR" | "WARNING"
    event_type: str
    message: str
    dag_id: str | None = None
    run_id: str | None = None
    task_id: str | None = None
    batch_date: str | None = None
    try_number: int | None = None
    file_path: str | None = None
    file_size_bytes: int | None = None
    details: dict[str, Any] = field(default_factory=dict)
    log_url: str | None = None
    alert_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    timestamp_utc8: str = field(
        default_factory=lambda: datetime.now(TAIPEI_TZ).isoformat(timespec="seconds")
    )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class AlertHandler(ABC):
    @abstractmethod
    def handle(self, payload: AlertPayload) -> None:
        raise NotImplementedError


class StructuredLogSink(AlertHandler):
    def handle(self, payload: AlertPayload) -> None:
        serialized = json.dumps(payload.to_dict(), ensure_ascii=False)
        if payload.severity == "ERROR":
            logger.error("[PIPELINE_ALERT] %s", serialized)
        else:
            logger.warning("[PIPELINE_ALERT] %s", serialized)


class LocalFileSink(AlertHandler):
    def __init__(self, alerts_dir: Path) -> None:
        self.alerts_dir = alerts_dir

    def handle(self, payload: AlertPayload) -> None:
        self.alerts_dir.mkdir(parents=True, exist_ok=True)
        ts_compact = datetime.now(TAIPEI_TZ).strftime("%Y%m%dT%H%M%S")
        batch_slug = (payload.batch_date or "unknown").replace("-", "")
        event_slug = payload.event_type.lower()
        short_id = payload.alert_id[:8]
        filename = f"{ts_compact}_{payload.severity}_{batch_slug}_{event_slug}_{short_id}.json"
        dest = self.alerts_dir / filename
        tmp = dest.with_suffix(".json.tmp")
        tmp.write_text(
            json.dumps(payload.to_dict(), ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
        os.replace(tmp, dest)


class DuckDBAlertSink(AlertHandler):
    def __init__(self, db_path: Path) -> None:
        self.client = WarehouseClient(db_path)

    def handle(self, payload: AlertPayload) -> None:
        try:
            self.client.insert_alert(payload.to_dict())
        except Exception as exc:
            # Never mask file/log sinks if DuckDB is locked or unavailable
            logger.warning(
                "Failed to persist alert %s to DuckDB ops.pipeline_alerts: %s",
                payload.alert_id,
                exc,
            )


class WebhookNotifier(AlertHandler):
    """Optional Slack / Teams compatible JSON webhook notifier."""

    def __init__(self, webhook_url: str, timeout_sec: float = 5.0) -> None:
        self.webhook_url = webhook_url
        self.timeout_sec = timeout_sec

    def handle(self, payload: AlertPayload) -> None:
        body = {
            "text": (
                f"[{payload.severity}] {payload.event_type} | "
                f"dag={payload.dag_id} batch_date={payload.batch_date} | "
                f"{payload.message}"
            ),
            "alert": payload.to_dict(),
        }
        req = urllib.request.Request(
            self.webhook_url,
            data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout_sec):
                pass
        except Exception as exc:
            logger.warning(
                "Webhook notification failed for alert %s: %s",
                payload.alert_id,
                exc,
            )


class TelegramNotifier(AlertHandler):
    """Optional Telegram Bot API notifier (enabled when bot token + chat_id are set)."""

    def __init__(
        self, bot_token: str, chat_id: str, timeout_sec: float = 5.0
    ) -> None:
        self.api_url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
        self.chat_id = chat_id
        self.timeout_sec = timeout_sec

    def handle(self, payload: AlertPayload) -> None:
        icon = "🚨" if payload.severity == "ERROR" else "⚠️"
        lines = [
            f"{icon} [{payload.severity}] {payload.event_type}",
            f"DAG: {payload.dag_id or '-'} | Task: {payload.task_id or '-'}",
            f"Batch Date: {payload.batch_date or '-'} | Run ID: {payload.run_id or '-'}",
            f"Message: {payload.message}",
            f"Time (UTC+8): {payload.timestamp_utc8}",
        ]
        if payload.file_path:
            lines.append(
                f"File: {payload.file_path} ({payload.file_size_bytes} bytes)"
            )
        body = {
            "chat_id": self.chat_id,
            "text": "\n".join(lines),
        }
        req = urllib.request.Request(
            self.api_url,
            data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout_sec):
                pass
        except Exception as exc:
            logger.warning(
                "Telegram notification failed for alert %s: %s",
                payload.alert_id,
                exc,
            )


class AlertManager:
    def __init__(self, handlers: list[AlertHandler]) -> None:
        self.handlers = handlers

    @classmethod
    def from_config(cls, config: PipelineConfig) -> AlertManager:
        handlers: list[AlertHandler] = [
            StructuredLogSink(),
            LocalFileSink(config.alerts_dir),
            DuckDBAlertSink(config.duckdb_path),
        ]
        if config.alert_webhook_url:
            handlers.append(WebhookNotifier(config.alert_webhook_url))
        if config.telegram_bot_token and config.telegram_chat_id:
            handlers.append(
                TelegramNotifier(
                    config.telegram_bot_token, config.telegram_chat_id
                )
            )
        return cls(handlers)

    def emit(self, payload: AlertPayload) -> AlertPayload:
        for handler in self.handlers:
            handler.handle(payload)
        return payload


def airflow_on_failure_callback(context: dict[str, Any]) -> None:
    """Airflow on_failure_callback for unexpected / dbt task failures.

    Skips duplicate emission if the task already raised a sentinel
    `AlreadyAlertedError` (e.g., per-file validation failures that already
    archived the bad file and emitted detailed alerts).
    """
    exception = context.get("exception")
    if isinstance(exception, AlreadyAlertedError) or (
        exception is not None
        and "AlreadyAlertedError" in type(exception).__name__
    ):
        return
    if exception is not None and "[ALERT_EMITTED]" in str(exception):
        return

    config = PipelineConfig.from_env()
    alert_manager = AlertManager.from_config(config)

    ti = context.get("task_instance")
    dag_run = context.get("dag_run")
    dag = context.get("dag")

    logical_dt = context.get("logical_date")
    if logical_dt is not None and hasattr(logical_dt, "in_timezone"):
        batch_date = logical_dt.in_timezone("Asia/Taipei").date().isoformat()
    else:
        batch_date = context.get("ds")
    if dag_run is not None and getattr(dag_run, "conf", None):
        batch_date = dag_run.conf.get("batch_date") or batch_date

    payload = AlertPayload(
        severity="ERROR",
        event_type="TASK_FAILURE",
        dag_id=dag.dag_id if dag is not None else None,
        run_id=dag_run.run_id if dag_run is not None else None,
        task_id=ti.task_id if ti is not None else None,
        batch_date=str(batch_date) if batch_date else None,
        try_number=getattr(ti, "try_number", None),
        message=f"Airflow task failed: {exception}",
        details={
            "exception_type": type(exception).__name__ if exception else None,
            "exception_message": str(exception) if exception else None,
        },
        log_url=getattr(ti, "log_url", None),
    )
    alert_manager.emit(payload)

