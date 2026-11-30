"""Standalone idempotent DuckDB warehouse initializer.

Runs all SQL DDL files under `warehouse/init/*.sql` in lexical order.
Invoked by the `warehouse-init` Docker service and test fixtures so DDL
stays strictly decoupled from Airflow runtime tasks.
"""

from __future__ import annotations

import logging
import os
from pathlib import Path

import duckdb

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("warehouse_init")

REPO_ROOT = Path(__file__).resolve().parent.parent


def init_warehouse(
    db_path: Path | str | None = None,
    init_dir: Path | str | None = None,
) -> Path:
    resolved_db = Path(
        db_path
        or os.environ.get(
            "DUCKDB_PATH", str(REPO_ROOT / "data" / "warehouse" / "warehouse.duckdb")
        )
    )
    resolved_init_dir = Path(
        init_dir
        or os.environ.get("WAREHOUSE_INIT_DIR", str(REPO_ROOT / "warehouse" / "init"))
    )

    resolved_db.parent.mkdir(parents=True, exist_ok=True)
    sql_files = sorted(resolved_init_dir.glob("*.sql"))
    if not sql_files:
        raise FileNotFoundError(f"No SQL init files found in {resolved_init_dir}")

    logger.info("Initializing DuckDB warehouse at %s", resolved_db)
    con = duckdb.connect(str(resolved_db))
    try:
        for sql_file in sql_files:
            logger.info("Applying DDL script: %s", sql_file.name)
            con.execute(sql_file.read_text(encoding="utf-8"))
    finally:
        con.close()

    logger.info("Warehouse initialization complete.")
    return resolved_db


if __name__ == "__main__":
    init_warehouse()

