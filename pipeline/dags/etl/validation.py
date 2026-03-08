"""
Validation task: check whether the latest full date already has complete data.

  - If 24 records exist  → return False (ShortCircuitOperator skips extract, transform, load).
  - If 1–23 records exist → delete the partial set, return True (pipeline proceeds fresh).
  - If 0 records exist   → return True (pipeline proceeds normally).
"""
import logging
import sqlite3

from etl.extract import fetch_latest_date

logger = logging.getLogger(__name__)

TABLE_NAME = "hiaa_geomet_hourly"
EXPECTED_HOURLY_RECORDS = 24


def validate_db_state(db_path: str, **context) -> bool:
    """
    Airflow task callable: validate DB state before running ETL.
    Args:
        db_path: Path to the SQLite database, passed via op_kwargs in the DAG.
    Returns:
        False if data is already complete (skips downstream tasks), True otherwise.
    """
    date = fetch_latest_date()
    logger.info("Latest available date: %s", date)

    with sqlite3.connect(db_path) as conn:
        (existing,) = conn.execute(
            f"SELECT COUNT(*) FROM {TABLE_NAME} WHERE local_date LIKE ?",
            (f"{date}%",),
        ).fetchone()

    if existing >= EXPECTED_HOURLY_RECORDS:
        logger.info(
            "Data already complete for %s (%d records) — skipping pipeline",
            date,
            existing,
        )
        return False

    if existing > 0:
        logger.warning(
            "Deleting %d partial records for %s before re-fetching",
            existing,
            date,
        )
        with sqlite3.connect(db_path) as conn:
            conn.execute(
                f"DELETE FROM {TABLE_NAME} WHERE local_date LIKE ?",
                (f"{date}%",),
            )

    return True


def validate_load(**context) -> None:
    """
    Airflow task callable: verify 24 records were inserted by the load task.
    Raises ValueError if the count does not match, failing the task.
    """
    ti = context["ti"]
    inserted: int = ti.xcom_pull(task_ids="load")
    logger.info("Load check — inserted: %d, expected: %d", inserted, EXPECTED_HOURLY_RECORDS)
    if inserted != EXPECTED_HOURLY_RECORDS:
        raise ValueError(
            f"Load check failed: expected {EXPECTED_HOURLY_RECORDS} records but got {inserted}"
        )
    logger.info("Load check passed: %d records inserted", inserted)
