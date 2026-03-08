"""Load transformed records into the yhz_db.hiaa_geomet_hourly SQLite table."""

import logging
import sqlite3

logger = logging.getLogger(__name__)

TABLE_NAME = "hiaa_geomet_hourly"

# Column order must match the CREATE TABLE definition
COLUMNS: list[str] = [
    "climate_identifier",
    "local_date",
    "temp",
    "dew_point_temp",
    "humidex",
    "precip_amount",
    "relative_humidity",
    "station_pressure",
    "visibility",
    "weather_eng_desc",
    "windchill",
    "wind_direction",
    "wind_speed",
    "insert_time",
]


def load_records(db_path: str, records: list[dict]) -> int:
    """
    Insert records into the SQLite table.
    Args:
        db_path: Absolute path to the SQLite database file.
        records: List of row dicts produced by the transform step.
    Returns:
        Number of rows inserted.
    """
    if not records:
        logger.warning("No records to load — skipping insert")
        return 0

    placeholders = ", ".join("?" for _ in COLUMNS)
    column_list = ", ".join(COLUMNS)
    insert_sql = f"INSERT INTO {TABLE_NAME} ({column_list}) VALUES ({placeholders})"

    rows = [tuple(record[col] for col in COLUMNS) for record in records]

    with sqlite3.connect(db_path) as conn:
        conn.executemany(insert_sql, rows)
        conn.commit()

    logger.info("Inserted %d rows into %s at %s", len(rows), TABLE_NAME, db_path)
    return len(rows)


def load(db_path: str, **context) -> int:
    """
    Airflow task callable: load transformed records into SQLite.
    Args:
        db_path: Path to the SQLite database, passed via op_kwargs in the DAG.
    """
    ti = context["ti"]
    records: list[dict] = ti.xcom_pull(task_ids="transform")
    return load_records(db_path, records)
