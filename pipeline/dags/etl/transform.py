"""
Transform raw Geomet API records into the target table schema.

Responsibilities:
  - Rename API property keys to match the SQLite column names
  - Replace None / missing values with 0 for all numeric columns
  - Attach an insert_time timestamp (UTC) to every row
"""
import logging
from datetime import datetime, timezone
from typing import Any

logger = logging.getLogger(__name__)

# Maps API property names → SQLite column names
FIELD_MAP: dict[str, str] = {
    "CLIMATE_IDENTIFIER": "climate_identifier",
    "LOCAL_DATE": "local_date",
    "TEMP": "temp",
    "DEW_POINT_TEMP": "dew_point_temp",
    "HUMIDEX": "humidex",
    "PRECIP_AMOUNT": "precip_amount",
    "RELATIVE_HUMIDITY": "relative_humidity",
    "STATION_PRESSURE": "station_pressure",
    "VISIBILITY": "visibility",
    "WEATHER_ENG_DESC": "weather_eng_desc",
    "WINDCHILL": "windchill",
    "WIND_DIRECTION": "wind_direction",
    "WIND_SPEED": "wind_speed",
}

NUMERIC_COLUMNS: frozenset[str] = frozenset(
    {
        "temp",
        "dew_point_temp",
        "humidex",
        "precip_amount",
        "relative_humidity",
        "station_pressure",
        "visibility",
        "windchill",
        "wind_direction",
        "wind_speed",
    }
)


def _coerce_numeric(value: Any) -> Any:
    """Return the value unchanged, or 0 if it is None or unparseable."""
    if value is None:
        return 0
    # Value may already be int/float from the JSON response
    if isinstance(value, (int, float)):
        return value
    # Defensive: handle unexpected string representations
    try:
        return float(value)
    except (ValueError, TypeError):
        return 0


def transform_record(raw: dict, insert_time: str) -> dict:
    """Map and clean a single API record into the target column schema."""
    row: dict[str, Any] = {}
    for api_key, col_name in FIELD_MAP.items():
        value = raw.get(api_key)
        if col_name in NUMERIC_COLUMNS:
            value = _coerce_numeric(value)
        row[col_name] = value
    row["insert_time"] = insert_time
    return row


def transform(**context) -> list[dict]:
    """
    Airflow task callable: transform extracted records.

    Pulls the extraction payload from XCom and returns a list of
    row dicts ready for loading.
    """
    ti = context["ti"]
    payload: dict = ti.xcom_pull(task_ids="extract")

    records: list[dict] = payload["records"]
    insert_time = datetime.now(timezone.utc).isoformat()

    transformed = [transform_record(r, insert_time) for r in records]

    logger.info(
        "Transformed %d records for date=%s, insert_time=%s",
        len(transformed),
        payload["date"],
        insert_time,
    )
    return transformed
