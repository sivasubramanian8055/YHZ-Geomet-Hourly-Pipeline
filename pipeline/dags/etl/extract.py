"""
Extract hourly climate data from the Environment Canada Geomet API.
Retrieves all hourly records for the latest available date at station 8202251
(Halifax Stanfield International Airport).
"""
import logging

import requests

logger = logging.getLogger(__name__)

API_BASE_URL = "https://api.weather.gc.ca/collections/climate-hourly/items"
CLIMATE_IDENTIFIER = "8202251"
REQUEST_TIMEOUT = 30
PAGE_LIMIT = 100


def fetch_latest_date() -> str:
    """
    Return the most recent date (YYYY-MM-DD) that has data available.
    Args: None
    Returns: str: The latest date with available data in YYYY-MM-DD format.
    """
    params = {
        "CLIMATE_IDENTIFIER": CLIMATE_IDENTIFIER,
        "f": "json",
        "limit": 1,
        "sortby": "-LOCAL_DATE",
        "skipGeometry": "true",
    }
    response = requests.get(API_BASE_URL, params=params, timeout=REQUEST_TIMEOUT)
    response.raise_for_status()

    features = response.json().get("features", [])
    if not features:
        raise ValueError(
            f"No records found for CLIMATE_IDENTIFIER={CLIMATE_IDENTIFIER}"
        )

    # LOCAL_DATE may be a full ISO datetime string; take only the date portion
    raw_date = features[0]["properties"]["LOCAL_DATE"]
    return raw_date[:10]


def fetch_records_for_date(date: str) -> list[dict]:
    """
    Fetch all hourly records for the given date from the API.
    Args: date (str): The date to fetch records for, in YYYY-MM-DD format.
    Returns: list[dict]: A list of property dicts, one per hourly record.
    """
    all_records: list[dict] = []
    offset = 0

    while True:
        params = {
            "CLIMATE_IDENTIFIER": CLIMATE_IDENTIFIER,
            "datetime": f"{date}T00:00:00Z/{date}T23:59:59Z",
            "f": "json",
            "limit": PAGE_LIMIT,
            "offset": offset,
            "skipGeometry": "true",
        }
        response = requests.get(API_BASE_URL, params=params, timeout=REQUEST_TIMEOUT)
        response.raise_for_status()

        data = response.json()
        features = data.get("features", [])

        # Client-side date filter as a safety net in case the API is lenient
        records = [
            f["properties"]
            for f in features
            if f["properties"].get("LOCAL_DATE", "")[:10] == date
        ]
        all_records.extend(records)

        logger.info(
            "Fetched page offset=%d: %d features, %d matched date=%s",
            offset,
            len(features),
            len(records),
            date,
        )

        if len(features) < PAGE_LIMIT:
            break

        offset += PAGE_LIMIT

    logger.info("Extraction complete: %d total records for %s", len(all_records), date)
    return all_records


def extract(**context) -> dict:
    """
    Airflow task callable: extract records and push to XCom.
    Args:
        **context: Airflow context dictionary passed by the task runner.
    Returns:
        dict: A dict with keys:
            date    - the extracted date string (YYYY-MM-DD)
            records - list of raw property dicts from the API
    """
    date = fetch_latest_date()
    logger.info("Latest available date: %s", date)

    records = fetch_records_for_date(date)

    if not records:
        raise ValueError(f"No hourly records returned for date={date}")

    return {"date": date, "records": records}
