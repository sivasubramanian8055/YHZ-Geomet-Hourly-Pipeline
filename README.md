# YHZ Geomet Hourly Pipeline

## Overview

This is a production-ready ETL pipeline that extracts hourly climate data for Halifax Stanfield International Airport (climate station `8202251`) from Environment Canada's Geomet API, transforms it, and loads it into a SQLite database. The pipeline is orchestrated with Apache Airflow and fully containerized with Docker.

- **Source API**: `https://api.weather.gc.ca/collections/climate-hourly/items`
- **Target table**: `hiaa_geomet_hourly` (SQLite)
- **Schedule**: Daily at 04:00 UTC (automatically, no manual intervention required)

---

## Getting Started

### Prerequisites

- [Docker](https://docs.docker.com/get-docker/) (v20.10+)
- [Docker Compose](https://docs.docker.com/compose/install/) (v2.0+)

No other dependencies need to be installed manually — everything runs inside Docker containers.

### Setup

**Linux / macOS**

```bash
# Clone the repository
git clone https://github.com/sivasubramanian8055/system-Engineer-Assessment
cd system-Engineer-Assessment

# Start the full stack (Airflow + PostgreSQL)
docker compose up -d

# Follow initialization logs — wait for airflow-init to complete (~60 seconds)
docker compose logs -f airflow-init
```

**Windows (PowerShell or Command Prompt)**

```powershell
# Clone the repository
git clone https://github.com/sivasubramanian8055/system-Engineer-Assessment
cd system-Engineer-Assessment

# Start the full stack
docker compose up -d

# Follow initialization logs
docker compose logs -f airflow-init
```

Once `airflow-init` exits with code 0, the stack is ready.

### Stopping the Stack

```bash
# Stop containers (data is preserved)
docker compose down
```

---

### Triggering the DAG

The pipeline runs automatically at **04:00 UTC daily**. To trigger it on demand:

#### Via the Airflow UI

1. Open [http://localhost:8080](http://localhost:8080) in your browser
2. Log in with username `admin` and password `admin`
3. Find the `yhz_geomet_hourly` DAG in the DAG list
4. Click the **Trigger DAG** button (▶) on the right side of the row
5. Confirm in the dialog — the run will appear under the **Runs** column

#### Via the Command Line

**Linux / macOS**

```bash
docker compose exec airflow-scheduler airflow dags trigger yhz_geomet_hourly
```

**Windows**

```powershell
docker compose exec airflow-scheduler airflow dags trigger yhz_geomet_hourly
```

The command is identical on both platforms since it runs inside the Linux container.

---

### Viewing Results

Once the DAG has completed, query the database to verify data was loaded.

**From the host machine — Linux / macOS**

```bash
sqlite3 data/yhz_db.sqlite \
  "SELECT local_date, COUNT(*) as records FROM hiaa_geomet_hourly GROUP BY local_date ORDER BY local_date DESC;"
```

**From the host machine — Windows**

```powershell
sqlite3 data\yhz_db.sqlite "SELECT local_date, COUNT(*) as records FROM hiaa_geomet_hourly GROUP BY local_date ORDER BY local_date DESC;"
```
A successful run will show one date row with `24` records (one per hour).

---

## Architecture

The pipeline is an Airflow DAG with five sequential tasks:

![DAG Architecture](assets/dag-arch.jpg)

| Task | Module | Description |
|------|--------|-------------|
| `check` | `etl/validation.py` | Validates DB state before fetching; skips the run if today's 24 records already exist; clears partial loads |
| `extract` | `etl/extract.py` | Queries the API to find the latest available date, then paginates and fetches all 24 hourly records |
| `transform` | `etl/transform.py` | Maps API field names to DB column names; coerces numeric `NULL`s to `0`; stamps a UTC `insert_time` |
| `load` | `etl/load.py` | Batch-inserts all transformed records into `hiaa_geomet_hourly` using a single parameterized `executemany()` call |
| `check_load` | `etl/validation.py` | Verifies exactly 24 records were inserted by the load task; fails the pipeline if the count does not match |

**Task flow**: `check → extract → transform → load → check_load`

Data is passed between tasks using Airflow XCom (in-memory key-value store). The `check` task uses a `ShortCircuitOperator` — if data is already complete it returns `False` and all downstream tasks are skipped automatically. The `check_load` task reads the row count returned by `load` via XCom and raises an error if it is not exactly 24.

---

## File Structure

```
.
├── docker-compose.yml              # Airflow + PostgreSQL stack definition
├── requirements.txt                # Python dependencies
├── data/
│   └── yhz_db.sqlite               # SQLite database (mounted into container at runtime)
└── pipeline/
    └── dags/
        ├── yhz_geomet_hourly_dag.py    # Airflow DAG definition and task wiring
        └── etl/
            ├── __init__.py
            ├── validation.py           # Pre-run idempotency check and post-load record count validation
            ├── extract.py              # API extraction task
            ├── transform.py            # Field mapping and data cleaning task
            └── load.py                 # SQLite insert task
```
