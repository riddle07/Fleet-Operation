# Operation Fleed

ETL pipeline for fleet telemetry data. Builds a star schema in SQLite from raw
vehicle telemetry, vehicles, drivers, customers, and trips, with anomaly
detection for overspeeding, excessive idling, and GPS jumps.

## Setup

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

## Run

```bash
python -m src.pipeline
```

Output: `output/fleet.db` (SQLite), `logs/dq_summary_<run_id>.json`.

## Layout

```
data/raw/   source CSVs + parquet
sql/        DDL
src/        pipeline code
docs/       data model notes
```
