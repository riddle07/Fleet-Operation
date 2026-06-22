DROP TABLE IF EXISTS fact_anomaly_events;
DROP TABLE IF EXISTS fact_daily_vehicle_summary;
DROP TABLE IF EXISTS fact_trip_summary;
DROP TABLE IF EXISTS rejected_telemetry;
DROP TABLE IF EXISTS dq_rejections;
DROP TABLE IF EXISTS dim_vehicle;
DROP TABLE IF EXISTS dim_driver;
DROP TABLE IF EXISTS dim_customer;
DROP TABLE IF EXISTS dim_date;
DROP TABLE IF EXISTS dim_time;

CREATE TABLE dim_customer (
    customer_id     TEXT PRIMARY KEY,
    customer_name   TEXT NOT NULL,
    city            TEXT,
    industry        TEXT
);

CREATE TABLE dim_vehicle (
    vehicle_id          TEXT PRIMARY KEY,
    vehicle_number      TEXT,
    vehicle_type        TEXT NOT NULL,
    customer_id         TEXT,
    registration_date   TEXT,
    speed_limit_kmph    INTEGER NOT NULL,
    FOREIGN KEY (customer_id) REFERENCES dim_customer(customer_id)
);

CREATE TABLE dim_driver (
    driver_id       TEXT PRIMARY KEY,
    driver_name     TEXT NOT NULL,
    phone           TEXT,
    license_number  TEXT,
    vehicle_id      TEXT,
    joining_date    TEXT,
    FOREIGN KEY (vehicle_id) REFERENCES dim_vehicle(vehicle_id)
);

CREATE TABLE dim_date (
    date_id         INTEGER PRIMARY KEY,
    full_date       TEXT NOT NULL,
    day             INTEGER NOT NULL,
    month           INTEGER NOT NULL,
    year            INTEGER NOT NULL,
    day_of_week     TEXT NOT NULL,
    is_weekend      INTEGER NOT NULL
);

CREATE TABLE dim_time (
    time_id         INTEGER PRIMARY KEY,
    hour            INTEGER NOT NULL,
    minute          INTEGER NOT NULL,
    hour_of_day     INTEGER NOT NULL
);

CREATE TABLE dq_rejections (
    run_id          TEXT NOT NULL,
    check_name      TEXT NOT NULL,
    rejected_count  INTEGER NOT NULL,
    total_count     INTEGER NOT NULL,
    rejection_pct   REAL NOT NULL,
    sample_reason   TEXT
);

CREATE TABLE rejected_telemetry (
    event_id        TEXT,
    vehicle_id      TEXT,
    driver_id       TEXT,
    trip_id         TEXT,
    event_timestamp TEXT,
    latitude        REAL,
    longitude       REAL,
    speed_kmph      REAL,
    rejection_reason TEXT NOT NULL
);

CREATE TABLE fact_trip_summary (
    trip_id             TEXT PRIMARY KEY,
    vehicle_id          TEXT,
    driver_id           TEXT,
    planned_start       TEXT,
    planned_end         TEXT,
    origin_city         TEXT,
    destination_city    TEXT,
    status              TEXT,
    actual_start         TEXT,
    actual_end           TEXT,
    actual_distance_km   REAL,
    avg_speed            REAL,
    idle_time_mins        REAL,
    stoppage_count        INTEGER,
    FOREIGN KEY (vehicle_id) REFERENCES dim_vehicle(vehicle_id),
    FOREIGN KEY (driver_id) REFERENCES dim_driver(driver_id)
);

CREATE TABLE fact_daily_vehicle_summary (
    date_id             INTEGER NOT NULL,
    vehicle_id          TEXT NOT NULL,
    total_distance_km   REAL,
    running_hours       REAL,
    idle_hours          REAL,
    avg_speed           REAL,
    max_speed           REAL,
    trip_count          INTEGER,
    anomaly_count       INTEGER,
    PRIMARY KEY (date_id, vehicle_id),
    FOREIGN KEY (date_id) REFERENCES dim_date(date_id),
    FOREIGN KEY (vehicle_id) REFERENCES dim_vehicle(vehicle_id)
);

CREATE TABLE fact_anomaly_events (
    anomaly_id      TEXT PRIMARY KEY,
    vehicle_id      TEXT,
    driver_id       TEXT,
    trip_id         TEXT,
    date_id         INTEGER,
    anomaly_type    TEXT NOT NULL,
    severity        TEXT NOT NULL,
    start_time      TEXT,
    end_time        TEXT,
    duration_secs   REAL,
    latitude        REAL,
    longitude       REAL,
    FOREIGN KEY (vehicle_id) REFERENCES dim_vehicle(vehicle_id),
    FOREIGN KEY (driver_id) REFERENCES dim_driver(driver_id),
    FOREIGN KEY (date_id) REFERENCES dim_date(date_id)
);

CREATE INDEX idx_anomaly_vehicle ON fact_anomaly_events(vehicle_id);
CREATE INDEX idx_anomaly_type_severity ON fact_anomaly_events(anomaly_type, severity);
CREATE INDEX idx_daily_summary_vehicle ON fact_daily_vehicle_summary(vehicle_id);
CREATE INDEX idx_trip_summary_vehicle ON fact_trip_summary(vehicle_id);
