import datetime as dt
import json
import os

import pandas as pd
from pyspark.sql import functions as F

from src.anomaly_detection import build_fact_anomaly_events
from src.data_quality import clean_telemetry
from src.extract import load_customers, load_drivers, load_telemetry, load_trips, load_vehicles
from src.load_sqlite import init_db, write_pandas_df, write_spark_df
from src.spark_session import get_spark
from src.transform_dims import build_dim_customer, build_dim_date, build_dim_driver, build_dim_time, build_dim_vehicle
from src.transform_facts import build_fact_daily_vehicle_summary, build_fact_trip_summary, enrich_with_movement

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DB_PATH = os.path.join(ROOT_DIR, "output", "fleet.db")
LOG_DIR = os.path.join(ROOT_DIR, "logs")


def run():
    run_id = dt.datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")
    spark = get_spark()

    vehicles_raw = load_vehicles(spark)
    drivers_raw = load_drivers(spark)
    customers_raw = load_customers(spark)
    trips_raw = load_trips(spark)
    telemetry_raw = load_telemetry(spark)

    dim_customer = build_dim_customer(customers_raw)
    dim_vehicle = build_dim_vehicle(vehicles_raw, spark)
    dim_driver = build_dim_driver(drivers_raw)
    dim_date = build_dim_date(spark)
    dim_time = build_dim_time(spark)

    clean, rejected, dq_summary = clean_telemetry(telemetry_raw, vehicles_raw, run_id)
    clean.cache()

    enriched = enrich_with_movement(clean)
    enriched.cache()

    fact_trip_summary = build_fact_trip_summary(enriched, trips_raw)
    fact_daily_vehicle_summary = build_fact_daily_vehicle_summary(enriched)

    fact_anomaly_events = build_fact_anomaly_events(enriched, dim_vehicle)
    fact_anomaly_events.cache()

    anomaly_counts = fact_anomaly_events.groupBy("vehicle_id", "date_id").agg(
        F.count("*").alias("anomaly_count")
    )
    fact_daily_vehicle_summary = (
        fact_daily_vehicle_summary.join(anomaly_counts, on=["vehicle_id", "date_id"], how="left")
        .withColumn("anomaly_count", F.coalesce(F.col("anomaly_count"), F.lit(0)))
        .select(
            "date_id", "vehicle_id", "total_distance_km", "running_hours", "idle_hours",
            "avg_speed", "max_speed", "trip_count", "anomaly_count",
        )
    )

    conn = init_db(DB_PATH)

    write_spark_df(conn, dim_customer, "dim_customer")
    write_spark_df(conn, dim_vehicle, "dim_vehicle")
    write_spark_df(conn, dim_driver, "dim_driver")
    write_spark_df(conn, dim_date, "dim_date")
    write_spark_df(conn, dim_time, "dim_time")

    write_spark_df(conn, fact_trip_summary, "fact_trip_summary")
    write_spark_df(conn, fact_daily_vehicle_summary, "fact_daily_vehicle_summary")
    write_spark_df(conn, fact_anomaly_events, "fact_anomaly_events")

    write_spark_df(conn, rejected, "rejected_telemetry")
    dq_df = pd.DataFrame(dq_summary)
    write_pandas_df(conn, dq_df, "dq_rejections")

    conn.commit()
    conn.close()

    os.makedirs(LOG_DIR, exist_ok=True)
    log_path = os.path.join(LOG_DIR, f"dq_summary_{run_id}.json")
    with open(log_path, "w", encoding="utf-8") as f:
        json.dump(dq_summary, f, indent=2)

    print(dq_df.to_string(index=False))
    print(f"DB written to {DB_PATH}")
    print(f"DQ log written to {log_path}")

    spark.stop()


if __name__ == "__main__":
    run()
