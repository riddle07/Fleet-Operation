import os

from pyspark.sql import functions as F

DATA_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "raw")


def load_vehicles(spark):
    return spark.read.csv(os.path.join(DATA_DIR, "vehicles.csv"), header=True, inferSchema=True)


def load_drivers(spark):
    return spark.read.csv(os.path.join(DATA_DIR, "drivers.csv"), header=True, inferSchema=True)


def load_customers(spark):
    return spark.read.csv(os.path.join(DATA_DIR, "customers.csv"), header=True, inferSchema=True)


def load_trips(spark):
    return spark.read.csv(os.path.join(DATA_DIR, "trips.csv"), header=True, inferSchema=True)


def load_telemetry(spark):
    df = spark.read.parquet(os.path.join(DATA_DIR, "telemetry_events.parquet"))
    return df.withColumn(
        "event_timestamp", F.expr("timestamp_micros(CAST(event_timestamp / 1000 AS BIGINT))")
    )
