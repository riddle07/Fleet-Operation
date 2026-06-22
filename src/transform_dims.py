import datetime as dt

from pyspark.sql import functions as F

SPEED_LIMITS = {"BIKE": 60, "3W": 50, "LCV": 80, "HCV": 70}
DATE_RANGE_START = dt.date(2025, 1, 20)
DATE_RANGE_END = dt.date(2025, 1, 26)


def build_dim_customer(customers):
    return customers.select("customer_id", "customer_name", "city", "industry")


def build_dim_vehicle(vehicles, spark):
    limits = spark.createDataFrame(
        [(k, v) for k, v in SPEED_LIMITS.items()], schema=["vehicle_type", "speed_limit_kmph"]
    )
    return (
        vehicles.select(
            "vehicle_id", "vehicle_number", "vehicle_type", "customer_id",
            F.col("registration_date").cast("string").alias("registration_date"),
        )
        .join(limits, on="vehicle_type", how="left")
        .select("vehicle_id", "vehicle_number", "vehicle_type", "customer_id",
                "registration_date", "speed_limit_kmph")
    )


def build_dim_driver(drivers):
    return drivers.select(
        "driver_id", "driver_name", "phone", "license_number", "vehicle_id",
        F.col("joining_date").cast("string").alias("joining_date"),
    )


def build_dim_date(spark):
    rows = []
    d = DATE_RANGE_START
    while d <= DATE_RANGE_END:
        date_id = int(d.strftime("%Y%m%d"))
        rows.append((
            date_id, d.isoformat(), d.day, d.month, d.year,
            d.strftime("%a"), 1 if d.weekday() >= 5 else 0,
        ))
        d += dt.timedelta(days=1)
    return spark.createDataFrame(
        rows, schema=["date_id", "full_date", "day", "month", "year", "day_of_week", "is_weekend"]
    )


def build_dim_time(spark):
    rows = [(h * 100 + m, h, m, h) for h in range(24) for m in range(60)]
    return spark.createDataFrame(rows, schema=["time_id", "hour", "minute", "hour_of_day"])
