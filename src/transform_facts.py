from pyspark.sql import Window
from pyspark.sql import functions as F

EARTH_RADIUS_KM = 6371.0
GPS_JUMP_SPEED_KMPH = 200


def enrich_with_movement(telemetry):
    w = Window.partitionBy("vehicle_id").orderBy("event_timestamp")
    df = (
        telemetry.withColumn("prev_ts", F.lag("event_timestamp").over(w))
        .withColumn("prev_lat", F.lag("latitude").over(w))
        .withColumn("prev_lon", F.lag("longitude").over(w))
        .withColumn("prev_trip_id", F.lag("trip_id").over(w))
    )

    df = df.withColumn(
        "segment_seconds",
        F.when(
            F.col("prev_ts").isNotNull(),
            F.col("event_timestamp").cast("double") - F.col("prev_ts").cast("double"),
        ),
    )

    lat1, lat2 = F.radians(F.col("prev_lat")), F.radians(F.col("latitude"))
    dlat = lat2 - lat1
    dlon = F.radians(F.col("longitude") - F.col("prev_lon"))
    a = F.sin(dlat / 2) ** 2 + F.cos(lat1) * F.cos(lat2) * F.sin(dlon / 2) ** 2
    c = 2 * F.atan2(F.sqrt(a), F.sqrt(1 - a))
    df = df.withColumn(
        "segment_distance_km",
        F.when(F.col("prev_ts").isNotNull(), EARTH_RADIUS_KM * c),
    )

    df = df.withColumn(
        "segment_speed_kmph",
        F.when(F.col("segment_seconds") > 0, F.col("segment_distance_km") / (F.col("segment_seconds") / 3600.0)),
    )

    df = df.withColumn("is_gps_jump", F.col("segment_speed_kmph") > GPS_JUMP_SPEED_KMPH)
    df = df.withColumn(
        "effective_distance_km",
        F.when(F.col("is_gps_jump"), F.lit(None)).otherwise(F.col("segment_distance_km")),
    )

    df = df.withColumn("is_idle", (F.col("speed_kmph") == 0) & (F.col("ignition_status") == "ON"))
    prev_is_idle = F.lag("is_idle").over(w)
    df = df.withColumn("idle_episode_start", F.col("is_idle") & (~F.coalesce(prev_is_idle, F.lit(False))))

    df = df.withColumn("event_date_id", F.expr("CAST(date_format(event_timestamp, 'yyyyMMdd') AS INT)"))
    return df


def build_fact_trip_summary(enriched, trips):
    on_trip = enriched.filter(F.col("trip_id").isNotNull())

    same_trip_segment = F.col("prev_trip_id") == F.col("trip_id")
    trip_distance = F.when(same_trip_segment, F.col("effective_distance_km"))
    trip_idle_seconds = F.when(same_trip_segment & F.col("is_idle"), F.col("segment_seconds"))

    agg = on_trip.groupBy("trip_id").agg(
        F.min("event_timestamp").alias("actual_start"),
        F.max("event_timestamp").alias("actual_end"),
        F.sum(trip_distance).alias("actual_distance_km"),
        F.avg("speed_kmph").alias("avg_speed"),
        (F.sum(trip_idle_seconds) / 60.0).alias("idle_time_mins"),
        F.sum(F.col("idle_episode_start").cast("int")).alias("stoppage_count"),
    )

    trips_typed = trips.select(
        "trip_id", "vehicle_id", "driver_id",
        F.col("planned_start").cast("string").alias("planned_start"),
        F.col("planned_end").cast("string").alias("planned_end"),
        "origin_city", "destination_city", "status",
    )

    return trips_typed.join(agg, on="trip_id", how="left").select(
        "trip_id", "vehicle_id", "driver_id", "planned_start", "planned_end",
        "origin_city", "destination_city", "status",
        F.col("actual_start").cast("string").alias("actual_start"),
        F.col("actual_end").cast("string").alias("actual_end"),
        "actual_distance_km", "avg_speed", "idle_time_mins", "stoppage_count",
    )


def build_fact_daily_vehicle_summary(enriched):
    moving = F.when(F.col("speed_kmph") > 0, F.col("segment_seconds"))
    idle = F.when(F.col("is_idle"), F.col("segment_seconds"))
    moving_speed = F.when(F.col("speed_kmph") > 0, F.col("speed_kmph"))

    return enriched.groupBy("event_date_id", "vehicle_id").agg(
        F.sum("effective_distance_km").alias("total_distance_km"),
        (F.sum(moving) / 3600.0).alias("running_hours"),
        (F.sum(idle) / 3600.0).alias("idle_hours"),
        F.avg(moving_speed).alias("avg_speed"),
        F.max("speed_kmph").alias("max_speed"),
        F.countDistinct("trip_id").alias("trip_count"),
    ).withColumnRenamed("event_date_id", "date_id")
