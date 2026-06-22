from pyspark.sql import Window
from pyspark.sql import functions as F

IDLE_THRESHOLD_SECS = 15 * 60
IDLE_LOW_MAX_SECS = 30 * 60
IDLE_MEDIUM_MAX_SECS = 60 * 60
OVERSPEED_HIGH_RATIO = 1.20


def _assign_episode_ids(df, start_flag_col):
    w_running = Window.partitionBy("vehicle_id").orderBy("event_timestamp").rowsBetween(
        Window.unboundedPreceding, 0
    )
    return df.withColumn("_episode_id", F.sum(F.col(start_flag_col).cast("int")).over(w_running))


def detect_overspeeding(enriched, dim_vehicle):
    joined = enriched.join(
        dim_vehicle.select("vehicle_id", "speed_limit_kmph"), on="vehicle_id", how="inner"
    )
    flagged = joined.withColumn("is_over", F.col("speed_kmph") > F.col("speed_limit_kmph"))

    w = Window.partitionBy("vehicle_id").orderBy("event_timestamp")
    prev_over = F.lag("is_over").over(w)
    flagged = flagged.withColumn("_ep_start", F.col("is_over") & (~F.coalesce(prev_over, F.lit(False))))
    flagged = _assign_episode_ids(flagged, "_ep_start")

    episodes = flagged.filter(F.col("is_over")).groupBy("vehicle_id", "_episode_id").agg(
        F.first("driver_id").alias("driver_id"),
        F.first("trip_id").alias("trip_id"),
        F.first("event_date_id").alias("date_id"),
        F.min("event_timestamp").alias("start_time"),
        F.max("event_timestamp").alias("end_time"),
        F.max("speed_kmph").alias("max_speed"),
        F.first("speed_limit_kmph").alias("speed_limit_kmph"),
        F.first("latitude").alias("latitude"),
        F.first("longitude").alias("longitude"),
    )

    return episodes.select(
        F.concat(F.lit("OVS_"), F.col("vehicle_id"), F.lit("_"), F.col("_episode_id").cast("string")).alias("anomaly_id"),
        "vehicle_id", "driver_id", "trip_id", "date_id",
        F.lit("OVERSPEEDING").alias("anomaly_type"),
        F.when(F.col("max_speed") > F.col("speed_limit_kmph") * OVERSPEED_HIGH_RATIO, F.lit("HIGH"))
        .otherwise(F.lit("MEDIUM")).alias("severity"),
        F.col("start_time").cast("string").alias("start_time"),
        F.col("end_time").cast("string").alias("end_time"),
        (F.col("end_time").cast("double") - F.col("start_time").cast("double")).alias("duration_secs"),
        "latitude", "longitude",
    )


def detect_excessive_idling(enriched):
    flagged = _assign_episode_ids(enriched, "idle_episode_start")

    episodes = flagged.filter(F.col("is_idle")).groupBy("vehicle_id", "_episode_id").agg(
        F.first("driver_id").alias("driver_id"),
        F.first("trip_id").alias("trip_id"),
        F.first("event_date_id").alias("date_id"),
        F.min("event_timestamp").alias("start_time"),
        F.max("event_timestamp").alias("end_time"),
        F.first("latitude").alias("latitude"),
        F.first("longitude").alias("longitude"),
    ).withColumn(
        "duration_secs",
        F.col("end_time").cast("double") - F.col("start_time").cast("double"),
    ).filter(F.col("duration_secs") > IDLE_THRESHOLD_SECS)

    severity = (
        F.when(F.col("duration_secs") < IDLE_LOW_MAX_SECS, F.lit("LOW"))
        .when(F.col("duration_secs") < IDLE_MEDIUM_MAX_SECS, F.lit("MEDIUM"))
        .otherwise(F.lit("HIGH"))
    )

    return episodes.select(
        F.concat(F.lit("IDL_"), F.col("vehicle_id"), F.lit("_"), F.col("_episode_id").cast("string")).alias("anomaly_id"),
        "vehicle_id", "driver_id", "trip_id", "date_id",
        F.lit("EXCESSIVE_IDLING").alias("anomaly_type"),
        severity.alias("severity"),
        F.col("start_time").cast("string").alias("start_time"),
        F.col("end_time").cast("string").alias("end_time"),
        "duration_secs", "latitude", "longitude",
    )


def detect_gps_jumps(enriched):
    flagged = enriched.filter(F.col("is_gps_jump"))

    return flagged.select(
        F.concat(F.lit("GPS_"), F.col("event_id")).alias("anomaly_id"),
        "vehicle_id", "driver_id", "trip_id",
        F.col("event_date_id").alias("date_id"),
        F.lit("GPS_JUMP").alias("anomaly_type"),
        F.lit("HIGH").alias("severity"),
        F.col("prev_ts").cast("string").alias("start_time"),
        F.col("event_timestamp").cast("string").alias("end_time"),
        F.col("segment_seconds").cast("double").alias("duration_secs"),
        "latitude", "longitude",
    )


def build_fact_anomaly_events(enriched, dim_vehicle):
    overspeeding = detect_overspeeding(enriched, dim_vehicle)
    idling = detect_excessive_idling(enriched)
    gps_jumps = detect_gps_jumps(enriched)
    return overspeeding.unionByName(idling).unionByName(gps_jumps)
