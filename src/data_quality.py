from pyspark.sql import Window
from pyspark.sql import functions as F

LAT_MIN, LAT_MAX = 6.0, 36.0
LON_MIN, LON_MAX = 68.0, 97.0


def clean_telemetry(telemetry, vehicles, run_id):
    summary = []
    raw_total = telemetry.count()

    w = Window.partitionBy("event_id").orderBy(F.col("event_timestamp").asc())
    ranked = telemetry.withColumn("_rn", F.row_number().over(w))
    dup_count = ranked.filter(F.col("_rn") > 1).count()
    summary.append(_stat("duplicate_event_id", dup_count, raw_total, "duplicate event_id"))
    deduped = ranked.filter(F.col("_rn") == 1).drop("_rn")
    base_total = deduped.count()

    null_trip_count = deduped.filter(F.col("trip_id").isNull()).count()
    summary.append(_stat("null_trip_id", null_trip_count, base_total, "trip_id is NULL"))
    deduped = deduped.withColumn("is_trip_active", F.col("trip_id").isNotNull())

    invalid_gps = (
        ((F.col("latitude") == 0) & (F.col("longitude") == 0))
        | (F.col("latitude") < LAT_MIN) | (F.col("latitude") > LAT_MAX)
        | (F.col("longitude") < LON_MIN) | (F.col("longitude") > LON_MAX)
    )
    invalid_gps_count = deduped.filter(invalid_gps).count()
    summary.append(_stat("invalid_gps", invalid_gps_count, base_total, "lat/lon out of bounds"))

    negative_speed = F.col("speed_kmph") < 0
    negative_speed_count = deduped.filter(negative_speed).count()
    summary.append(_stat("negative_speed", negative_speed_count, base_total, "speed_kmph < 0"))

    vehicle_ids = vehicles.select("vehicle_id").distinct()
    deduped = deduped.join(
        vehicle_ids.withColumn("_known_vehicle", F.lit(True)), on="vehicle_id", how="left"
    )
    orphan = F.col("_known_vehicle").isNull()
    orphan_count = deduped.filter(orphan).count()
    summary.append(_stat("orphan_vehicle_id", orphan_count, base_total, "vehicle_id not in vehicles.csv"))

    reject_reason = (
        F.when(invalid_gps, F.lit("invalid_gps"))
        .when(negative_speed, F.lit("negative_speed"))
        .when(orphan, F.lit("orphan_vehicle_id"))
        .otherwise(F.lit(None))
    )
    deduped = deduped.withColumn("_reject_reason", reject_reason)

    rejected = deduped.filter(F.col("_reject_reason").isNotNull()).select(
        "event_id", "vehicle_id", "driver_id", "trip_id", "event_timestamp",
        "latitude", "longitude", "speed_kmph",
        F.col("_reject_reason").alias("rejection_reason"),
    )

    clean = deduped.filter(F.col("_reject_reason").isNull()).drop("_known_vehicle", "_reject_reason")

    clean_total = clean.count()
    rejected_total = rejected.count()
    summary.append(_stat("total_rejected_any_check", rejected_total, base_total, "failed any check"))
    summary.append(_stat("clean_records", clean_total, raw_total, "passed all checks"))

    for row in summary:
        row["run_id"] = run_id

    return clean, rejected, summary


def _stat(check_name, rejected_count, total_count, sample_reason):
    pct = round(100.0 * rejected_count / total_count, 4) if total_count else 0.0
    return {
        "check_name": check_name,
        "rejected_count": rejected_count,
        "total_count": total_count,
        "rejection_pct": pct,
        "sample_reason": sample_reason,
    }
