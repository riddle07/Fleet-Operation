# Data Model

Star schema: `dim_customer`, `dim_vehicle`, `dim_driver`, `dim_date`, `dim_time`
feeding `fact_trip_summary`, `fact_daily_vehicle_summary`, `fact_anomaly_events`.

- Movement deltas (distance, elapsed time, derived speed) are computed once
  per telemetry point relative to the previous point for the same vehicle,
  and reused for distance/idle aggregation and anomaly detection.
- Trip distance only counts segments fully inside the same trip.
- Idling and overspeeding anomalies are grouped into episodes; GPS jumps are
  point-level events.
- GPS jump segments are excluded from distance totals.
- Duplicate event_ids are deduped by earliest timestamp. NULL trip_id is a
  valid state, not a rejection.
- anomaly_count in fact_daily_vehicle_summary is backfilled from
  fact_anomaly_events.
