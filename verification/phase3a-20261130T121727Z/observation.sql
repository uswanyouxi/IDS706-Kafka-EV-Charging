SELECT clock_timestamp() AT TIME ZONE 'UTC' AS observed_at_utc,
       (SELECT count(*) FROM ev_events) AS raw_event_count,
       (SELECT max(event_time) AT TIME ZONE 'UTC' FROM ev_events) AS newest_raw_event_utc,
       (SELECT max(minute_start) AT TIME ZONE 'UTC' FROM station_minute_metrics) AS newest_aggregation_minute_utc,
       (SELECT max(updated_at) AT TIME ZONE 'UTC' FROM station_minute_metrics) AS newest_aggregation_update_utc;