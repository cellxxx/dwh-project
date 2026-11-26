CREATE MATERIALIZED VIEW IF NOT EXISTS cinema.mv_events
TO cinema.events_speed
AS
SELECT
    event_id,
    parseDateTimeBestEffort(event_time, 'UTC') AS event_time,
    user_id,
    event_type,
    content_id,
    watch_time_seconds,
    query,
    parseDateTimeBestEffort(available_at, 'UTC') AS available_at,
    now() AS ingested_at
FROM cinema.kafka_events;
