CREATE TABLE IF NOT EXISTS cinema.events_speed
(
    event_id String,
    event_time DateTime('UTC'),
    user_id UInt64,
    event_type String,
    content_id Nullable(UInt64),
    watch_time_seconds Nullable(UInt64),
    query Nullable(String),
    available_at DateTime('UTC'),
    ingested_at DateTime('UTC') DEFAULT now()
)
ENGINE = ReplacingMergeTree(available_at)
PARTITION BY toYYYYMM(event_time)
ORDER BY (event_time, event_id);
