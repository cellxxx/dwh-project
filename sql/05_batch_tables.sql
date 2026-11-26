CREATE TABLE IF NOT EXISTS cinema.views_by_minute_batch_versions
(
    minute DateTime('UTC'),
    content_id UInt64,
    views_count UInt64,
    watch_time_seconds UInt64,
    run_id String,
    publication_id String,
    snapshot_id String,
    interval_start DateTime('UTC'),
    interval_end DateTime('UTC'),
    processed_at DateTime64(6, 'UTC')
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(minute)
ORDER BY (minute, content_id, publication_id);


CREATE TABLE IF NOT EXISTS cinema.views_by_country_tier_batch_versions
(
    date Date,
    country String,
    subscription_tier String,
    views_count UInt64,
    watch_time_seconds UInt64,
    run_id String,
    publication_id String,
    snapshot_id String,
    interval_start DateTime('UTC'),
    interval_end DateTime('UTC'),
    processed_at DateTime64(6, 'UTC')
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(date)
ORDER BY (date, country, subscription_tier, publication_id);


CREATE TABLE IF NOT EXISTS cinema.daily_top5_batch_versions
(
    date Date,
    content_id UInt64,
    views_count UInt64,
    rank UInt32,
    run_id String,
    publication_id String,
    snapshot_id String,
    interval_start DateTime('UTC'),
    interval_end DateTime('UTC'),
    processed_at DateTime64(6, 'UTC')
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(date)
ORDER BY (date, content_id, publication_id);


CREATE TABLE IF NOT EXISTS cinema.search_word_frequency_batch_versions
(
    date Date,
    word String,
    word_count UInt64,
    run_id String,
    publication_id String,
    snapshot_id String,
    interval_start DateTime('UTC'),
    interval_end DateTime('UTC'),
    processed_at DateTime64(6, 'UTC')
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(date)
ORDER BY (date, word, publication_id);
