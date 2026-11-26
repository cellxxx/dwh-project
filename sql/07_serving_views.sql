CREATE VIEW IF NOT EXISTS cinema.views_by_minute_batch AS
SELECT *
FROM cinema.views_by_minute_batch_versions
WHERE (interval_start, publication_id) IN
(
    SELECT interval_start, publication_id
    FROM cinema.active_batch_publications
);


CREATE VIEW IF NOT EXISTS cinema.views_by_country_tier_batch AS
SELECT *
FROM cinema.views_by_country_tier_batch_versions
WHERE (interval_start, publication_id) IN
(
    SELECT interval_start, publication_id
    FROM cinema.active_batch_publications
);


CREATE VIEW IF NOT EXISTS cinema.daily_top5_batch AS
SELECT *
FROM cinema.daily_top5_batch_versions
WHERE (interval_start, publication_id) IN
(
    SELECT interval_start, publication_id
    FROM cinema.active_batch_publications
);


CREATE VIEW IF NOT EXISTS cinema.search_word_frequency_batch AS
SELECT *
FROM cinema.search_word_frequency_batch_versions
WHERE (interval_start, publication_id) IN
(
    SELECT interval_start, publication_id
    FROM cinema.active_batch_publications
);


CREATE VIEW IF NOT EXISTS cinema.views_by_minute_serving AS
SELECT
    minute,
    content_id,
    views_count,
    watch_time_seconds
FROM cinema.views_by_minute_batch
WHERE minute < (
    SELECT t
    FROM cinema.batch_boundary
)

UNION ALL

SELECT
    minute,
    content_id,
    views_count,
    watch_time_seconds
FROM cinema.views_by_minute_speed
WHERE minute >= (
    SELECT t
    FROM cinema.batch_boundary
);
