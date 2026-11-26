CREATE VIEW IF NOT EXISTS cinema.views_by_minute_speed AS
SELECT
    toStartOfMinute(e.event_time) AS minute,
    assumeNotNull(e.content_id) AS content_id,
    count() AS views_count,
    sum(assumeNotNull(e.watch_time_seconds)) AS watch_time_seconds
FROM cinema.events_speed AS e FINAL
WHERE
    e.event_type = 'view'
    AND isNotNull(e.content_id)
    AND isNotNull(e.watch_time_seconds)
GROUP BY minute, content_id;
