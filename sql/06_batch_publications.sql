CREATE TABLE IF NOT EXISTS cinema.batch_publications
(
    publication_seq UInt64,
    publication_id String,
    run_id String,
    snapshot_id String,
    interval_start DateTime('UTC'),
    interval_end DateTime('UTC'),
    processed_at DateTime64(6, 'UTC')
)
ENGINE = MergeTree
ORDER BY (interval_start, publication_seq);


CREATE VIEW IF NOT EXISTS cinema.active_batch_publications AS
SELECT
    interval_start,
    argMax(
        publication_id,
        publication_seq
    ) AS publication_id
FROM cinema.batch_publications
GROUP BY interval_start;


CREATE VIEW IF NOT EXISTS cinema.batch_boundary AS
SELECT
    coalesce(
        maxOrNull(interval_end),
        toDateTime('2026-01-01 00:00:00', 'UTC')
    ) AS t
FROM cinema.batch_publications;