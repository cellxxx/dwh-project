
import os
import logging

from datetime import datetime, timezone, timedelta
from uuid import uuid4

import clickhouse_connect

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


logger = logging.getLogger(__name__)


MART_TABLES = {
    "minute": "cinema.views_by_minute_batch_versions",
    "country": "cinema.views_by_country_tier_batch_versions",
    "top5": "cinema.daily_top5_batch_versions",
    "words": "cinema.search_word_frequency_batch_versions",
}


PROJECT_START = datetime(
    2026, 1, 1, tzinfo=timezone.utc
)


def create_client():
    return clickhouse_connect.get_client(
        host=os.environ["CLICKHOUSE_HOST"],
        port=int(os.environ["CLICKHOUSE_PORT"]),
        username=os.environ["CLICKHOUSE_USER"],
        password=os.environ["CLICKHOUSE_PASSWORD"],
        database=os.environ["CLICKHOUSE_DB"],
    )


def validate_interval(
    interval_start: datetime,
    interval_end: datetime,
) -> None:

    if (
        interval_start.utcoffset() != timedelta(0)
        or interval_end.utcoffset() != timedelta(0)
    ):
        raise ValueError("Interval must be in UTC")

    if interval_end - interval_start != timedelta(days=1):
        raise ValueError("Interval must be exactly one day")

    if any([
        interval_start.hour,
        interval_start.minute,
        interval_start.second,
        interval_start.microsecond,
    ]):
        raise ValueError("Interval must start at midnight")

    if interval_start < PROJECT_START:
        raise ValueError("Interval is before project start")


def get_boundary(client) -> datetime:

    timestamp = client.query(
        "SELECT toUnixTimestamp(t) FROM cinema.batch_boundary"
    ).result_rows[0][0]

    return datetime.fromtimestamp(
        timestamp,
        tz=timezone.utc,
    )


def validate_mart_interval(
    name: str,
    df: DataFrame,
    interval_start: datetime,
    interval_end: datetime,
) -> None:

    if name == "minute":
        column = F.col("minute")

        valid = (
            (column >= F.lit(interval_start))
            & (column < F.lit(interval_end))
        )

    else:
        column = F.col("date")

        valid = (
            (column >= F.lit(interval_start.date()))
            & (column < F.lit(interval_end.date()))
        )

    invalid = df.filter(
        ~F.coalesce(valid, F.lit(False))
    )

    if invalid.limit(1).count() > 0:
        raise ValueError(
            f"Mart {name} contains rows outside interval"
        )


def insert_mart(
    client,
    table: str,
    df: DataFrame,
    metadata: dict,
) -> int:

    columns = df.columns + list(metadata.keys())

    # Convert Spark timestamps to UTC explicitly.
    # This avoids dependence on the Python timezone.
    if "minute" in df.columns:
        df = df.withColumn(
            "minute",
            F.col("minute").cast("long"),
        )

    rows = []

    for row in df.collect():
        values = list(row)

        if "minute" in df.columns:
            index = df.columns.index("minute")

            values[index] = datetime.fromtimestamp(
                values[index],
                tz=timezone.utc,
            )

        rows.append(
            values + list(metadata.values())
        )

    if rows:
        client.insert(
            table=table,
            data=rows,
            column_names=columns,
            settings={"async_insert": 0},
        )

    return len(rows)


def verify_insert(
    client,
    table: str,
    publication_id: str,
    expected_count: int,
) -> None:

    actual_count = client.query(
        f"""
        SELECT count()
        FROM {table}
        WHERE publication_id = %(publication_id)s
        """,
        parameters={
            "publication_id": publication_id,
        },
    ).result_rows[0][0]

    if actual_count != expected_count:
        raise ValueError(
            f"Row count mismatch in {table}: "
            f"expected={expected_count}, "
            f"actual={actual_count}"
        )


def publish_marts(
    marts: dict[str, DataFrame],
    run_id: str,
    snapshot_id: str,
    interval_start: datetime,
    interval_end: datetime,
) -> str:

    if set(marts) != set(MART_TABLES):
        raise ValueError(
            f"Expected marts: {list(MART_TABLES)}. "
            f"Received: {list(marts)}"
        )

    if not run_id or not snapshot_id:
        raise ValueError(
            "run_id and snapshot_id are required"
        )

    validate_interval(
        interval_start,
        interval_end,
    )

    client = create_client()

    try:
        current_t = get_boundary(client)

        if interval_start > current_t:
            raise ValueError(
                f"Publication would create a gap: "
                f"start={interval_start}, T={current_t}"
            )

        for name, df in marts.items():
            validate_mart_interval(
                name,
                df,
                interval_start,
                interval_end,
            )

        publication_id = uuid4().hex

        processed_at = datetime.now(timezone.utc)

        metadata = {
            "run_id": run_id,
            "publication_id": publication_id,
            "snapshot_id": snapshot_id,
            "interval_start": interval_start,
            "interval_end": interval_end,
            "processed_at": processed_at,
        }

        for name, table in MART_TABLES.items():

            df = marts[name]

            expected_count = insert_mart(
                client,
                table,
                df,
                metadata,
            )

            verify_insert(
                client,
                table,
                publication_id,
                expected_count,
            )

            logger.info(
                "Inserted %d rows into %s",
                expected_count,
                table,
            )

        publication_seq = client.query(
            """
            SELECT coalesce(
                maxOrNull(publication_seq), 0
            ) + 1
            FROM cinema.batch_publications
            """
        ).result_rows[0][0]

        publication_record = {
            "publication_seq": publication_seq,
            **metadata,
        }

        client.insert(
            table="cinema.batch_publications",
            data=[
                list(publication_record.values())
            ],
            column_names=list(
                publication_record.keys()
            ),
            settings={"async_insert": 0},
        )

        logger.info(
            "Publication completed: %s",
            publication_id,
        )

        logger.info(
            "Batch boundary: %s -> %s",
            current_t,
            get_boundary(client),
        )

        return publication_id

    finally:
        client.close()
