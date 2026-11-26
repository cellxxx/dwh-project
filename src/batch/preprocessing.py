from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def deduplicate(df: DataFrame, id_column: str) -> DataFrame:
    window = Window.partitionBy(id_column).orderBy(
        F.col("available_at").desc(),
        F.col("kafka_partition").desc(),
        F.col("kafka_offset").desc(),
    )
    return (
        df
        .withColumn("rn", F.row_number().over(window))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )


def prepare_events(events: DataFrame) -> DataFrame:
    base_required = (
        F.col("event_id").isNotNull()
        & (F.trim(F.col("event_id")) != "")
        & F.col("event_time").isNotNull()
        & F.col("user_id").isNotNull()
        & F.col("available_at").isNotNull()
    )

    view_valid = (
        (F.col("event_type") == "view")
        & F.col("content_id").isNotNull()
        & (F.col("content_id") >= 0)
        & F.col("watch_time_seconds").isNotNull()
        & (F.col("watch_time_seconds") >= 0)
        & F.col("query").isNull()
    )

    search_valid = (
        (F.col("event_type") == "search")
        & F.col("query").isNotNull()
        & F.col("content_id").isNull()
        & F.col("watch_time_seconds").isNull()
    )

    valid = (
        base_required
        & F.col("event_type").isin("view", "search")
        & (view_valid | search_valid)
    )

    invalid = events.filter(~F.coalesce(valid, F.lit(False)))
    invalid_count = invalid.count()
    if invalid_count > 0:
        sample = invalid.limit(5).toJSON().collect()
        raise ValueError(
            f"Invalid events: {invalid_count} rows. Sample: {sample}"
        )

    return deduplicate(events, "event_id")


def prepare_profile_changes(
    profiles: DataFrame,
) -> DataFrame:
    valid = (
        F.col("change_id").isNotNull()
        & (F.trim(F.col("change_id")) != "")
        & F.col("user_id").isNotNull()
        & F.col("effective_at").isNotNull()
        & F.col("available_at").isNotNull()
        & F.col("country").isin("RU", "KZ", "BY", "AM")
        & F.col("subscription_tier").isin("basic", "standard", "premium")
    )

    invalid = profiles.filter(~F.coalesce(valid, F.lit(False)))
    invalid_count = invalid.count()
    if invalid_count > 0:
        sample = invalid.limit(5).toJSON().collect()
        raise ValueError(
            f"Invalid profile changes: {invalid_count} rows. Sample: {sample}"
        )

    return deduplicate(profiles, "change_id")


def prepare_catalogue(
    catalogue: DataFrame,
) -> DataFrame:
    required = (
        F.col("content_id").isNotNull()
        & F.col("category").isNotNull()
        & (F.trim(F.col("category")) != "")
        & F.col("duration_seconds").isNotNull()
        & (F.col("duration_seconds") > 0)
    )

    invalid = catalogue.filter(~F.coalesce(required, F.lit(False)))
    invalid_count = invalid.count()
    if invalid_count > 0:
        sample = invalid.limit(5).toJSON().collect()
        raise ValueError(
            f"Invalid catalogue rows: {invalid_count}. Sample: {sample}"
        )

    dup_count = (
        catalogue
        .groupBy("content_id")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )
    if dup_count > 0:
        raise ValueError(
            f"Catalogue contains duplicate content_id: {dup_count} ids"
        )

    return catalogue
