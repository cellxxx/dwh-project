from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def enrich_views(events: DataFrame, catalogue: DataFrame, scd2: DataFrame) -> DataFrame:
    views = events.filter(F.col("event_type") == "view")

    with_catalogue = views.alias("v").join(
        catalogue.alias("c"),
        F.col("v.content_id") == F.col("c.content_id"),
        "left",
    )

    catalogue_check = (
        with_catalogue
        .groupBy("v.event_id")
        .agg(F.count("c.content_id").alias("matches"))
        .filter(F.col("matches") != 1)
    )
    catalogue_bad = catalogue_check.count()
    if catalogue_bad > 0:
        sample = catalogue_check.limit(5).toJSON().collect()
        raise ValueError(
            f"Catalogue join cardinality violation for {catalogue_bad} events. "
            f"Sample: {sample}"
        )

    views_with_catalogue = with_catalogue.select(
        F.col("v.event_id"),
        F.col("v.event_time"),
        F.col("v.user_id"),
        F.col("v.content_id"),
        F.col("v.watch_time_seconds"),
        F.col("c.category"),
        F.col("c.duration_seconds"),
    )

    with_profile = views_with_catalogue.alias("v").join(
        scd2.alias("p"),
        (F.col("v.user_id") == F.col("p.user_id"))
        & (F.col("v.event_time") >= F.col("p.valid_from"))
        & (
            (F.col("v.event_time") < F.col("p.valid_to"))
            | F.col("p.valid_to").isNull()
        ),
        "left",
    )

    profile_check = (
        with_profile
        .groupBy("v.event_id")
        .agg(F.count("p.valid_from").alias("matches"))
        .filter(F.col("matches") != 1)
    )
    profile_bad = profile_check.count()
    if profile_bad > 0:
        sample = profile_check.limit(5).toJSON().collect()
        raise ValueError(
            f"Profile join cardinality violation for {profile_bad} events. "
            f"Sample: {sample}"
        )

    return with_profile.select(
        F.col("v.event_id"),
        F.col("v.event_time"),
        F.col("v.user_id"),
        F.col("v.content_id"),
        F.col("v.watch_time_seconds"),
        F.col("category"),
        F.col("duration_seconds"),
        F.col("p.country"),
        F.col("p.subscription_tier"),
        F.col("p.valid_from"),
        F.col("p.valid_to"),
    )
