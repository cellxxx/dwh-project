from datetime import datetime

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def filter_interval(events: DataFrame, interval_start: datetime, interval_end: datetime) -> DataFrame:
    events = events.filter(
        (F.col("event_time") < interval_end) & (F.col("event_time") >= interval_start)
    )

    return events


def views_by_minute(views: DataFrame) -> DataFrame:
        return (
            views
            .groupBy(
                F.date_trunc("minute", F.col("event_time")).alias("minute"),
                F.col("content_id"),
            )
            .agg(
                F.count("*").alias("views_count"),
                F.sum("watch_time_seconds").alias("watch_time_seconds"),
            )
        )


def views_by_country_tier(views: DataFrame) -> DataFrame:
        return (
            views
            .groupBy(
                F.to_date("event_time").cast("date").alias("date"),
                F.col("country"),
                F.col("subscription_tier"),
            )
            .agg(
                F.count("*").alias("views_count"),
                F.sum("watch_time_seconds").alias("watch_time_seconds"),
            )
        )


def daily_top5(views: DataFrame) -> DataFrame:
    daily_counts = (
        views
        .groupBy(
            F.col("event_time").cast("date").alias("date"),
            F.col("content_id"),
        )
        .agg(F.count("*").alias("views_count"))
    )

    rank_window = Window.partitionBy("date").orderBy(
        F.col("views_count").desc(),
        F.col("content_id").asc(),
    )

    return (
        daily_counts
        .withColumn("rank", F.row_number().over(rank_window))
        .filter(F.col("rank") <= 5)
    )


def search_word_frequency(events: DataFrame) -> DataFrame:
    return (
        events
        .filter(F.col("event_type") == "search")
        .select(
            F.col("event_time").cast("date").alias("date"),
            F.split(
                F.lower(F.col("query")), 
                r"(?U)\s+"
            ).alias("words")
        )
        .select(
            F.col("date"),
            F.explode(F.col("words")).alias("word")
        )
        .filter((F.length(F.col("word")) > 4) & (F.col("word") != ""))
        .groupBy("date", "word")
        .agg(F.count("*").alias("word_count"))
    )
