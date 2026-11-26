from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    TimestampType,
)


EVENTS_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_time", TimestampType(), False),
    StructField("user_id", LongType(), False),
    StructField("event_type", StringType(), False),
    StructField("content_id", LongType(), True),
    StructField("watch_time_seconds", LongType(), True),
    StructField("query", StringType(), True),
    StructField("available_at", TimestampType(), False),
    StructField("kafka_topic", StringType(), False),
    StructField("kafka_partition", LongType(), False),
    StructField("kafka_offset", LongType(), False),
    StructField("ingested_at", StringType(), False),
])


PROFILES_SCHEMA = StructType([
    StructField("change_id", StringType(), False),
    StructField("user_id", LongType(), False),
    StructField("effective_at", TimestampType(), False),
    StructField("country", StringType(), True),
    StructField("subscription_tier", StringType(), True),
    StructField("available_at", TimestampType(), False),
    StructField("kafka_topic", StringType(), False),
    StructField("kafka_partition", LongType(), False),
    StructField("kafka_offset", LongType(), False),
    StructField("ingested_at", StringType(), False),
])


CATALOGUE_SCHEMA = StructType([
    StructField("content_id", LongType(), False),
    StructField("category", StringType(), True),
    StructField("duration_seconds", LongType(), True),
])


def _read_jsonl(spark: SparkSession, paths: list[str], schema: StructType) -> DataFrame:
    return (
        spark.read
        .schema(schema)
        .option("mode", "FAILFAST")
        .json(paths)
    )


def read_events(spark: SparkSession, paths: list[str]) -> DataFrame:
    return _read_jsonl(spark, paths, EVENTS_SCHEMA)


def read_profile_changes(spark: SparkSession, paths: list[str]) -> DataFrame:
    return _read_jsonl(spark, paths, PROFILES_SCHEMA)


def read_catalogue(spark: SparkSession, paths: list[str]) -> DataFrame:
    return _read_jsonl(spark, paths, CATALOGUE_SCHEMA)
