from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, 
    DateType, LongType, StringType, IntegerType
)


def daily_top5_rdd(spark: SparkSession, views: DataFrame) -> DataFrame:
    prepared_df = views.select(
        F.to_date("event_time").alias("date"),
        F.col("content_id")
    )

    counts_rdd = prepared_df.rdd.map(
        lambda row: ((row.date, row.content_id), 1)
    )

    reduced_rdd = counts_rdd.reduceByKey(lambda a, b: a + b)

    grouped_rdd = reduced_rdd.map(
        lambda x: (x[0][0], (x[0][1], x[1]))
    ).groupByKey()

    def process_day(day_data):
        date, items = day_data
        sorted_items = sorted(
            items, 
            key=lambda item: (-item[1], item[0])
        )[:5]
        
        return [
            (date, content_id, views_count, rank)
            for rank, (content_id, views_count) in enumerate(sorted_items, start=1)
        ]

    top5_rdd = grouped_rdd.flatMap(process_day)

    schema = StructType([
        StructField("date", DateType(), True),
        StructField("content_id", LongType(), True),
        StructField("views_count", LongType(), True),
        StructField("rank", IntegerType(), True),
    ])
    return spark.createDataFrame(top5_rdd, schema=schema)


def search_word_frequency_rdd(spark: SparkSession, events: DataFrame) -> DataFrame:
    search_df = events.filter(F.col("event_type") == "search").select(
        F.to_date("event_time").alias("date"),
        F.col("query")
    )

    def extract_words(row):
        if not row.query:
            return []
        return [
            ((row.date, word), 1) 
            for word in row.query.lower().split() 
            if len(word) > 4
        ]

    words_rdd = search_df.rdd.flatMap(extract_words)

    counts_rdd = words_rdd.reduceByKey(lambda a, b: a + b)

    result_rdd = counts_rdd.map(
        lambda x: (x[0][0], x[0][1], x[1])
    )

    schema = StructType([
        StructField("date", DateType(), True),
        StructField("word", StringType(), True),
        StructField("word_count", LongType(), True),
    ])
    return spark.createDataFrame(result_rdd, schema=schema)
