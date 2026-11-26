from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def build_scd2(profiles: DataFrame) -> DataFrame:
    conflicts = (
        profiles
        .groupBy("user_id", "effective_at")
        .count()
        .filter(F.col("count") > 1)
    )
    conflict_count = conflicts.count()
    if conflict_count > 0:
        sample = conflicts.limit(5).toJSON().collect()
        raise ValueError(
            f"Conflicting profile states on same effective_at: {conflict_count}. "
            f"Sample: {sample}"
        )

    user_window = Window.partitionBy("user_id").orderBy("effective_at")

    with_prev = profiles.withColumn(
        "prev_country", F.lag("country").over(user_window)
    ).withColumn(
        "prev_tier", F.lag("subscription_tier").over(user_window)
    ).withColumn(
        "rn", F.row_number().over(user_window)
    )

    changed = with_prev.filter(
        (F.col("rn") == 1)
        | ~F.col("country").eqNullSafe(F.col("prev_country"))
        | ~F.col("subscription_tier").eqNullSafe(F.col("prev_tier"))
    )

    return (
        changed
        .withColumn("valid_from", F.col("effective_at"))
        .withColumn(
            "valid_to",
            F.lead("effective_at").over(user_window),
        )
        .select(
            "user_id",
            "country",
            "subscription_tier",
            "valid_from",
            "valid_to",
        )
    )
