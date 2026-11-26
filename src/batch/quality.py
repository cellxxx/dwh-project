from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def assert_unique(df: DataFrame, keys: list[str], name: str) -> None:
    null_condition = F.lit(False)
    for key in keys:
        null_condition = null_condition | F.col(key).isNull()
    
    nulls_count = df.filter(null_condition).count()
    if nulls_count > 0:
        sample = df.filter(null_condition).limit(5).toJSON().collect()
        raise ValueError(
            f"Mart '{name}': found {nulls_count} rows with NULL in key columns {keys}. "
            f"Sample: {sample}"
        )

    duplicates = (
        df.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
    )
    
    dup_count = duplicates.count()
    if dup_count > 0:
        sample = duplicates.limit(5).toJSON().collect()
        raise ValueError(
            f"Mart '{name}': found {dup_count} duplicated key combinations for {keys}. "
            f"Sample: {sample}"
        )


def assert_scd2(scd2: DataFrame) -> None:
    assert_unique(
        scd2,
        ["user_id", "valid_from"],
        "scd2",
    )

    user_window = Window.partitionBy(
        "user_id"
    ).orderBy("valid_from")

    checked = scd2.withColumn(
        "next_valid_from",
        F.lead("valid_from").over(user_window),
    )

    invalid = checked.filter(
        (
            F.col("valid_to").isNotNull()
            & (
                F.col("valid_to")
                <= F.col("valid_from")
            )
        )
        | ~F.col("valid_to").eqNullSafe(
            F.col("next_valid_from")
        )
    )

    if invalid.limit(1).count() > 0:
        sample = invalid.limit(5).toJSON().collect()

        raise ValueError(
            f"SCD2 violation: invalid intervals. "
            f"Sample: {sample}"
        )


def assert_view_totals(views: DataFrame, minute_mart: DataFrame, country_mart: DataFrame) -> None:
    expected = views.agg(
        F.count("*").alias("views"),
        F.sum("watch_time_seconds").alias("seconds"),
    ).first()

    minute_totals = minute_mart.agg(
        F.sum("views_count").alias("views"),
        F.sum("watch_time_seconds").alias("seconds"),
    ).first()

    country_totals = country_mart.agg(
        F.sum("views_count").alias("views"),
        F.sum("watch_time_seconds").alias("seconds"),
    ).first()

    def _norm(value) -> int:
        return 0 if value is None else int(value)

    exp_views = _norm(expected["views"])
    exp_seconds = _norm(expected["seconds"])

    m_views = _norm(minute_totals["views"])
    m_seconds = _norm(minute_totals["seconds"])
    
    if m_views != exp_views or m_seconds != exp_seconds:
        raise ValueError(
            f"Metrics mismatch in minute_mart: "
            f"expected (views={exp_views}, seconds={exp_seconds}), "
            f"got (views={m_views}, seconds={m_seconds})"
        )

    c_views = _norm(country_totals["views"])
    c_seconds = _norm(country_totals["seconds"])

    if c_views != exp_views or c_seconds != exp_seconds:
        raise ValueError(
            f"Metrics mismatch in country_mart: "
            f"expected (views={exp_views}, seconds={exp_seconds}), "
            f"got (views={c_views}, seconds={c_seconds})"
        )


def assert_equal(left: DataFrame, right: DataFrame, columns: list[str], name: str) -> None:
    left = left.select(*columns)
    right = right.select(*columns)

    if (
        left.exceptAll(right).count() != 0
        or right.exceptAll(left).count() != 0
    ):
        raise ValueError(
            f"RDD/DataFrame mismatch: {name}"
        )
