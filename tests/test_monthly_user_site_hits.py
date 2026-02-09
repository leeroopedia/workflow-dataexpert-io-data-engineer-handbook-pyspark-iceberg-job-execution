"""Tests for the monthly user site hits aggregation job."""

from collections import namedtuple

from chispa.dataframe_comparer import assert_df_equality

from src.jobs.monthly_user_site_hits_job import do_monthly_user_site_hits_transformation

MonthlySiteHit = namedtuple("MonthlySiteHit", "month_start hit_array date_partition")
MonthlySiteHitAgg = namedtuple(
    "MonthlySiteHitAgg",
    "month_start num_hits_first_day num_hits_second_day num_hits_third_day",
)


def test_monthly_hits_aggregation(spark):
    """Verify that hit arrays are aggregated correctly for a date partition."""
    source_data = [
        MonthlySiteHit("2023-01-01", [10, 20, 30], "2023-01-01"),
        MonthlySiteHit("2023-01-01", [5, 15, 25], "2023-01-01"),
        MonthlySiteHit("2023-02-01", [1, 2, 3], "2023-01-01"),
    ]
    source_df = spark.createDataFrame(source_data)

    actual_df = do_monthly_user_site_hits_transformation(spark, source_df, "2023-01-01")

    expected_data = [
        MonthlySiteHitAgg("2023-01-01", 15, 35, 55),
        MonthlySiteHitAgg("2023-02-01", 1, 2, 3),
    ]
    expected_df = spark.createDataFrame(expected_data)

    assert_df_equality(actual_df, expected_df, ignore_row_order=True)


def test_monthly_hits_filters_by_partition(spark):
    """Verify that only rows matching the date partition are processed."""
    source_data = [
        MonthlySiteHit("2023-01-01", [10, 20, 30], "2023-01-01"),
        MonthlySiteHit("2023-02-01", [5, 15, 25], "2023-02-01"),
    ]
    source_df = spark.createDataFrame(source_data)

    actual_df = do_monthly_user_site_hits_transformation(spark, source_df, "2023-01-01")

    expected_data = [MonthlySiteHitAgg("2023-01-01", 10, 20, 30)]
    expected_df = spark.createDataFrame(expected_data)

    assert_df_equality(actual_df, expected_df)
