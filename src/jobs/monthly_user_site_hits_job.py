"""Monthly user site hits aggregation job.

Aggregates per-user hit arrays into daily hit counts (first, second, and third
day of the month) for a given date partition. Uses COALESCE and the ``get``
array function to safely extract elements from hit arrays.

Source table: monthly_user_site_hits
Target table: monthly_user_site_hits_agg
"""

from pyspark.sql import DataFrame, SparkSession


def do_monthly_user_site_hits_transformation(
    spark: SparkSession, dataframe: DataFrame, ds: str
) -> DataFrame:
    """Aggregate monthly site hits by day-of-month for a given date partition.

    Registers the input DataFrame as a ``monthly_user_site_hits`` temp view
    and runs a SQL query that sums the first three elements of each user's
    hit array, grouped by ``month_start``.

    Args:
        spark: Active SparkSession.
        dataframe: DataFrame with columns ``month_start``, ``hit_array``,
            and ``date_partition``.
        ds: Date partition string to filter on (e.g. ``'2023-01-01'``).

    Returns:
        DataFrame with columns ``month_start``, ``num_hits_first_day``,
        ``num_hits_second_day``, ``num_hits_third_day``.
    """
    query = f"""
    SELECT
          month_start,
          SUM(COALESCE(get(hit_array, 0), 0)) AS num_hits_first_day,
          SUM(COALESCE(get(hit_array, 1), 0)) AS num_hits_second_day,
          SUM(COALESCE(get(hit_array, 2), 0)) AS num_hits_third_day
    FROM monthly_user_site_hits
    WHERE date_partition = '{ds}'
    GROUP BY month_start
    """
    dataframe.createOrReplaceTempView("monthly_user_site_hits")
    return spark.sql(query)
