"""Player SCD Type 2 transformation job.

Implements Slowly Changing Dimension (SCD) Type 2 tracking for player scoring
class changes across seasons. Uses window functions (LAG, SUM with CASE) to
identify contiguous streaks where a player's scoring class remains the same,
then aggregates each streak into a single record with start/end dates.

Source table: players
Target table: players_scd
"""

from pyspark.sql import DataFrame, SparkSession

QUERY = """
WITH streak_started AS (
    SELECT player_name,
           current_season,
           scoring_class,
           LAG(scoring_class, 1) OVER
               (PARTITION BY player_name ORDER BY current_season) <> scoring_class
               OR LAG(scoring_class, 1) OVER
               (PARTITION BY player_name ORDER BY current_season) IS NULL
               AS did_change
    FROM players
),
     streak_identified AS (
         SELECT
            player_name,
                scoring_class,
                current_season,
            SUM(CASE WHEN did_change THEN 1 ELSE 0 END)
                OVER (PARTITION BY player_name ORDER BY current_season) as streak_identifier
         FROM streak_started
     ),
     aggregated AS (
         SELECT
            player_name,
            scoring_class,
            streak_identifier,
            MIN(current_season) AS start_date,
            MAX(current_season) AS end_date
         FROM streak_identified
         GROUP BY 1,2,3
     )

     SELECT player_name, scoring_class, start_date, end_date
     FROM aggregated
"""


def do_player_scd_transformation(spark: SparkSession, dataframe: DataFrame) -> DataFrame:
    """Apply SCD Type 2 transformation to player season data.

    Registers the input DataFrame as a ``players`` temp view and executes
    a SQL query that detects scoring-class changes across seasons, groups
    consecutive same-class seasons into streaks, and returns one row per streak.

    Args:
        spark: Active SparkSession.
        dataframe: DataFrame with columns ``player_name``, ``current_season``,
            and ``scoring_class``.

    Returns:
        DataFrame with columns ``player_name``, ``scoring_class``,
        ``start_date``, ``end_date``.
    """
    dataframe.createOrReplaceTempView("players")
    return spark.sql(QUERY)
