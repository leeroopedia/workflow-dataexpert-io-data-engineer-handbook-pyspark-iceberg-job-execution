"""Team vertex generation job.

Generates graph vertices from team data for use in graph-based analytics.
Deduplicates teams by ``team_id`` and produces a vertex record with an
identifier, a type label, and a properties map.

Source table: teams
Target table: team_vertex
"""

from pyspark.sql import DataFrame, SparkSession

QUERY = """
WITH teams_deduped AS (
    SELECT *, ROW_NUMBER() OVER(PARTITION BY team_id ORDER BY team_id) as row_num
    FROM teams
)
SELECT
    team_id AS identifier,
    'team' AS `type`,
    map(
        'abbreviation', abbreviation,
        'nickname', nickname,
        'city', city,
        'arena', arena,
        'year_founded', CAST(yearfounded AS STRING)
        ) AS properties
FROM teams_deduped
WHERE row_num = 1
"""


def do_team_vertex_transformation(spark: SparkSession, dataframe: DataFrame) -> DataFrame:
    """Transform team records into graph vertex format.

    Registers the input DataFrame as a ``teams`` temp view, deduplicates by
    ``team_id``, and returns one vertex row per unique team with a properties map.

    Args:
        spark: Active SparkSession.
        dataframe: DataFrame with columns ``team_id``, ``abbreviation``,
            ``nickname``, ``city``, ``arena``, ``yearfounded``.

    Returns:
        DataFrame with columns ``identifier``, ``type``, ``properties``
        (a MAP<STRING, STRING>).
    """
    dataframe.createOrReplaceTempView("teams")
    return spark.sql(QUERY)
