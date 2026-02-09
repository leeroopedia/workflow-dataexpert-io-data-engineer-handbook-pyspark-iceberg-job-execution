"""Tests for the team vertex generation job."""

from collections import namedtuple

from chispa.dataframe_comparer import assert_df_equality

from src.jobs.team_vertex_job import do_team_vertex_transformation

Team = namedtuple("Team", "team_id abbreviation nickname city arena yearfounded")


def test_team_vertex_produces_correct_schema(spark):
    """Verify that team data is transformed into vertex format with properties map."""
    source_data = [
        Team(1, "LAL", "Lakers", "Los Angeles", "Crypto.com Arena", 1947),
    ]
    source_df = spark.createDataFrame(source_data)

    actual_df = do_team_vertex_transformation(spark, source_df)

    assert actual_df.columns == ["identifier", "type", "properties"]
    row = actual_df.collect()[0]
    assert row["identifier"] == 1
    assert row["type"] == "team"
    assert row["properties"]["nickname"] == "Lakers"
    assert row["properties"]["year_founded"] == "1947"


def test_team_vertex_deduplicates(spark):
    """Verify that duplicate team_id entries produce only one vertex."""
    source_data = [
        Team(1, "LAL", "Lakers", "Los Angeles", "Crypto.com Arena", 1947),
        Team(1, "LAL", "Lakers", "Los Angeles", "Crypto.com Arena", 1947),
    ]
    source_df = spark.createDataFrame(source_data)

    actual_df = do_team_vertex_transformation(spark, source_df)

    assert actual_df.count() == 1
