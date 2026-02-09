"""Tests for the player SCD Type 2 transformation job."""

from collections import namedtuple

from chispa.dataframe_comparer import assert_df_equality

from src.jobs.players_scd_job import do_player_scd_transformation

PlayerSeason = namedtuple("PlayerSeason", "player_name current_season scoring_class")
PlayerSCD = namedtuple("PlayerSCD", "player_name scoring_class start_date end_date")


def test_player_scd_identifies_streaks(spark):
    """Verify that consecutive seasons with the same scoring class are grouped."""
    source_data = [
        PlayerSeason("LeBron James", 2020, "Star"),
        PlayerSeason("LeBron James", 2021, "Star"),
        PlayerSeason("LeBron James", 2022, "Star"),
    ]
    source_df = spark.createDataFrame(source_data)

    actual_df = do_player_scd_transformation(spark, source_df)

    expected_data = [PlayerSCD("LeBron James", "Star", 2020, 2022)]
    expected_df = spark.createDataFrame(expected_data)

    assert_df_equality(actual_df, expected_df)


def test_player_scd_detects_class_change(spark):
    """Verify that a scoring class change creates separate SCD rows."""
    source_data = [
        PlayerSeason("Kevin Durant", 2020, "Star"),
        PlayerSeason("Kevin Durant", 2021, "Star"),
        PlayerSeason("Kevin Durant", 2022, "Good"),
    ]
    source_df = spark.createDataFrame(source_data)

    actual_df = do_player_scd_transformation(spark, source_df)

    expected_data = [
        PlayerSCD("Kevin Durant", "Star", 2020, 2021),
        PlayerSCD("Kevin Durant", "Good", 2022, 2022),
    ]
    expected_df = spark.createDataFrame(expected_data)

    assert_df_equality(actual_df, expected_df, ignore_row_order=True)
