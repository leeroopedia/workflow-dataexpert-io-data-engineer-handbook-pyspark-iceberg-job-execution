#!/usr/bin/env python3
"""Run all PySpark transformation jobs in sequence.

Usage:
    python scripts/run_all_jobs.py
    python scripts/run_all_jobs.py --master local --date-partition 2023-01-01
    python scripts/run_all_jobs.py --iceberg-catalog http://rest:8181
"""

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.jobs.players_scd_job import do_player_scd_transformation
from src.jobs.monthly_user_site_hits_job import do_monthly_user_site_hits_transformation
from src.jobs.team_vertex_job import do_team_vertex_transformation
from src.utils.spark_session import create_spark_session

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--master",
        default="local",
        help="Spark master URL (default: local).",
    )
    parser.add_argument(
        "--iceberg-catalog",
        default=None,
        help="Iceberg REST catalog URI (e.g. http://rest:8181).",
    )
    parser.add_argument(
        "--date-partition",
        default="2023-01-01",
        help="Date partition for the monthly_user_site_hits job (default: 2023-01-01).",
    )
    args = parser.parse_args()

    spark = create_spark_session(
        app_name="pyspark_iceberg_all_jobs",
        master=args.master,
        iceberg_catalog=args.iceberg_catalog,
    )

    # --- Job 1: Player SCD Type 2 ---
    logger.info("=== Running players_scd job ===")
    players_df = spark.table("players")
    players_scd_df = do_player_scd_transformation(spark, players_df)
    players_scd_df.write.mode("overwrite").insertInto("players_scd")
    logger.info("players_scd job completed.")

    # --- Job 2: Monthly User Site Hits Aggregation ---
    logger.info("=== Running monthly_user_site_hits job ===")
    hits_df = spark.table("monthly_user_site_hits")
    hits_agg_df = do_monthly_user_site_hits_transformation(spark, hits_df, args.date_partition)
    hits_agg_df.write.mode("overwrite").insertInto("monthly_user_site_hits_agg")
    logger.info("monthly_user_site_hits job completed.")

    # --- Job 3: Team Vertex Generation ---
    logger.info("=== Running team_vertex job ===")
    teams_df = spark.table("teams")
    team_vertex_df = do_team_vertex_transformation(spark, teams_df)
    team_vertex_df.write.mode("overwrite").insertInto("team_vertex")
    logger.info("team_vertex job completed.")

    logger.info("=== All jobs completed successfully. ===")


if __name__ == "__main__":
    main()
