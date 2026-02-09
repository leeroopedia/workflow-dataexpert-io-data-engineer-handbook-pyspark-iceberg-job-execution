#!/usr/bin/env python3
"""Run a PySpark transformation job against Iceberg tables.

Usage:
    python scripts/run_job.py players_scd
    python scripts/run_job.py monthly_user_site_hits --date-partition 2023-01-01
    python scripts/run_job.py team_vertex
    python scripts/run_job.py --help

Each job reads from an Iceberg source table, applies a SQL-based
transformation, and writes results back to an Iceberg target table.
"""

import argparse
import logging
import sys
from pathlib import Path

# Add project root to path so imports work when run as a script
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

JOB_REGISTRY = {
    "players_scd": {
        "source_table": "players",
        "target_table": "players_scd",
        "transform": do_player_scd_transformation,
    },
    "monthly_user_site_hits": {
        "source_table": "monthly_user_site_hits",
        "target_table": "monthly_user_site_hits_agg",
        "transform": do_monthly_user_site_hits_transformation,
    },
    "team_vertex": {
        "source_table": "teams",
        "target_table": "team_vertex",
        "transform": do_team_vertex_transformation,
    },
}


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "job",
        choices=list(JOB_REGISTRY.keys()),
        help="Name of the transformation job to run.",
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

    job_config = JOB_REGISTRY[args.job]
    spark = create_spark_session(
        app_name=args.job,
        master=args.master,
        iceberg_catalog=args.iceberg_catalog,
    )

    logger.info("Running job: %s", args.job)
    logger.info("Reading source table: %s", job_config["source_table"])

    source_df = spark.table(job_config["source_table"])

    if args.job == "monthly_user_site_hits":
        output_df = job_config["transform"](spark, source_df, args.date_partition)
    else:
        output_df = job_config["transform"](spark, source_df)

    logger.info("Writing results to: %s", job_config["target_table"])
    output_df.write.mode("overwrite").insertInto(job_config["target_table"])
    logger.info("Job %s completed successfully.", args.job)


if __name__ == "__main__":
    main()
