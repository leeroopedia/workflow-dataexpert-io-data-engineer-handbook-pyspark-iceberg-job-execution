"""SparkSession factory for local and Docker-based Iceberg environments."""

import logging
from typing import Optional

from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)


def create_spark_session(
    app_name: str = "pyspark_iceberg_job",
    master: str = "local",
    iceberg_catalog: Optional[str] = None,
) -> SparkSession:
    """Create and return a configured SparkSession.

    Args:
        app_name: Application name shown in the Spark UI.
        master: Spark master URL. Use "local" for development.
        iceberg_catalog: Optional Iceberg REST catalog URI (e.g. http://rest:8181).
            When provided, configures Spark with the Iceberg catalog extensions.

    Returns:
        A configured SparkSession instance.
    """
    builder = SparkSession.builder.master(master).appName(app_name)

    if iceberg_catalog:
        builder = (
            builder
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            .config("spark.sql.catalog.demo", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.demo.type", "rest")
            .config("spark.sql.catalog.demo.uri", iceberg_catalog)
            .config("spark.sql.catalog.demo.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
            .config("spark.sql.catalog.demo.warehouse", "s3://warehouse/")
            .config("spark.sql.catalog.demo.s3.endpoint", "http://minio:9000")
        )
        logger.info("Configured Iceberg REST catalog at %s", iceberg_catalog)

    spark = builder.getOrCreate()
    logger.info("SparkSession created: app_name=%s, master=%s", app_name, master)
    return spark
