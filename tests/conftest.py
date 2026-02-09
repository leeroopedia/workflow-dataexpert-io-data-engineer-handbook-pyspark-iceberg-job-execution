"""Shared pytest fixtures for PySpark transformation job tests."""

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """Provide a session-scoped SparkSession for all tests."""
    return (
        SparkSession.builder
        .master("local")
        .appName("pyspark_iceberg_tests")
        .getOrCreate()
    )
