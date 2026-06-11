"""Shared pytest fixtures for the CDC pipeline test suite."""

import os
from collections.abc import Iterator

import pytest
from cdc_pipeline.pubsub_settings.core import PubSubSettings
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark_session() -> Iterator[SparkSession]:
    """Create a local SparkSession for the test suite.

    Yields:
        A SparkSession configured for local testing.
    """
    spark = (
        SparkSession.builder.master("local[1]")
        .appName("cdc-pipeline-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield spark
    spark.stop()


@pytest.fixture()
def pubsub_settings() -> PubSubSettings:
    """Return PubSubSettings with test defaults.

    Returns:
        A PubSubSettings instance with default test values.
    """
    return PubSubSettings(
        project_id="test-project",
        topic_id="test-topic",
        subscription_id="test-subscription",
    )


@pytest.fixture()
def pubsub_emulator_env() -> Iterator[None]:
    """Set PUBSUB_EMULATOR_HOST in os.environ for the test.

    Yields:
        None — restores the environment after the test.
    """
    original = os.environ.get("PUBSUB_EMULATOR_HOST")
    os.environ["PUBSUB_EMULATOR_HOST"] = "localhost:8085"
    yield
    if original is None:
        os.environ.pop("PUBSUB_EMULATOR_HOST", None)
    else:
        os.environ["PUBSUB_EMULATOR_HOST"] = original
