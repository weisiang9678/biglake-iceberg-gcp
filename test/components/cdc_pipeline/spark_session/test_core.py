"""Unit tests for cdc_pipeline.spark_session.core."""

from unittest.mock import MagicMock, patch

from pyspark.sql import SparkSession

from cdc_pipeline.spark_session.core import (
    ICEBERG_GCP_BUNDLE,
    ICEBERG_SPARK_RUNTIME,
    create_spark_session,
)


def _make_fluent_builder() -> MagicMock:
    """Create a fluent mock for SparkSession.Builder."""
    builder = MagicMock()
    builder.master.return_value = builder
    builder.appName.return_value = builder
    builder.config.return_value = builder
    builder.getOrCreate.return_value = MagicMock(spec=SparkSession)
    return builder


class TestCreateSparkSession:
    """Tests for the create_spark_session factory."""

    def test_returns_spark_session(self) -> None:
        """create_spark_session should return a SparkSession."""
        mock_builder = _make_fluent_builder()
        with patch.object(
            SparkSession, "builder", new=mock_builder, create=True
        ):
            result = create_spark_session(app_name="test-app")
        assert result is mock_builder.getOrCreate.return_value

    def test_app_name_is_set(self) -> None:
        """The application name should be passed to appName."""
        mock_builder = _make_fluent_builder()
        with patch.object(
            SparkSession, "builder", new=mock_builder, create=True
        ):
            create_spark_session(app_name="my-test-cdc-app")
        mock_builder.appName.assert_called_once_with("my-test-cdc-app")

    def test_master_is_local(self) -> None:
        """The master should be set to local[*]."""
        mock_builder = _make_fluent_builder()
        with patch.object(
            SparkSession, "builder", new=mock_builder, create=True
        ):
            create_spark_session(app_name="master-test")
        mock_builder.master.assert_called_once_with("local[*]")

    def test_no_packages_without_iceberg(self) -> None:
        """Without iceberg_catalog_name, no packages should be configured."""
        mock_builder = _make_fluent_builder()
        with patch.object(
            SparkSession, "builder", new=mock_builder, create=True
        ):
            create_spark_session(app_name="no-iceberg")
        mock_builder.config.assert_not_called()

    def test_iceberg_packages_included(self) -> None:
        """With iceberg_catalog_name, Iceberg JARs should be in packages."""
        mock_builder = _make_fluent_builder()
        with patch.object(
            SparkSession, "builder", new=mock_builder, create=True
        ):
            create_spark_session(
                app_name="iceberg-test",
                iceberg_catalog_name="biglake",
                iceberg_catalog_uri="https://example.com",
                iceberg_warehouse="gs://bucket/wh",
                iceberg_gcp_project="my-project",
            )
        config_calls = {
            call.args[0]: call.args[1]
            for call in mock_builder.config.call_args_list
            if len(call.args) == 2
        }
        packages = config_calls.get("spark.jars.packages", "")
        assert ICEBERG_SPARK_RUNTIME in packages
        assert ICEBERG_GCP_BUNDLE in packages

    def test_iceberg_config_keys(self) -> None:
        """With iceberg_catalog_name, all required BigLake config should be set."""
        mock_builder = _make_fluent_builder()
        with patch.object(
            SparkSession, "builder", new=mock_builder, create=True
        ):
            create_spark_session(
                app_name="config-test",
                iceberg_catalog_name="blms",
                iceberg_catalog_uri="https://biglake.googleapis.com/iceberg/v1/restcatalog",
                iceberg_warehouse="gs://my-bucket/warehouse",
                iceberg_gcp_project="my-project",
            )
        config_calls = {
            call.args[0]: call.args[1]
            for call in mock_builder.config.call_args_list
            if len(call.args) == 2
        }
        assert config_calls["spark.sql.catalog.blms.type"] == "rest"
        assert config_calls["spark.sql.catalog.blms.io-impl"] == (
            "org.apache.iceberg.gcp.gcs.GCSFileIO"
        )
        assert config_calls["spark.sql.catalog.blms.rest.auth.type"] == (
            "org.apache.iceberg.gcp.auth.GoogleAuthManager"
        )
        assert config_calls["spark.sql.catalog.blms.header.x-goog-user-project"] == "my-project"
        assert config_calls["spark.sql.catalog.blms.header.X-Iceberg-Access-Delegation"] == (
            "vended-credentials"
        )
        assert config_calls["spark.sql.catalog.blms.rest-metrics-reporting-enabled"] == "false"


class TestMavenCoordinates:
    """Tests for Maven coordinate constants."""

    def test_iceberg_spark_runtime_format(self) -> None:
        """ICEBERG_SPARK_RUNTIME should follow Maven coordinate format."""
        parts = ICEBERG_SPARK_RUNTIME.split(":")
        assert len(parts) == 3

    def test_iceberg_gcp_bundle_format(self) -> None:
        """ICEBERG_GCP_BUNDLE should follow Maven coordinate format."""
        parts = ICEBERG_GCP_BUNDLE.split(":")
        assert len(parts) == 3
