"""Unit tests for cdc_pipeline.settings.core."""

import os
from unittest.mock import patch

from cdc_pipeline.settings.core import IcebergSettings


class TestIcebergSettings:
    """Tests for the IcebergSettings Pydantic model."""

    def test_defaults_from_test_env(self) -> None:
        """IcebergSettings should load from pytest-env configured vars."""
        settings = IcebergSettings()
        assert settings.gcp_project_id == "test-project"
        assert settings.catalog_name == "test_catalog"
        assert settings.warehouse == "gs://test-bucket/warehouse"
        assert settings.database_name == "test_db"
        assert settings.table_name == "users"
        assert settings.biglake_endpoint == "https://biglake.googleapis.com/iceberg/v1/restcatalog"

    def test_loads_from_environment(self) -> None:
        """IcebergSettings should load values from ICEBERG_ prefixed env vars."""
        env = {
            "ICEBERG_GCP_PROJECT_ID": "my-project",
            "ICEBERG_CATALOG_NAME": "my-catalog",
            "ICEBERG_WAREHOUSE": "gs://my-bucket/wh",
            "ICEBERG_DATABASE_NAME": "my_db",
            "ICEBERG_TABLE_NAME": "orders",
        }
        with patch.dict(os.environ, env, clear=False):
            settings = IcebergSettings()

        assert settings.gcp_project_id == "my-project"
        assert settings.catalog_name == "my-catalog"
        assert settings.warehouse == "gs://my-bucket/wh"
        assert settings.database_name == "my_db"
        assert settings.table_name == "orders"

    def test_env_prefix(self) -> None:
        """The env prefix should be ICEBERG_."""
        assert IcebergSettings.model_config["env_prefix"] == "ICEBERG_"
