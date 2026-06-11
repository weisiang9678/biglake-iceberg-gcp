"""Pydantic settings for Iceberg configuration."""

from pydantic_settings import BaseSettings, SettingsConfigDict


class IcebergSettings(BaseSettings):
    """Configuration for the Iceberg lakehouse via BigLake Metastore.

    All fields can be overridden via ``ICEBERG_``-prefixed env vars
    (e.g. ``ICEBERG_GCP_PROJECT_ID``).

    Attributes:
        gcp_project_id: GCP project ID for BigLake.
        catalog_name: Iceberg catalog name in Spark.
        warehouse: Warehouse path (``bq://`` for BigQuery federation).
        gcs_bucket: GCS bucket for Iceberg data files.
        database_name: Iceberg database/namespace name.
        table_name: Iceberg table name.
        biglake_endpoint: BigLake Metastore REST endpoint.
        service_account_json_keyfile: Path to service account JSON key file for
            authenticating to the BigLake REST API (sets ADC).
    """

    model_config = SettingsConfigDict(
        env_prefix="ICEBERG_", env_file=".env.local", extra="ignore"
    )

    gcp_project_id: str = "your-gcp-project"
    catalog_name: str = "biglake"
    warehouse: str = "bq://projects/your-gcp-project/locations/asia-southeast1"
    gcs_bucket: str = "gs://your-iceberg-lakehouse"
    database_name: str = "cdc_db"
    table_name: str = "users"
    biglake_endpoint: str = "https://biglake.googleapis.com/iceberg/v1/restcatalog"
    service_account_json_keyfile: str | None = None
