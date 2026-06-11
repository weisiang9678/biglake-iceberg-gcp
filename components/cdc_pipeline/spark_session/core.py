"""Spark session factory for the CDC pipeline."""

from typing import Final

from pyspark.sql import SparkSession

ICEBERG_SPARK_RUNTIME: Final[str] = (
    "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.10.1"
)
"""Iceberg table format support for Spark 3.5."""

ICEBERG_GCP_BUNDLE: Final[str] = (
    "org.apache.iceberg:iceberg-gcp-bundle:1.10.1"
)
"""BigLake REST catalog auth (GoogleAuthManager) and GCS file IO for Iceberg."""


def create_spark_session(
    *,
    app_name: str,
    iceberg_catalog_name: str | None = None,
    iceberg_catalog_uri: str | None = None,
    iceberg_warehouse: str | None = None,
    iceberg_gcp_project: str | None = None,
) -> SparkSession:
    """Create a locally-configured SparkSession.

    When ``iceberg_catalog_name`` is provided, the session is also configured
    with an Iceberg REST catalog pointing to BigLake Metastore.

    Authentication uses ``GoogleAuthManager`` for the REST catalog and
    BigLake credential vending (``X-Iceberg-Access-Delegation``) for GCS
    file I/O via ``GCSFileIO``.

    Args:
        app_name: Application name shown in the Spark UI.
        iceberg_catalog_name: If set, configure an Iceberg catalog with this name.
        iceberg_catalog_uri: BigLake Metastore REST endpoint.
        iceberg_warehouse: GCS warehouse path (e.g. ``gs://bucket/warehouse``).
        iceberg_gcp_project: GCP project ID for BigLake.

    Returns:
        A configured SparkSession instance.
    """
    packages: list[str] = []
    if iceberg_catalog_name:
        packages.extend([ICEBERG_SPARK_RUNTIME, ICEBERG_GCP_BUNDLE])

    builder = (
        SparkSession.builder.master("local[*]")  # pyright: ignore[reportAttributeAccessIssue]
        .appName(app_name)
    )

    if packages:
        builder = builder.config("spark.jars.packages", ",".join(packages))

    if iceberg_catalog_name:
        cat = iceberg_catalog_name
        builder = (
            builder.config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            .config(f"spark.sql.catalog.{cat}", "org.apache.iceberg.spark.SparkCatalog")
            .config(f"spark.sql.catalog.{cat}.type", "rest")
            .config(f"spark.sql.catalog.{cat}.uri", iceberg_catalog_uri or "")
            .config(f"spark.sql.catalog.{cat}.warehouse", iceberg_warehouse or "")
            .config(
                f"spark.sql.catalog.{cat}.io-impl",
                "org.apache.iceberg.gcp.gcs.GCSFileIO",
            )
            .config(
                f"spark.sql.catalog.{cat}.rest.auth.type",
                "org.apache.iceberg.gcp.auth.GoogleAuthManager",
            )
            .config(
                f"spark.sql.catalog.{cat}.header.x-goog-user-project",
                iceberg_gcp_project or "",
            )
            .config(
                f"spark.sql.catalog.{cat}.header.X-Iceberg-Access-Delegation",
                "vended-credentials",
            )
            .config(
                f"spark.sql.catalog.{cat}.rest-metrics-reporting-enabled",
                "false",
            )
        )

    return builder.getOrCreate()
