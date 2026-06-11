"""Write parsed CDC events to an Iceberg table via BigLake Metastore."""

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F


def ensure_iceberg_table(
    *,
    spark: SparkSession,
    catalog_name: str,
    database_name: str,
    table_name: str,
    gcs_bucket: str,
    gcp_location: str = "asia-southeast1",
) -> None:
    """Ensure the Iceberg namespace, table, schema, partitioning, and sort order.

    Idempotent — safe to call on every job start:
    - Creates the namespace and table if they do not exist.
    - Evolves the schema by adding any missing columns (Iceberg schema evolution).
    - Adds ``bucket(16, id)`` partition if not already present.
    - Sets the write sort order to ``department, country``.

    With ``bq://`` warehouse federation, the namespace requires a GCS
    ``LOCATION`` and ``gcp-region`` property so BigQuery can discover it
    as a dataset.

    Args:
        spark: Active SparkSession with Iceberg catalog configured.
        catalog_name: Name of the Iceberg catalog.
        database_name: Name of the database/namespace.
        table_name: Name of the table.
        gcs_bucket: GCS bucket for data files (e.g. ``gs://my-bucket``).
        gcp_location: GCP region for the namespace.
    """
    fqn = f"{catalog_name}.{database_name}.{table_name}"

    # 1. Namespace
    spark.sql(f"""
        CREATE NAMESPACE IF NOT EXISTS {catalog_name}.{database_name}
        LOCATION '{gcs_bucket}/{database_name}'
        WITH DBPROPERTIES ('gcp-region' = '{gcp_location}')
    """)

    # 2. Table (minimal schema — new columns are added via ALTER below)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {fqn} (
            id INT NOT NULL COMMENT 'User primary key from the source PostgreSQL database',
            name STRING COMMENT 'Full name of the user',
            email STRING COMMENT 'Primary email address of the user',
            updated_at STRING COMMENT 'Last modified timestamp in ISO 8601 format (UTC)'
        )
        USING iceberg
    """)

    # 3. Schema evolution — add columns that may not exist yet.
    #    Iceberg ADD COLUMNS is idempotent when the column already exists
    #    (BigLake returns a no-op / Spark ignores the duplicate).
    _evolve_columns = [
        ("department", "STRING", "Organizational department (e.g. Engineering, Sales)"),
        ("country", "STRING", "ISO 3166-1 alpha-2 country code (e.g. MY, SG, US)"),
        ("status", "STRING", "Account status: active, inactive, suspended"),
        ("created_at", "STRING", "Account creation timestamp in ISO 8601 format (UTC)"),
    ]
    existing_cols = {f.name for f in spark.table(fqn).schema.fields}
    for col_name, col_type, comment in _evolve_columns:
        if col_name not in existing_cols:
            spark.sql(
                f"ALTER TABLE {fqn} ADD COLUMNS ("
                f"{col_name} {col_type} COMMENT '{comment}')"
            )

    # 4. Partition evolution — partition by year-month of created_at.
    #    truncate(7, created_at) on ISO 8601 strings yields "YYYY-MM".
    #    ADD PARTITION FIELD throws if the field already exists, so catch it.
    try:
        spark.sql(f"ALTER TABLE {fqn} ADD PARTITION FIELD truncate(7, created_at)")
    except Exception:  # noqa: BLE001
        pass  # Partition field already exists

    # 5. Sort order
    spark.sql(f"ALTER TABLE {fqn} WRITE ORDERED BY department, country")


def write_cdc_batch_merge(
    *,
    df: DataFrame,
    spark: SparkSession,
    catalog_name: str,
    database_name: str,
    table_name: str,
) -> None:
    """Apply CDC events to the Iceberg table using MERGE INTO.

    Handles all Debezium operations:
    - ``op='c'`` (create) → INSERT new row
    - ``op='u'`` (update) → UPDATE existing row
    - ``op='d'`` (delete) → DELETE matching row

    The input DataFrame must contain columns: id, name, email, department,
    country, status, created_at, updated_at, op.

    Args:
        df: Parsed CDC DataFrame (output of ``parse_cdc_events``).
        spark: Active SparkSession with Iceberg catalog configured.
        catalog_name: Iceberg catalog name.
        database_name: Iceberg database/namespace.
        table_name: Iceberg table name.
    """
    fqn = f"{catalog_name}.{database_name}.{table_name}"
    temp_view = "_cdc_micro_batch"

    # Deduplicate: keep only the latest event per id (by ts_ms) to avoid
    # MERGE_CARDINALITY_VIOLATION when a batch contains multiple events
    # for the same row (e.g. insert → update → delete).
    window = Window.partitionBy("id").orderBy(F.col("ts_ms").desc())
    deduped = (
        df.withColumn("_rn", F.row_number().over(window)).filter("_rn = 1").drop("_rn")
    )
    deduped.createOrReplaceTempView(temp_view)

    spark.sql(f"""
        MERGE INTO {fqn} AS target
        USING {temp_view} AS source
        ON target.id = source.id
        WHEN MATCHED AND source.op = 'd' THEN DELETE
        WHEN MATCHED AND source.op IN ('u', 'c') THEN UPDATE SET
            target.name = source.name,
            target.email = source.email,
            target.department = source.department,
            target.country = source.country,
            target.status = source.status,
            target.updated_at = source.updated_at
        WHEN NOT MATCHED AND source.op IN ('c', 'u') THEN INSERT (
            id, name, email, department, country, status, created_at, updated_at
        ) VALUES (
            source.id, source.name, source.email, source.department,
            source.country, source.status, source.created_at, source.updated_at
        )
    """)
