"""Bulk-insert a large CSV into the Iceberg lakehouse.

Three-step DAG:
    1. **Read**  — Load CSV with explicit schema (no inferSchema scan).
    2. **Clean** — Validate, deduplicate, and trim the data.
    3. **Write** — Append to Iceberg via ``df.writeTo().append()``.

Usage:
    source .env.local
    uv run python -c "from cdc_pipeline.csv_bulk_loader.core import run; run()"
"""

import logging
import math
import os
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType
from pyspark.sql.window import Window

from cdc_pipeline.iceberg_writer.core import ensure_iceberg_table
from cdc_pipeline.settings.core import IcebergSettings
from cdc_pipeline.spark_session.core import (
    ICEBERG_GCP_BUNDLE,
    ICEBERG_SPARK_RUNTIME,
)

TABLE_NAME = "users_bulk"
CSV_PATH = "development/data/users_bulk_20gb.csv"
TARGET_PARTITION_SIZE_MB = 128  # Target Parquet file size per partition
MIN_PARTITIONS = 4
MIN_DRIVER_MEMORY_MB = 1024  # 1 GB floor

VALID_STATUSES = {"active", "inactive", "suspended"}

USERS_SCHEMA = StructType([
    StructField("id", IntegerType(), nullable=False),
    StructField("name", StringType(), nullable=True),
    StructField("email", StringType(), nullable=True),
    StructField("department", StringType(), nullable=True),
    StructField("country", StringType(), nullable=True),
    StructField("status", StringType(), nullable=True),
    StructField("created_at", StringType(), nullable=True),
    StructField("updated_at", StringType(), nullable=True),
])

# ---------------------------------------------------------------------------
# Helpers — dynamic sizing based on file size
# ---------------------------------------------------------------------------


def compute_partitions(file_size_bytes: int) -> int:
    """Derive partition count from file size, targeting ~128 MB per partition."""
    file_size_mb = file_size_bytes / (1024 * 1024)
    return max(MIN_PARTITIONS, math.ceil(file_size_mb / TARGET_PARTITION_SIZE_MB))


def compute_driver_memory(file_size_bytes: int) -> str:
    """Scale driver memory with file size.

    Heuristic: 1 GB base + 1 GB per 10 GB of input, capped at 8 GB for
    ``local[*]`` mode.  The driver needs headroom for the shuffle metadata
    and broadcast variables, not for holding the data itself.
    """
    file_size_gb = file_size_bytes / (1024**3)
    memory_mb = max(MIN_DRIVER_MEMORY_MB, int(1024 + file_size_gb * 100))
    memory_mb = min(memory_mb, 8192)  # cap at 8 GB
    return f"{memory_mb}m"


# ---------------------------------------------------------------------------
# DAG Step 1: Read
# ---------------------------------------------------------------------------


def read_csv(spark: SparkSession, csv_path: str) -> DataFrame:
    """Read a CSV file with an explicit schema.

    Using a pre-defined ``StructType`` avoids the extra full-file scan that
    ``inferSchema=True`` would trigger on a 20 GB file.
    """
    return (
        spark.read
        .option("header", "true")
        .schema(USERS_SCHEMA)
        .csv(csv_path)
    )


# ---------------------------------------------------------------------------
# DAG Step 2: Clean & Validate
# ---------------------------------------------------------------------------


def clean_and_validate(df: DataFrame) -> DataFrame:
    """Clean and validate the raw CSV DataFrame.

    Operations:
        - Drop rows with null ``id`` (required field).
        - Trim whitespace from all string columns.
        - Filter rows with invalid ``status`` values.
        - Filter rows where ``country`` is not a 2-char uppercase code.
        - Deduplicate by ``id``, keeping the first occurrence.
    """
    initial_count = df.count()

    # Drop null ids
    df = df.filter(F.col("id").isNotNull())

    # Trim whitespace on string columns
    string_cols = [
        f.name for f in df.schema.fields if isinstance(f.dataType, StringType)
    ]
    for col_name in string_cols:
        df = df.withColumn(col_name, F.trim(F.col(col_name)))

    # Validate status
    df = df.filter(F.col("status").isin(list(VALID_STATUSES)))

    # Validate country: 2-char uppercase
    df = df.filter(F.col("country").rlike(r"^[A-Z]{2}$"))

    # Deduplicate by id (keep first occurrence by row order)
    window = Window.partitionBy("id").orderBy(F.monotonically_increasing_id())
    df = (
        df.withColumn("_rn", F.row_number().over(window))
        .filter("_rn = 1")
        .drop("_rn")
    )

    final_count = df.count()
    dropped = initial_count - final_count
    logging.info(
        f"Clean & validate: {initial_count:,} → {final_count:,} rows "
        f"({dropped:,} dropped)"
    )

    return df


# ---------------------------------------------------------------------------
# DAG Step 3: Write to Iceberg
# ---------------------------------------------------------------------------


def write_to_iceberg(
    df: DataFrame,
    spark: SparkSession,
    catalog_name: str,
    database_name: str,
    table_name: str,
    target_partitions: int,
) -> None:
    """Repartition and append the DataFrame to an Iceberg table.

    Uses ``writeTo().append()`` for a pure bulk insert — no MERGE INTO
    join or deduplication overhead.  The table's sort order
    (``department, country``) is applied automatically by the Iceberg
    Spark runtime during the write phase.
    """
    fqn = f"{catalog_name}.{database_name}.{table_name}"

    logging.info(f"Repartitioning to {target_partitions} partitions...")
    df_repartitioned = df.repartition(target_partitions)
    df_repartitioned.writeTo(fqn).append()

    count = spark.table(fqn).count()
    logging.info(f"Iceberg table {fqn} now has {count:,} rows")


# ---------------------------------------------------------------------------
# Orchestrator
# ---------------------------------------------------------------------------


def run(csv_path: str = CSV_PATH) -> None:
    """Execute the 3-step DAG: Read → Clean → Write."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")

    # Resolve file and compute dynamic sizing
    csv_file = Path(csv_path)
    if not csv_file.exists():
        raise FileNotFoundError(f"CSV file not found: {csv_file.resolve()}")

    file_size = csv_file.stat().st_size
    file_size_mb = file_size / (1024 * 1024)
    target_partitions = compute_partitions(file_size)
    driver_memory = compute_driver_memory(file_size)

    logging.info(
        f"CSV: {csv_file.name} ({file_size_mb:,.0f} MB) → "
        f"{target_partitions} partitions, driver memory {driver_memory}"
    )

    iceberg = IcebergSettings()

    if iceberg.service_account_json_keyfile:
        os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = (
            iceberg.service_account_json_keyfile
        )

    logging.info("Creating Spark session with Iceberg catalog...")

    cat = iceberg.catalog_name
    spark = (
        SparkSession.builder.master("local[*]")  # pyright: ignore[reportAttributeAccessIssue]
        .appName("csv-bulk-loader")
        .config("spark.jars.packages", f"{ICEBERG_SPARK_RUNTIME},{ICEBERG_GCP_BUNDLE}")
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", str(target_partitions))
        .config("spark.sql.files.maxPartitionBytes", "134217728")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(f"spark.sql.catalog.{cat}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{cat}.type", "rest")
        .config(f"spark.sql.catalog.{cat}.uri", iceberg.biglake_endpoint)
        .config(f"spark.sql.catalog.{cat}.warehouse", iceberg.warehouse)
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
            iceberg.gcp_project_id,
        )
        .config(
            f"spark.sql.catalog.{cat}.header.X-Iceberg-Access-Delegation",
            "vended-credentials",
        )
        .config(f"spark.sql.catalog.{cat}.rest-metrics-reporting-enabled", "false")
        .getOrCreate()
    )

    logging.info("Ensuring Iceberg table exists...")
    ensure_iceberg_table(
        spark=spark,
        catalog_name=iceberg.catalog_name,
        database_name=iceberg.database_name,
        table_name=TABLE_NAME,
        gcs_bucket=iceberg.gcs_bucket,
    )

    start_time = time.time()

    # Step 1: Read
    logging.info(f"Step 1/3 — Reading CSV from {csv_path}...")
    raw_df = read_csv(spark, csv_path)

    # Step 2: Clean & Validate
    logging.info("Step 2/3 — Cleaning and validating...")
    clean_df = clean_and_validate(raw_df)

    # Step 3: Write to Iceberg
    logging.info("Step 3/3 — Writing to Iceberg...")
    write_to_iceberg(
        df=clean_df,
        spark=spark,
        catalog_name=iceberg.catalog_name,
        database_name=iceberg.database_name,
        table_name=TABLE_NAME,
        target_partitions=target_partitions,
    )

    elapsed = time.time() - start_time
    logging.info(f"Done! Total time: {elapsed / 60:.1f} min")

    spark.stop()


if __name__ == "__main__":
    run()
