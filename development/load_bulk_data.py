"""Load ~1 million rows into the Iceberg lakehouse in micro-batches.

Bypasses Pub/Sub and generates Debezium-format CDC inserts directly as
Spark DataFrames, then routes them through the existing CDC parser and
Iceberg writer components.

Usage:
    source ~/.zshrc
    uv run python scripts/load_bulk_data.py
"""

import json
import logging
import os
import random
import time
from datetime import datetime, timezone

from cdc_pipeline.cdc_parser.core import parse_cdc_events
from cdc_pipeline.iceberg_writer.core import ensure_iceberg_table, write_cdc_batch_merge
from cdc_pipeline.settings.core import IcebergSettings
from cdc_pipeline.spark_session.core import create_spark_session

TABLE_NAME = "users_bulk"
TOTAL_ROWS = 1_100_000
BATCH_SIZE = 10_000
START_ID = 1_000_001  # Resume point — set to 1 for a fresh load
SLEEP_BETWEEN_BATCHES = 0.5  # Seconds — throttle to avoid GCS timeouts

FIRST_NAMES = [
    "Alice",
    "Bob",
    "Carol",
    "Dave",
    "Eve",
    "Frank",
    "Grace",
    "Hank",
    "Ivy",
    "Jack",
    "Karen",
    "Leo",
    "Mona",
    "Nick",
    "Olivia",
    "Paul",
    "Quinn",
    "Rita",
    "Sam",
    "Tina",
    "Uma",
    "Vic",
    "Wendy",
    "Xander",
    "Yara",
    "Zane",
    "Aisha",
    "Bao",
    "Chitra",
    "Diego",
    "Emi",
    "Farah",
    "Gita",
    "Hassan",
    "Indra",
    "Jun",
    "Kamal",
    "Lina",
    "Ming",
    "Nadia",
    "Omar",
    "Priya",
    "Ravi",
    "Siti",
    "Tariq",
    "Usha",
    "Vijay",
    "Wei",
]

LAST_NAMES = [
    "Smith",
    "Jones",
    "Brown",
    "Davis",
    "Wilson",
    "Taylor",
    "Clark",
    "Lee",
    "Wang",
    "Kim",
    "Singh",
    "Patel",
    "Chen",
    "Ahmad",
    "Ali",
    "Tan",
    "Lim",
    "Ng",
    "Rahman",
    "Hassan",
    "Kumar",
    "Sharma",
    "Gupta",
    "Park",
    "Choi",
    "Yamamoto",
    "Sato",
    "Garcia",
    "Martinez",
    "Lopez",
    "Gonzalez",
    "Hernandez",
    "Muller",
    "Schmidt",
    "Fischer",
    "Weber",
]

DEPARTMENTS = [
    "Engineering",
    "Sales",
    "Marketing",
    "Finance",
    "HR",
    "Operations",
    "Legal",
    "Product",
    "Design",
    "Data",
]

COUNTRIES = ["MY", "SG", "US", "IN", "AU", "JP", "DE", "GB", "ID", "TH"]

STATUSES = ["active", "active", "active", "active", "inactive", "suspended"]


def _build_debezium_insert(user_id: int, ts_ms: int) -> str:
    """Build a Debezium CDC insert envelope as a JSON string."""
    first = random.choice(FIRST_NAMES)  # noqa: S311
    last = random.choice(LAST_NAMES)  # noqa: S311
    name = f"{first} {last}"
    email = f"{first.lower()}.{last.lower()}{user_id}@example.com"
    department = random.choice(DEPARTMENTS)  # noqa: S311
    country = random.choice(COUNTRIES)  # noqa: S311
    status = random.choice(STATUSES)  # noqa: S311
    now = datetime.now(tz=timezone.utc).isoformat()

    return json.dumps(
        {
            "payload": {
                "before": None,
                "after": {
                    "id": user_id,
                    "name": name,
                    "email": email,
                    "department": department,
                    "country": country,
                    "status": status,
                    "created_at": now,
                    "updated_at": now,
                },
                "op": "c",
                "ts_ms": ts_ms,
                "source": {"table": "users", "db": "app_db", "schema": "public"},
            }
        }
    )


def main() -> None:
    """Load 1M rows into Iceberg in micro-batches."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")

    iceberg = IcebergSettings()

    if iceberg.service_account_json_keyfile:
        os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = (
            iceberg.service_account_json_keyfile
        )

    logging.info("Creating Spark session with Iceberg catalog...")
    spark = create_spark_session(
        app_name="bulk-loader",
        iceberg_catalog_name=iceberg.catalog_name,
        iceberg_catalog_uri=iceberg.biglake_endpoint,
        iceberg_warehouse=iceberg.warehouse,
        iceberg_gcp_project=iceberg.gcp_project_id,
    )

    logging.info("Ensuring Iceberg table exists...")
    ensure_iceberg_table(
        spark=spark,
        catalog_name=iceberg.catalog_name,
        database_name=iceberg.database_name,
        table_name=TABLE_NAME,
        gcs_bucket=iceberg.gcs_bucket,
    )

    remaining = TOTAL_ROWS - (START_ID - 1)
    total_batches = remaining // BATCH_SIZE
    start_time = time.time()

    logging.info(
        f"Loading {remaining:,} rows (id {START_ID:,}–{TOTAL_ROWS:,}) "
        f"in {total_batches} batches of {BATCH_SIZE:,}..."
    )

    for batch_num in range(total_batches):
        batch_start = time.time()
        start_id = START_ID + batch_num * BATCH_SIZE
        end_id = start_id + BATCH_SIZE
        ts_ms = int(time.time() * 1000)

        # Generate batch of Debezium JSON strings
        rows = [
            (_build_debezium_insert(user_id, ts_ms),)
            for user_id in range(start_id, end_id)
        ]
        raw_df = spark.createDataFrame(rows, ["data"])

        # Route through existing CDC pipeline components
        parsed_df = parse_cdc_events(df=raw_df)
        write_cdc_batch_merge(
            df=parsed_df,
            spark=spark,
            catalog_name=iceberg.catalog_name,
            database_name=iceberg.database_name,
            table_name=TABLE_NAME,
        )

        batch_elapsed = time.time() - batch_start
        total_elapsed = time.time() - start_time
        rows_so_far = end_id - 1
        rate = (rows_so_far - START_ID + 1) / total_elapsed

        logging.info(
            f"Batch {batch_num + 1}/{total_batches} done | "
            f"id {start_id:,}–{end_id - 1:,} | "
            f"batch: {batch_elapsed:.1f}s | "
            f"total: {total_elapsed:.0f}s | "
            f"rate: {rate:,.0f} rows/s"
        )

        # Throttle to avoid overwhelming GCS connections
        time.sleep(SLEEP_BETWEEN_BATCHES)

    total_elapsed = time.time() - start_time
    fqn = f"{iceberg.catalog_name}.{iceberg.database_name}.{TABLE_NAME}"
    count = spark.table(fqn).count()

    logging.info(
        f"Done! {count:,} rows in Iceberg table | "
        f"Total time: {total_elapsed:.0f}s | "
        f"Avg rate: {TOTAL_ROWS / total_elapsed:,.0f} rows/s"
    )

    spark.stop()


if __name__ == "__main__":
    main()
