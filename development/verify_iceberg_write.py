"""Batch-mode E2E verification: Pub/Sub emulator → parse CDC → write to Iceberg.

Usage:
    source .env.local
    PUBSUB_EMULATOR_HOST=localhost:8085 uv run python scripts/verify_iceberg_write.py
"""

import logging
import os

from cdc_pipeline.cdc_parser.core import parse_cdc_events
from cdc_pipeline.iceberg_writer.core import ensure_iceberg_table, write_cdc_batch_merge
from cdc_pipeline.pubsub_reader.core import create_pubsub_stream_via_client
from cdc_pipeline.pubsub_settings.core import PubSubSettings
from cdc_pipeline.settings.core import IcebergSettings
from cdc_pipeline.spark_session.core import create_spark_session

from development.publish_test_messages import publish_sample_messages


def main() -> None:
    """Run a batch-mode end-to-end verification of the Iceberg write path."""
    logging.basicConfig(level=logging.INFO, format="%(message)s")

    pubsub = PubSubSettings()
    iceberg = IcebergSettings()

    # Set ADC so GoogleAuthManager can authenticate to the BigLake REST API.
    # GCS file I/O uses credential vending (no service account needed for storage).
    if iceberg.service_account_json_keyfile:
        os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = (
            iceberg.service_account_json_keyfile
        )

    logging.info("=== Step 1: Publish test messages to Pub/Sub emulator ===")
    publish_sample_messages(
        project_id=pubsub.project_id,
        topic_id=pubsub.topic_id,
        count=5,
    )

    logging.info("=== Step 2: Create Spark session with Iceberg catalog ===")
    spark = create_spark_session(
        app_name="verify-iceberg-write",
        iceberg_catalog_name=iceberg.catalog_name,
        iceberg_catalog_uri=iceberg.biglake_endpoint,
        iceberg_warehouse=iceberg.warehouse,
        iceberg_gcp_project=iceberg.gcp_project_id,
    )

    logging.info("=== Step 3: Pull messages via Pub/Sub client ===")
    raw_df = create_pubsub_stream_via_client(
        spark=spark,
        project_id=pubsub.project_id,
        subscription_id=pubsub.subscription_id,
    )
    logging.info(f"Pulled {raw_df.count()} messages")
    raw_df.show(truncate=False)

    logging.info("=== Step 4: Parse CDC events ===")
    parsed_df = parse_cdc_events(df=raw_df)
    parsed_df.show(truncate=False)

    logging.info("=== Step 5: Ensure Iceberg table exists ===")
    ensure_iceberg_table(
        spark=spark,
        catalog_name=iceberg.catalog_name,
        database_name=iceberg.database_name,
        table_name=iceberg.table_name,
        gcs_bucket=iceberg.gcs_bucket,
    )

    logging.info("=== Step 6: MERGE INTO Iceberg table ===")
    write_cdc_batch_merge(
        df=parsed_df,
        spark=spark,
        catalog_name=iceberg.catalog_name,
        database_name=iceberg.database_name,
        table_name=iceberg.table_name,
    )

    logging.info("=== Step 7: Read back from Iceberg ===")
    fqn = f"{iceberg.catalog_name}.{iceberg.database_name}.{iceberg.table_name}"
    result_df = spark.table(fqn)
    result_df.show(truncate=False)
    logging.info(f"Total rows in Iceberg table: {result_df.count()}")

    spark.stop()
    logging.info("=== Verification complete ===")


if __name__ == "__main__":
    main()
