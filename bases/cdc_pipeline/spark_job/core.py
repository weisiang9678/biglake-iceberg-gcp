"""Entry point for the CDC Spark Structured Streaming job."""

import logging
import os

from cdc_pipeline.cdc_parser.core import parse_cdc_events
from cdc_pipeline.iceberg_writer.core import ensure_iceberg_table, write_cdc_batch_merge
from cdc_pipeline.pubsub_reader.core import create_pubsub_stream
from cdc_pipeline.pubsub_settings.core import PubSubSettings
from cdc_pipeline.settings.core import IcebergSettings
from cdc_pipeline.spark_session.core import create_spark_session


def run() -> None:
    """Start the CDC streaming job with Iceberg sink.

    Loads settings from the environment, creates a SparkSession with Iceberg
    catalog configured, ensures the target table exists, then continuously
    consumes CDC events from Pub/Sub and applies them via MERGE INTO.
    """
    pubsub_settings = PubSubSettings()
    iceberg_settings = IcebergSettings()

    if iceberg_settings.service_account_json_keyfile:
        os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = (
            iceberg_settings.service_account_json_keyfile
        )

    logging.info(
        msg={
            "event": "Loaded settings",
            "payload": {
                "pubsub_project": pubsub_settings.project_id,
                "iceberg_catalog": iceberg_settings.catalog_name,
                "iceberg_warehouse": iceberg_settings.warehouse,
            },
        },
    )

    spark = create_spark_session(
        app_name="cdc-streaming-job",
        iceberg_catalog_name=iceberg_settings.catalog_name,
        iceberg_catalog_uri=iceberg_settings.biglake_endpoint,
        iceberg_warehouse=iceberg_settings.warehouse,
        iceberg_gcp_project=iceberg_settings.gcp_project_id,
    )

    ensure_iceberg_table(
        spark=spark,
        catalog_name=iceberg_settings.catalog_name,
        database_name=iceberg_settings.database_name,
        table_name=iceberg_settings.table_name,
        gcs_bucket=iceberg_settings.gcs_bucket,
    )

    stream_df = create_pubsub_stream(
        spark=spark,
        project_id=pubsub_settings.project_id,
        subscription_id=pubsub_settings.subscription_id,
    )

    def process_batch(batch_df, batch_id):  # noqa: ANN001
        """Parse CDC events and merge into the Iceberg table."""
        if batch_df.isEmpty():
            return
        parsed = parse_cdc_events(df=batch_df)
        write_cdc_batch_merge(
            df=parsed,
            spark=spark,
            catalog_name=iceberg_settings.catalog_name,
            database_name=iceberg_settings.database_name,
            table_name=iceberg_settings.table_name,
        )
        logging.info(
            msg={"event": "Wrote micro-batch", "payload": {"batch_id": batch_id}},
        )

    query = (
        stream_df.writeStream.foreachBatch(process_batch)
        .outputMode("append")
        .option(
            "checkpointLocation",
            f"{iceberg_settings.gcs_bucket}/_checkpoints/users",
        )
        .start()
    )

    logging.info(
        msg={"event": "Started streaming query", "payload": {"sink": "iceberg"}},
    )

    query.awaitTermination()
