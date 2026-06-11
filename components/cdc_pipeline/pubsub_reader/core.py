"""Pub/Sub streaming reader for Spark Structured Streaming."""

from pyspark.sql import DataFrame, SparkSession


def create_pubsub_stream(
    *,
    spark: SparkSession,
    project_id: str,
    subscription_id: str,
) -> DataFrame:
    """Create a Spark Structured Streaming DataFrame reading from Pub/Sub.

    Uses the official ``pubsub`` Spark connector format. If the connector is
    unavailable (e.g. when running against the Pub/Sub emulator), consider the
    fallback approach in ``create_pubsub_stream_via_client`` instead.

    Args:
        spark: An active SparkSession.
        project_id: GCP project ID containing the subscription.
        subscription_id: Pub/Sub subscription ID to read from.

    Returns:
        A streaming DataFrame with Pub/Sub message columns.
    """
    return (
        spark.readStream.format("pubsub")
        .option("pubsub.project", project_id)
        .option("pubsub.subscription", subscription_id)
        .load()
    )


def create_pubsub_stream_via_client(
    *,
    spark: SparkSession,
    project_id: str,
    subscription_id: str,
) -> DataFrame:
    """Fallback: pull Pub/Sub messages via the Python client and create a DataFrame.

    Use this when the native Spark Pub/Sub connector does not work with the
    emulator. Messages are pulled synchronously and converted into a static
    DataFrame — useful for local testing but **not** for production streaming.

    Args:
        spark: An active SparkSession.
        project_id: GCP project ID containing the subscription.
        subscription_id: Pub/Sub subscription ID to read from.

    Returns:
        A DataFrame containing the pulled messages.
    """
    from google.cloud.pubsub_v1 import SubscriberClient

    subscriber = SubscriberClient()
    subscription_path = subscriber.subscription_path(project_id, subscription_id)

    response = subscriber.pull(
        request={"subscription": subscription_path, "max_messages": 100},
    )

    rows = [
        {
            "data": msg.message.data.decode("utf-8"),
            "message_id": msg.message.message_id,
        }
        for msg in response.received_messages
    ]

    ack_ids = [msg.ack_id for msg in response.received_messages]
    if ack_ids:
        subscriber.acknowledge(
            request={"subscription": subscription_path, "ack_ids": ack_ids},
        )

    if rows:
        return spark.createDataFrame(rows)
    return spark.createDataFrame([], "data: string, message_id: string")
