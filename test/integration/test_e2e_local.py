"""Integration tests requiring Docker services (Pub/Sub emulator).

Run with: pytest -m integration
Requires: docker compose up -d pubsub-emulator
"""

import json
import os
import time

import pytest
from google.cloud import pubsub_v1

from cdc_pipeline.pubsub_reader.core import create_pubsub_stream_via_client
from pyspark.sql import SparkSession
from development.publish_test_messages import publish_sample_messages

pytestmark = pytest.mark.integration

PROJECT_ID = "test-project"
TOPIC_ID = "integration-test-topic"
SUBSCRIPTION_ID = "integration-test-sub"


@pytest.fixture(autouse=True)
def _require_emulator() -> None:
    """Skip integration tests if the Pub/Sub emulator is not running."""
    host = os.environ.get("PUBSUB_EMULATOR_HOST")
    if not host:
        pytest.skip("PUBSUB_EMULATOR_HOST not set — emulator not running")


@pytest.fixture()
def pubsub_topic_and_subscription() -> tuple[str, str]:
    """Create a topic and subscription in the emulator, return their paths.

    Returns:
        Tuple of (topic_path, subscription_path).
    """
    publisher = pubsub_v1.PublisherClient()
    subscriber = pubsub_v1.SubscriberClient()

    topic_path = publisher.topic_path(PROJECT_ID, TOPIC_ID)
    subscription_path = subscriber.subscription_path(PROJECT_ID, SUBSCRIPTION_ID)

    try:
        publisher.delete_topic(topic=topic_path)
    except Exception:
        pass
    try:
        subscriber.delete_subscription(subscription=subscription_path)
    except Exception:
        pass

    publisher.create_topic(name=topic_path)
    subscriber.create_subscription(
        name=subscription_path,
        topic=topic_path,
    )

    return topic_path, subscription_path


class TestPubSubEmulatorE2E:
    """End-to-end tests using the Pub/Sub emulator."""

    def test_publish_and_pull_messages(
        self,
        pubsub_topic_and_subscription: tuple[str, str],
    ) -> None:
        """Published CDC messages should be readable from the subscription."""
        _topic_path, subscription_path = pubsub_topic_and_subscription

        publish_sample_messages(
            project_id=PROJECT_ID,
            topic_id=TOPIC_ID,
            count=5,
        )

        # Small delay for emulator to process
        time.sleep(0.5)

        subscriber = pubsub_v1.SubscriberClient()
        response = subscriber.pull(
            request={"subscription": subscription_path, "max_messages": 10},
        )

        assert len(response.received_messages) == 5

        for msg in response.received_messages:
            data = json.loads(msg.message.data.decode("utf-8"))
            assert "payload" in data
            assert data["payload"]["op"] in ("c", "u", "d")
            assert data["payload"]["source"]["table"] == "users"

    def test_message_attributes_present(
        self,
        pubsub_topic_and_subscription: tuple[str, str],
    ) -> None:
        """Published messages should contain operation and table attributes."""
        _topic_path, subscription_path = pubsub_topic_and_subscription

        publish_sample_messages(
            project_id=PROJECT_ID,
            topic_id=TOPIC_ID,
            count=3,
        )

        time.sleep(0.5)

        subscriber = pubsub_v1.SubscriberClient()
        response = subscriber.pull(
            request={"subscription": subscription_path, "max_messages": 10},
        )

        for msg in response.received_messages:
            attrs = dict(msg.message.attributes)
            assert "operation" in attrs
            assert attrs["operation"] in ("c", "u", "d")
            assert attrs["table"] == "users"

    def test_debezium_payload_structure(
        self,
        pubsub_topic_and_subscription: tuple[str, str],
    ) -> None:
        """CDC messages should follow the Debezium envelope structure."""
        _topic_path, subscription_path = pubsub_topic_and_subscription

        publish_sample_messages(
            project_id=PROJECT_ID,
            topic_id=TOPIC_ID,
            count=1,
        )

        time.sleep(0.5)

        subscriber = pubsub_v1.SubscriberClient()
        response = subscriber.pull(
            request={"subscription": subscription_path, "max_messages": 1},
        )

        assert len(response.received_messages) >= 1
        data = json.loads(response.received_messages[0].message.data.decode("utf-8"))

        payload = data["payload"]
        assert "op" in payload
        assert "source" in payload
        assert payload["source"]["connector"] == "postgresql"
        assert payload["source"]["db"] == "app_db"
        assert "ts_ms" in payload

    def test_spark_reads_messages_from_emulator(
        self,
        pubsub_topic_and_subscription: tuple[str, str],
        spark_session: SparkSession,
    ) -> None:
        """Published CDC messages should be readable as a PySpark DataFrame."""
        _topic_path, _subscription_path = pubsub_topic_and_subscription
        msg_count = 5

        publish_sample_messages(
            project_id=PROJECT_ID,
            topic_id=TOPIC_ID,
            count=msg_count,
        )

        time.sleep(0.5)

        df = create_pubsub_stream_via_client(
            spark=spark_session,
            project_id=PROJECT_ID,
            subscription_id=SUBSCRIPTION_ID,
        )

        df.show(truncate=False)

        assert df.count() == msg_count
        assert "data" in df.columns
        assert "message_id" in df.columns

        rows = df.collect()
        for row in rows:
            payload = json.loads(row["data"])
            assert "payload" in payload
            assert payload["payload"]["op"] in ("c", "u", "d")
            assert payload["payload"]["source"]["table"] == "users"
