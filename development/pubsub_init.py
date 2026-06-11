"""Initialize Pub/Sub emulator with topics and subscriptions."""

import logging
import os
import sys

from google.api_core.exceptions import AlreadyExists
from google.cloud.pubsub_v1 import PublisherClient, SubscriberClient

logging.basicConfig(level=logging.INFO, format="%(message)s")


def create_topic(*, publisher: PublisherClient, project_id: str, topic_id: str) -> str:
    """Create a Pub/Sub topic if it does not already exist.

    Args:
        publisher: Pub/Sub publisher client.
        project_id: GCP project ID.
        topic_id: Topic identifier.

    Returns:
        Fully qualified topic path.
    """
    topic_path = publisher.topic_path(project_id, topic_id)
    try:
        publisher.create_topic(name=topic_path)
        logging.info(msg={"event": "Created topic", "payload": {"topic": topic_path}})
    except AlreadyExists:
        logging.info(
            msg={"event": "Topic already exists", "payload": {"topic": topic_path}}
        )
    return topic_path


def create_subscription(
    *,
    subscriber: SubscriberClient,
    project_id: str,
    subscription_id: str,
    topic_path: str,
) -> None:
    """Create a Pub/Sub subscription if it does not already exist.

    Args:
        subscriber: Pub/Sub subscriber client.
        project_id: GCP project ID.
        subscription_id: Subscription identifier.
        topic_path: Fully qualified topic path to subscribe to.
    """
    subscription_path = subscriber.subscription_path(project_id, subscription_id)
    try:
        subscriber.create_subscription(name=subscription_path, topic=topic_path)
        logging.info(
            msg={
                "event": "Created subscription",
                "payload": {"subscription": subscription_path, "topic": topic_path},
            }
        )
    except AlreadyExists:
        logging.info(
            msg={
                "event": "Subscription already exists",
                "payload": {"subscription": subscription_path},
            }
        )


def main() -> None:
    """Initialize Pub/Sub emulator with required topics and subscriptions."""
    project_id = os.environ.get("PUBSUB_PROJECT_ID", "local-project")
    topic_id = os.environ.get("PUBSUB_TOPIC_ID", "cdc-events")
    subscription_id = os.environ.get("PUBSUB_SUBSCRIPTION_ID", "cdc-events-sub")

    emulator_host = os.environ.get("PUBSUB_EMULATOR_HOST")
    if not emulator_host:
        logging.error(
            msg={
                "event": "PUBSUB_EMULATOR_HOST not set",
                "payload": {"hint": "Set PUBSUB_EMULATOR_HOST=localhost:8085"},
            }
        )
        sys.exit(1)

    logging.info(
        msg={
            "event": "Initializing Pub/Sub emulator",
            "payload": {"emulator_host": emulator_host, "project_id": project_id},
        }
    )

    publisher = PublisherClient()
    subscriber = SubscriberClient()

    topic_path = create_topic(
        publisher=publisher, project_id=project_id, topic_id=topic_id
    )
    create_subscription(
        subscriber=subscriber,
        project_id=project_id,
        subscription_id=subscription_id,
        topic_path=topic_path,
    )

    logging.info(msg={"event": "Pub/Sub emulator initialized successfully"})


if __name__ == "__main__":
    main()
