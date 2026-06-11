"""Pydantic settings for Pub/Sub configuration."""

from pydantic_settings import BaseSettings, SettingsConfigDict


class PubSubSettings(BaseSettings):
    """Configuration for the Pub/Sub reader, loaded from environment variables.

    All fields can be overridden via ``PUBSUB_``-prefixed env vars
    (e.g. ``PUBSUB_PROJECT_ID``).

    Attributes:
        project_id: GCP project ID.
        topic_id: Pub/Sub topic name.
        subscription_id: Pub/Sub subscription name.
        emulator_host: If set, connect to the Pub/Sub emulator at this address.
    """

    model_config = SettingsConfigDict(
        env_prefix="PUBSUB_", env_file=".env.local", extra="ignore"
    )

    project_id: str = "local-project"
    topic_id: str = "cdc-events"
    subscription_id: str = "cdc-events-sub"
    emulator_host: str | None = None
